//! Tasks that wait for the same thing, in order.
//!
//! Joining the list, leaving it from any place and waking the first one all
//! take constant time, however many wait. The entries live in one `Vec` and
//! are reused, so after warmup waiting allocates nothing.
//!
//! [`WaitList`] is for tasks on one core: the core-local
//! [`sync`](crate::sync) types and the buffer pool. [`Waiting`] is the list
//! itself, for use behind a lock: the senders of a channel.
//!
//! No waker is cloned, woken or dropped while the list is borrowed: each may
//! run code that uses the same list.

use std::cell::RefCell;
use std::task::Waker;

const NONE: u32 = u32::MAX;
/// Entries a list keeps in any case. It gives memory beyond that back when
/// it needed much less since it was empty the last time.
const KEEP: usize = 64;

/// A place on the list. Whoever joined keeps it and gives it back when it
/// leaves.
#[derive(Debug)]
pub(crate) struct Ticket(u32);

/// What became of a waiter.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Fate {
    /// It still waits.
    Waiting,
    /// It was woken as the first in line: whatever that stands for went to
    /// this waiter alone, which has to use it or pass it on.
    Chosen,
    /// It was woken together with all others.
    Released,
}

#[derive(Debug)]
struct Entry {
    waker: Option<Waker>,
    /// How much it waits for, where that differs (permits).
    want: usize,
    /// Its number in the order of joining.
    number: u64,
    prev: u32,
    /// The next waiter, or the next free entry.
    next: u32,
    fate: Fate,
}

/// The list. Its functions hand out the wakers they take from it, for the
/// caller to wake or drop once it has let go of the list.
#[derive(Debug)]
pub(crate) struct Waiting {
    entries: Vec<Entry>,
    free: u32,
    head: u32,
    tail: u32,
    /// Tickets given out and not returned.
    out: usize,
    /// The number of the next waiter.
    number: u64,
}

impl Waiting {
    pub(crate) const fn new() -> Waiting {
        Waiting {
            entries: Vec::new(),
            free: NONE,
            head: NONE,
            tail: NONE,
            out: 0,
            number: 0,
        }
    }

    /// Whether nobody waits.
    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.head == NONE
    }

    /// Wait at the end of the list, or, for one that waited before in vain,
    /// at its head.
    pub(crate) fn join(&mut self, want: usize, waker: Waker, again: bool) -> Ticket {
        let (prev, next) = match again {
            false => (self.tail, NONE),
            true => (NONE, self.head),
        };
        let entry = Entry {
            waker: Some(waker),
            want,
            number: if again { 0 } else { self.number },
            prev,
            next,
            fate: Fate::Waiting,
        };
        self.number += 1;
        self.out += 1;
        let free = self.free;
        let i = match self.entry(free) {
            Some(e) => {
                let next = e.next;
                *e = entry;
                self.free = next;
                free
            }
            None => {
                self.entries.push(entry);
                (self.entries.len() - 1) as u32
            }
        };
        match self.entry(prev) {
            Some(p) => p.next = i,
            None => self.head = i,
        }
        match self.entry(next) {
            Some(n) => n.prev = i,
            None => self.tail = i,
        }
        Ticket(i)
    }

    /// What became of the waiter, and whether it is another waker than
    /// `waker` that will be woken.
    pub(crate) fn fate(&self, ticket: &Ticket, waker: &Waker) -> (Fate, bool) {
        match self.entries.get(ticket.0 as usize) {
            Some(e) if e.fate == Fate::Waiting => {
                let same = e.waker.as_ref().is_some_and(|w| w.will_wake(waker));
                (Fate::Waiting, !same)
            }
            Some(e) => (e.fate, false),
            None => (Fate::Released, false),
        }
    }

    /// Wake `waker` from now on. Returns the one that is not needed any more.
    pub(crate) fn replace_waker(&mut self, ticket: &Ticket, waker: Waker) -> Option<Waker> {
        match self.entry(ticket.0) {
            Some(e) if e.fate == Fate::Waiting => e.waker.replace(waker),
            _ => Some(waker),
        }
    }

    /// Give up the place. Returns what became of the waiter until now.
    pub(crate) fn leave(&mut self, ticket: Ticket) -> (Fate, Option<Waker>) {
        let i = ticket.0;
        let free = self.free;
        let Some(e) = self.entry(i) else {
            return (Fate::Released, None);
        };
        let fate = e.fate;
        let waker = e.waker.take();
        if fate == Fate::Waiting {
            self.unlink(i);
        }
        if let Some(e) = self.entry(i) {
            e.next = free;
        }
        self.free = i;
        self.out -= 1;
        if self.out == 0 {
            self.reset();
        }
        (fate, waker)
    }

    /// Take the first waiter off the list, to wake it.
    pub(crate) fn choose_first(&mut self) -> Option<Waker> {
        self.pop(u64::MAX, Fate::Chosen)
    }

    /// Take the first waiter off the list, if it joined before number `end`,
    /// to wake it. Call this until there is none to wake all.
    pub(crate) fn release_first(&mut self, end: u64) -> Option<Waker> {
        self.pop(end, Fate::Released)
    }

    fn pop(&mut self, end: u64, fate: Fate) -> Option<Waker> {
        let head = self.head;
        let e = self.entry(head)?;
        if e.number >= end {
            return None;
        }
        e.fate = fate;
        let waker = e.waker.take();
        self.unlink(head);
        waker
    }

    fn entry(&mut self, i: u32) -> Option<&mut Entry> {
        self.entries.get_mut(i as usize)
    }

    fn unlink(&mut self, i: u32) {
        let Some(e) = self.entry(i) else { return };
        let (prev, next) = (e.prev, e.next);
        match self.entry(prev) {
            Some(p) => p.next = next,
            None => self.head = next,
        }
        match self.entry(next) {
            Some(n) => n.prev = prev,
            None => self.tail = prev,
        }
    }

    /// Nobody has a ticket: start over, with less memory if it was too much.
    fn reset(&mut self) {
        let used = self.entries.len();
        self.entries.clear();
        self.free = NONE;
        let room = self.entries.capacity();
        if room > KEEP && used < room / 4 {
            self.entries.shrink_to((room / 2).max(KEEP));
        }
    }
}

/// Tasks on one core that wait for the same thing.
#[derive(Debug)]
pub(crate) struct WaitList(RefCell<Waiting>);

impl Default for WaitList {
    fn default() -> Self {
        WaitList(RefCell::new(Waiting::new()))
    }
}

impl WaitList {
    /// Whether nobody waits.
    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.0.borrow().is_empty()
    }

    /// What the first waiter asked for.
    #[inline]
    pub(crate) fn first_wants(&self) -> Option<usize> {
        let w = self.0.borrow();
        w.entries.get(w.head as usize).map(|e| e.want)
    }

    /// Wait at the end of the list.
    pub(crate) fn join(&self, want: usize, waker: &Waker) -> Ticket {
        let waker = waker.clone();
        self.0.borrow_mut().join(want, waker, false)
    }

    /// What became of the waiter. While it waits, it is `waker` that will be
    /// woken from now on.
    pub(crate) fn poll(&self, ticket: &Ticket, waker: &Waker) -> Fate {
        let (fate, other) = self.0.borrow().fate(ticket, waker);
        if !other {
            return fate;
        }
        let new = waker.clone();
        let old = self.0.borrow_mut().replace_waker(ticket, new);
        // Dropped only here: it may free a task, and with it anything.
        drop(old);
        let (fate, _) = self.0.borrow().fate(ticket, waker);
        fate
    }

    /// Give up the place. Returns what became of the waiter until now.
    pub(crate) fn leave(&self, ticket: Ticket) -> Fate {
        let (fate, waker) = self.0.borrow_mut().leave(ticket);
        // As in `poll`.
        drop(waker);
        fate
    }

    /// Wake the waiter that has waited longest. Returns whether there was one.
    pub(crate) fn wake_first(&self) -> bool {
        let first = self.0.borrow_mut().choose_first();
        match first {
            Some(waker) => {
                crate::task::wake(waker);
                true
            }
            None => false,
        }
    }

    /// Wake everyone who waits now, in order.
    pub(crate) fn wake_all(&self) {
        // Those who join meanwhile are not meant.
        let end = self.0.borrow().number;
        loop {
            let first = self.0.borrow_mut().release_first(end);
            match first {
                Some(waker) => crate::task::wake(waker),
                None => return,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
    use std::sync::Arc;
    use std::task::{RawWaker, RawWakerVTable, Wake};

    #[derive(Default)]
    struct Count(AtomicUsize);

    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Relaxed);
        }
    }

    /// Compare against a plain list, over a long mix of everything.
    #[test]
    fn behaves_like_a_plain_list() {
        let mut seed = 0x9E37_79B9_7F4A_7C15u64;
        let mut rng = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed as usize
        };
        let list = WaitList::default();
        // Every ticket out, with its counter and what should have become of it.
        let mut out: Vec<(Ticket, Arc<Count>, Fate)> = Vec::new();
        // Counters of the waiters, in order.
        let mut waiting: Vec<Arc<Count>> = Vec::new();
        for step in 0..if cfg!(miri) { 200 } else { 100_000 } {
            // Grow for a while, then shrink.
            let grow = if step / 5000 % 2 == 0 { 6 } else { 2 };
            match rng() % 10 {
                k if k < grow => {
                    let c = Arc::new(Count::default());
                    let t = list.join(step, &Waker::from(c.clone()));
                    waiting.push(c.clone());
                    out.push((t, c, Fate::Waiting));
                }
                k if k < 8 && !out.is_empty() => {
                    let (t, c, fate) = out.swap_remove(rng() % out.len());
                    assert_eq!(list.leave(t), fate);
                    waiting.retain(|w| !Arc::ptr_eq(w, &c));
                    assert_eq!(c.0.load(Relaxed), usize::from(fate != Fate::Waiting));
                    assert_eq!(Arc::strong_count(&c), 1, "the waker is kept");
                }
                9 if rng() % 50 == 0 => {
                    list.wake_all();
                    waiting.clear();
                    for (_, _, fate) in &mut out {
                        if *fate == Fate::Waiting {
                            *fate = Fate::Released;
                        }
                    }
                }
                _ => {
                    assert_eq!(list.wake_first(), !waiting.is_empty());
                    if !waiting.is_empty() {
                        let first = waiting.remove(0);
                        for (_, c, fate) in &mut out {
                            if Arc::ptr_eq(c, &first) {
                                *fate = Fate::Chosen;
                            }
                        }
                    }
                }
            }
            assert_eq!(list.is_empty(), waiting.is_empty());
        }
        for (t, c, fate) in out.drain(..) {
            assert_eq!(list.poll(&t, Waker::noop()), fate);
            assert_eq!(c.0.load(Relaxed), usize::from(fate != Fate::Waiting));
            list.leave(t);
        }
        assert!(list.is_empty());

        // The memory follows the use: it stays while it is needed again and
        // again, and goes once it is not.
        let room = |used: usize, rounds: usize| {
            for _ in 0..rounds {
                let tickets: Vec<_> = (0..used).map(|_| list.join(0, Waker::noop())).collect();
                for t in tickets {
                    list.leave(t);
                }
            }
            list.0.borrow().entries.capacity()
        };
        let many = if cfg!(miri) { 100 } else { 10_000 };
        let peak = room(many, 1);
        assert_eq!(room(many, 20), peak);
        assert_eq!(room(1, 20), KEEP);
    }

    /// Wakers that use the list from within their own functions.
    #[test]
    fn wakers_may_use_the_list() {
        thread_local! {
            static LIST: WaitList = WaitList::default();
        }
        fn touch() {
            LIST.with(|l| {
                let t = l.join(0, Waker::noop());
                l.wake_first();
                l.leave(t);
            });
        }
        static TOUCHING: RawWakerVTable = RawWakerVTable::new(
            |p| {
                touch();
                RawWaker::new(p, &TOUCHING)
            },
            |_| touch(),
            |_| touch(),
            |_| touch(),
        );
        // SAFETY: the functions ignore the pointer, and only ever run on this
        // thread, whose list they use.
        let waker = |n: usize| unsafe { Waker::from_raw(RawWaker::new(n as *const (), &TOUCHING)) };
        let wakers = [1, 2, 3, 4].map(waker);
        LIST.with(|l| {
            let a = l.join(0, &wakers[0]);
            assert_eq!(l.poll(&a, &wakers[0]), Fate::Waiting);
            // Cloning the second one wakes the first.
            let b = l.join(0, &wakers[1]);
            assert_eq!(l.poll(&a, &wakers[2]), Fate::Chosen);
            // So does cloning the one that is to replace the second.
            assert_eq!(l.poll(&b, &wakers[2]), Fate::Chosen);
            l.leave(a);
            l.leave(b);
            let c = l.join(0, &wakers[3]);
            l.wake_all();
            assert_eq!(l.leave(c), Fate::Released);
            assert!(l.is_empty());
        });
    }
}
