//! Timers: `sleep`, `sleep_until`, `timeout` and `interval`.
//!
//! Each core keeps one min-heap of deadlines plus a slab of timer entries.
//! Nothing here allocates after warmup: entries are recycled through a free
//! list, and cancelling a timer just bumps the entry's generation so the
//! stale heap item is skipped when it reaches the top. The executor never
//! arms a kernel timer per sleep; it passes the earliest deadline as the
//! timeout of the single `io_uring_enter` it makes when it goes idle.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

const NONE: u32 = u32::MAX;

enum EntryState {
    Free { next: u32 },
    Armed { waker: Option<Waker> },
    Fired,
}

struct Entry {
    gen: u32,
    state: EntryState,
}

pub(crate) struct Timers {
    heap: BinaryHeap<Reverse<(Instant, u32, u32)>>,
    entries: Vec<Entry>,
    free: u32,
    armed: usize,
}

impl Timers {
    pub(crate) fn new(capacity: usize) -> Timers {
        Timers {
            heap: BinaryHeap::with_capacity(capacity),
            entries: Vec::with_capacity(capacity),
            free: NONE,
            armed: 0,
        }
    }

    fn register(&mut self, deadline: Instant, waker: &Waker) -> (u32, u32) {
        let idx = if self.free != NONE {
            let idx = self.free;
            let e = &mut self.entries[idx as usize];
            self.free = match e.state {
                EntryState::Free { next } => next,
                _ => unreachable!(),
            };
            e.state = EntryState::Armed {
                waker: Some(waker.clone()),
            };
            idx
        } else {
            self.entries.push(Entry {
                gen: 0,
                state: EntryState::Armed {
                    waker: Some(waker.clone()),
                },
            });
            (self.entries.len() - 1) as u32
        };
        let gen = self.entries[idx as usize].gen;
        self.heap.push(Reverse((deadline, idx, gen)));
        self.armed += 1;
        (idx, gen)
    }

    /// Returns true if fired; otherwise refreshes the waker.
    fn poll_entry(&mut self, idx: u32, waker: &Waker) -> bool {
        let e = &mut self.entries[idx as usize];
        match &mut e.state {
            EntryState::Fired => true,
            EntryState::Armed { waker: slot } => {
                match slot {
                    Some(w) if w.will_wake(waker) => {}
                    _ => *slot = Some(waker.clone()),
                }
                false
            }
            EntryState::Free { .. } => true,
        }
    }

    fn release(&mut self, idx: u32) {
        let e = &mut self.entries[idx as usize];
        if let EntryState::Armed { .. } = e.state {
            self.armed -= 1;
        }
        e.gen = e.gen.wrapping_add(1);
        e.state = EntryState::Free { next: self.free };
        self.free = idx;
    }

    /// Discard cancelled items at the top so `next_deadline` is exact.
    fn prune(&mut self) {
        while let Some(Reverse((_, idx, gen))) = self.heap.peek() {
            let e = &self.entries[*idx as usize];
            if e.gen == *gen && matches!(e.state, EntryState::Armed { .. }) {
                break;
            }
            self.heap.pop();
        }
    }

    pub(crate) fn next_deadline(&mut self) -> Option<Instant> {
        if self.armed == 0 {
            self.heap.clear();
            return None;
        }
        self.prune();
        self.heap.peek().map(|Reverse((d, _, _))| *d)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.armed == 0
    }

    /// Fire every timer due at `now`. Returns how many fired.
    pub(crate) fn fire(&mut self, now: Instant) -> usize {
        let mut n = 0;
        while let Some(Reverse((deadline, idx, gen))) = self.heap.peek().copied() {
            if deadline > now {
                break;
            }
            self.heap.pop();
            let e = &mut self.entries[idx as usize];
            if e.gen != gen {
                continue;
            }
            if let EntryState::Armed { waker } = &mut e.state {
                let w = waker.take();
                e.state = EntryState::Fired;
                self.armed -= 1;
                n += 1;
                if let Some(w) = w {
                    w.wake();
                }
            }
        }
        n
    }
}

/// Wait until `duration` has elapsed.
pub fn sleep(duration: Duration) -> Sleep {
    sleep_until(Instant::now() + duration)
}

/// Wait until `deadline`.
pub fn sleep_until(deadline: Instant) -> Sleep {
    Sleep {
        deadline,
        entry: None,
        _not_send: PhantomData,
    }
}

/// Future returned by [`sleep`] and [`sleep_until`].
#[must_use = "futures do nothing unless polled"]
pub struct Sleep {
    deadline: Instant,
    entry: Option<(u32, u32)>,
    _not_send: PhantomData<*const ()>,
}

impl Sleep {
    pub fn deadline(&self) -> Instant {
        self.deadline
    }

    pub fn is_elapsed(&self) -> bool {
        Instant::now() >= self.deadline
    }

    /// Move the deadline, re-arming the timer.
    pub fn reset(self: Pin<&mut Self>, deadline: Instant) {
        let this = unsafe { self.get_unchecked_mut() };
        this.cancel();
        this.deadline = deadline;
    }

    fn cancel(&mut self) {
        if let Some((idx, gen)) = self.entry.take() {
            crate::runtime::try_with_timers(|t| {
                if t.entries.get(idx as usize).map(|e| e.gen) == Some(gen) {
                    t.release(idx);
                }
            });
        }
    }
}

impl Future for Sleep {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = unsafe { self.get_unchecked_mut() };
        match this.entry {
            None => {
                if Instant::now() >= this.deadline {
                    return Poll::Ready(());
                }
                let deadline = this.deadline;
                this.entry = Some(crate::runtime::with_timers(|t| {
                    t.register(deadline, cx.waker())
                }));
                Poll::Pending
            }
            Some((idx, _)) => {
                let fired = crate::runtime::with_timers(|t| {
                    let fired = t.poll_entry(idx, cx.waker());
                    if fired {
                        t.release(idx);
                    }
                    fired
                });
                if fired {
                    this.entry = None;
                    // Make a second poll return Ready immediately.
                    this.deadline = Instant::now().min(this.deadline);
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            }
        }
    }
}

impl Drop for Sleep {
    fn drop(&mut self) {
        self.cancel();
    }
}

/// Error returned by [`timeout`] when the deadline passes first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Elapsed(());

impl std::fmt::Display for Elapsed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("deadline has elapsed")
    }
}

impl std::error::Error for Elapsed {}

impl From<Elapsed> for std::io::Error {
    fn from(_: Elapsed) -> std::io::Error {
        std::io::ErrorKind::TimedOut.into()
    }
}

/// Run `future`, giving up after `duration`.
pub fn timeout<F: Future>(duration: Duration, future: F) -> Timeout<F> {
    Timeout {
        future,
        sleep: sleep(duration),
    }
}

/// Future returned by [`timeout`].
#[must_use = "futures do nothing unless polled"]
pub struct Timeout<F> {
    future: F,
    sleep: Sleep,
}

impl<F: Future> Future for Timeout<F> {
    type Output = Result<F::Output, Elapsed>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = unsafe { self.get_unchecked_mut() };
        if let Poll::Ready(v) = unsafe { Pin::new_unchecked(&mut this.future) }.poll(cx) {
            return Poll::Ready(Ok(v));
        }
        match unsafe { Pin::new_unchecked(&mut this.sleep) }.poll(cx) {
            Poll::Ready(()) => Poll::Ready(Err(Elapsed(()))),
            Poll::Pending => Poll::Pending,
        }
    }
}

/// Create an [`Interval`] that ticks first at now + `period`, then every `period`.
pub fn interval(period: Duration) -> Interval {
    assert!(period > Duration::ZERO, "interval period must be non-zero");
    let start = Instant::now();
    Interval {
        next: start + period,
        period,
        sleep: None,
    }
}

/// Fires at a fixed period. Missed ticks are skipped, not bunched.
pub struct Interval {
    next: Instant,
    period: Duration,
    sleep: Option<Sleep>,
}

impl Interval {
    /// Wait for the next tick and return its scheduled time.
    pub async fn tick(&mut self) -> Instant {
        let at = self.next;
        match &mut self.sleep {
            Some(s) => unsafe { Pin::new_unchecked(&mut *s) }.reset(at),
            None => self.sleep = Some(sleep_until(at)),
        }
        let s = self.sleep.as_mut().unwrap();
        unsafe { Pin::new_unchecked(s) }.await;
        let now = Instant::now();
        self.next = at + self.period;
        if self.next <= now {
            let behind = (now - self.next).as_nanos() / self.period.as_nanos() + 1;
            self.next += self.period * behind as u32;
        }
        at
    }
}
