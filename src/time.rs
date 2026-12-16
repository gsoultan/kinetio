//! Timers: `sleep`, `sleep_until`, `timeout` and `interval`.
//!
//! Each core keeps a hierarchical timing wheel: 6 levels of 64 slots, with
//! 1 ms slots at the bottom and each level 64 times coarser than the one
//! below, which covers about 2 years. Arming, cancelling and firing a timer
//! are O(1): entries live in a recycled slab and link into their slot's list
//! through indices, and each level keeps a 64-bit mask of occupied slots so
//! finding the next deadline is a few bit operations. A timer far in the
//! future moves down a level each time its coarse slot comes up. Cancelled
//! timers (the usual fate of a `timeout`) are unlinked at once rather than
//! left behind, so a busy server does not accumulate dead entries.
//!
//! Deadlines are rounded up to the next millisecond, as in Tokio. Nothing
//! here allocates after warmup, and the executor never arms a kernel timer
//! per sleep: it passes the next deadline as the timeout of the single
//! `io_uring_enter` it makes when it goes idle.

use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

const NONE: u32 = u32::MAX;
const LEVELS: usize = 6;
const SLOTS: usize = 64;
const BITS: u32 = 6;
/// Ticks the wheel can hold; later deadlines wait in the last slot.
const MAX_TICKS: u64 = (1 << (BITS * LEVELS as u32)) - 1;

enum EntryState {
    Free { next: u32 },
    Armed { waker: Option<Waker> },
    Fired,
}

struct Entry {
    gen: u32,
    state: EntryState,
    /// Tick (ms since the wheel's start) at which the timer fires.
    when: u64,
    prev: u32,
    next: u32,
    /// Where the entry is linked: level * 64 + slot.
    at: u16,
}

pub(crate) struct Timers {
    start: Instant,
    /// Every tick up to and including this one has been processed.
    elapsed: u64,
    heads: [u32; LEVELS * SLOTS],
    occupied: [u64; LEVELS],
    entries: Vec<Entry>,
    free: u32,
    armed: usize,
    /// The time of the last `fire`. Never ahead of the real time, so a
    /// deadline at or before it has certainly passed.
    pub(crate) last_now: Instant,
}

/// The level a timer due at `when` belongs on, seen from `elapsed`.
#[inline]
fn level_for(elapsed: u64, when: u64) -> usize {
    let masked = (elapsed ^ when) | (SLOTS as u64 - 1);
    let significant = 63 - masked.leading_zeros() as usize;
    (significant / BITS as usize).min(LEVELS - 1)
}

impl Timers {
    pub(crate) fn new(capacity: usize) -> Timers {
        let start = Instant::now();
        Timers {
            last_now: start,
            start,
            elapsed: 0,
            heads: [NONE; LEVELS * SLOTS],
            occupied: [0; LEVELS],
            entries: Vec::with_capacity(capacity),
            free: NONE,
            armed: 0,
        }
    }

    /// The tick a deadline falls in, rounded up.
    #[inline]
    fn tick_of(&self, deadline: Instant) -> u64 {
        let d = deadline.saturating_duration_since(self.start);
        let ms = d.as_millis() as u64 + (d.subsec_nanos() % 1_000_000 != 0) as u64;
        ms.min(MAX_TICKS)
    }

    #[inline]
    fn instant_of(&self, tick: u64) -> Instant {
        self.start + Duration::from_millis(tick)
    }

    fn link(&mut self, idx: u32) {
        let when = self.entries[idx as usize].when;
        // Never behind the processed ticks: such a timer fires next time.
        let when = when.max(self.elapsed + 1);
        let level = level_for(self.elapsed, when);
        let slot = ((when >> (level as u32 * BITS)) as usize) & (SLOTS - 1);
        let at = level * SLOTS + slot;
        let head = self.heads[at];
        {
            let e = &mut self.entries[idx as usize];
            e.at = at as u16;
            e.prev = NONE;
            e.next = head;
        }
        if head != NONE {
            self.entries[head as usize].prev = idx;
        }
        self.heads[at] = idx;
        self.occupied[level] |= 1 << slot;
    }

    fn unlink(&mut self, idx: u32) {
        let (at, prev, next) = {
            let e = &self.entries[idx as usize];
            (e.at as usize, e.prev, e.next)
        };
        if prev == NONE {
            self.heads[at] = next;
        } else {
            self.entries[prev as usize].next = next;
        }
        if next != NONE {
            self.entries[next as usize].prev = prev;
        }
        if self.heads[at] == NONE {
            self.occupied[at / SLOTS] &= !(1 << (at % SLOTS));
        }
    }

    fn register(&mut self, deadline: Instant, waker: &Waker) -> (u32, u32) {
        let when = self.tick_of(deadline);
        let state = EntryState::Armed {
            waker: Some(waker.clone()),
        };
        // The head of the free list is always free. Should it ever not be,
        // drop the list (its entries are then never reused, rather than
        // reused while armed) and add a new entry.
        let head = self.free;
        let reuse = match self.entries.get_mut(head as usize) {
            Some(e) => match e.state {
                EntryState::Free { next } => Some((e, next)),
                _ => None,
            },
            None => None,
        };
        let idx = if let Some((e, next)) = reuse {
            e.state = state;
            e.when = when;
            self.free = next;
            head
        } else {
            self.free = NONE;
            self.entries.push(Entry {
                gen: 0,
                state,
                when,
                prev: NONE,
                next: NONE,
                at: 0,
            });
            (self.entries.len() - 1) as u32
        };
        self.link(idx);
        self.armed += 1;
        (idx, self.entries[idx as usize].gen)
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
        if let EntryState::Armed { .. } = self.entries[idx as usize].state {
            self.unlink(idx);
            self.armed -= 1;
        }
        let free = self.free;
        let e = &mut self.entries[idx as usize];
        e.gen = e.gen.wrapping_add(1);
        e.state = EntryState::Free { next: free };
        self.free = idx;
    }

    /// The next tick at which some slot needs processing, and that slot.
    fn next_expiration(&self) -> Option<(u64, usize)> {
        for level in 0..LEVELS {
            let occupied = self.occupied[level];
            if occupied == 0 {
                continue;
            }
            let shift = level as u32 * BITS;
            let slot_range = 1u64 << shift;
            let level_range = slot_range << BITS;
            let now_slot = (self.elapsed >> shift) as u32 & (SLOTS as u32 - 1);
            let zeros = occupied.rotate_right(now_slot).trailing_zeros();
            let slot = ((zeros + now_slot) as usize) & (SLOTS - 1);
            let level_start = self.elapsed & !(level_range - 1);
            let mut tick = level_start + slot as u64 * slot_range;
            if tick + slot_range <= self.elapsed {
                // The slot is in the level's next rotation.
                tick += level_range;
            }
            return Some((tick.max(self.elapsed), level * SLOTS + slot));
        }
        None
    }

    pub(crate) fn next_deadline(&mut self) -> Option<Instant> {
        if self.armed == 0 {
            return None;
        }
        self.next_expiration().map(|(t, _)| self.instant_of(t))
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.armed == 0
    }

    pub(crate) fn len(&self) -> usize {
        self.armed
    }

    /// Fire every timer due at `now`. Returns how many fired.
    pub(crate) fn fire(&mut self, now: Instant) -> usize {
        self.last_now = now;
        let now_tick = now
            .saturating_duration_since(self.start)
            .as_millis()
            .min(MAX_TICKS as u128) as u64;
        let mut n = 0;
        while let Some((tick, at)) = self.next_expiration() {
            if tick > now_tick {
                break;
            }
            self.elapsed = tick;
            // Take the whole slot, then fire or move down each entry.
            let mut idx = self.heads[at];
            self.heads[at] = NONE;
            self.occupied[at / SLOTS] &= !(1 << (at % SLOTS));
            while idx != NONE {
                let next = self.entries[idx as usize].next;
                if self.entries[idx as usize].when <= now_tick {
                    let e = &mut self.entries[idx as usize];
                    if let EntryState::Armed { waker } = &mut e.state {
                        let w = waker.take();
                        e.state = EntryState::Fired;
                        self.armed -= 1;
                        n += 1;
                        if let Some(w) = w {
                            w.wake();
                        }
                    }
                } else {
                    self.link(idx);
                }
                idx = next;
            }
        }
        self.elapsed = self.elapsed.max(now_tick);
        n
    }
}

/// Wait until `duration` has elapsed.
pub fn sleep(duration: Duration) -> Sleep {
    let now = Instant::now();
    let mut s = sleep_until(now + duration);
    if duration.is_zero() {
        s.zero = true;
    }
    s
}

/// Wait until `deadline`.
pub fn sleep_until(deadline: Instant) -> Sleep {
    Sleep {
        deadline,
        entry: None,
        zero: false,
        _not_send: PhantomData,
    }
}

/// Future returned by [`sleep`] and [`sleep_until`].
#[derive(Debug)]
#[must_use = "futures do nothing unless polled"]
pub struct Sleep {
    deadline: Instant,
    entry: Option<(u32, u32)>,
    /// A zero-length sleep: ready on first poll.
    zero: bool,
    _not_send: PhantomData<*const ()>,
}

impl Sleep {
    /// When the sleep ends.
    pub fn deadline(&self) -> Instant {
        self.deadline
    }

    /// Whether the deadline has passed (reads the clock).
    pub fn is_elapsed(&self) -> bool {
        Instant::now() >= self.deadline
    }

    /// Move the deadline, re-arming the timer.
    pub fn reset(self: Pin<&mut Self>, deadline: Instant) {
        let this = self.get_mut();
        this.cancel();
        this.deadline = deadline;
        this.zero = false;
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
        let this = self.get_mut();
        if this.zero {
            return Poll::Ready(());
        }
        match this.entry {
            None => {
                let deadline = this.deadline;
                // Compare against the time the core last read instead of
                // reading the clock again: if the deadline passed after
                // that, the timer simply fires at the next tick.
                // Outside a runtime no timer can fire, so the sleep never
                // ends there (it cannot be woken).
                let entry = crate::runtime::try_with_timers(|t| {
                    if deadline <= t.last_now {
                        None
                    } else {
                        Some(t.register(deadline, cx.waker()))
                    }
                });
                match entry {
                    Some(None) => Poll::Ready(()),
                    Some(Some(e)) => {
                        this.entry = Some(e);
                        Poll::Pending
                    }
                    None => Poll::Pending,
                }
            }
            Some((idx, _)) => {
                let fired = crate::runtime::try_with_timers(|t| {
                    let fired = t.poll_entry(idx, cx.waker());
                    if fired {
                        t.release(idx);
                    }
                    fired
                })
                .unwrap_or(false);
                if fired {
                    this.entry = None;
                    // Make a second poll return Ready immediately.
                    this.zero = true;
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

impl<F> std::fmt::Debug for Timeout<F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Timeout")
            .field("deadline", &self.sleep.deadline())
            .finish_non_exhaustive()
    }
}

impl<F: Future> Future for Timeout<F> {
    type Output = Result<F::Output, Elapsed>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: `future` is structurally pinned: it is only ever reached
        // through this `Pin` and is never moved out; `Timeout` has no `Drop`
        // impl and is `Unpin` only when `F` is (the auto impl).
        let this = unsafe { self.get_unchecked_mut() };
        // SAFETY: see above; `this.future` stays where it is until dropped.
        if let Poll::Ready(v) = unsafe { Pin::new_unchecked(&mut this.future) }.poll(cx) {
            return Poll::Ready(Ok(v));
        }
        match Pin::new(&mut this.sleep).poll(cx) {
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
#[derive(Debug)]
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
            Some(s) => Pin::new(s).reset(at),
            None => self.sleep = Some(sleep_until(at)),
        }
        let s = self.sleep.get_or_insert_with(|| sleep_until(at));
        s.await;
        let now = Instant::now();
        self.next = at + self.period;
        if self.next <= now {
            let behind = (now - self.next).as_nanos() / self.period.as_nanos() + 1;
            self.next += self.period * behind as u32;
        }
        at
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fired(t: &Timers, idx: u32) -> bool {
        matches!(t.entries[idx as usize].state, EntryState::Fired)
    }

    /// Simple xorshift so the test needs no crates.
    fn rng(seed: &mut u64) -> u64 {
        *seed ^= *seed << 13;
        *seed ^= *seed >> 7;
        *seed ^= *seed << 17;
        *seed
    }

    /// Every timer fires at the first step at or after its deadline, never
    /// before, across all levels and with uneven jumps in time.
    #[test]
    fn wheel_fires_exactly_when_due() {
        let waker = Waker::noop();
        let mut t = Timers::new(0);
        let start = t.start;
        let mut seed = 0x9E37_79B9_7F4A_7C15;
        let mut timers = Vec::new();
        for i in 0..5000u64 {
            // Spread over 1 ms .. about 3 days, some sub-millisecond.
            let span = 1u64 << (rng(&mut seed) % 38);
            let ns = rng(&mut seed) % span + 1 + (i % 3) * 1000;
            let deadline = start + Duration::from_nanos(ns * 1000);
            let (idx, gen) = t.register(deadline, waker);
            timers.push((idx, gen, deadline, false));
        }
        // Cancel a fifth of them.
        for (k, tm) in timers.iter_mut().enumerate() {
            if k % 5 == 0 {
                t.release(tm.0);
                tm.3 = true;
            }
        }
        let mut now = start;
        let end = start + Duration::from_secs(4 * 24 * 3600);
        while now < end {
            let step = rng(&mut seed) % (1 << (rng(&mut seed) % 30)) + 1;
            now += Duration::from_micros(step);
            t.fire(now);
            for &(idx, _, deadline, cancelled) in &timers {
                if cancelled {
                    continue;
                }
                let due_tick = t.tick_of(deadline);
                let now_tick = now.duration_since(start).as_millis() as u64;
                assert_eq!(
                    fired(&t, idx),
                    now_tick >= due_tick,
                    "deadline {:?}, now {:?}",
                    deadline - start,
                    now - start
                );
            }
            if t.is_empty() {
                break;
            }
            // The wheel must never ask to sleep past a pending timer.
            let earliest = timers
                .iter()
                .filter(|tm| !tm.3 && !fired(&t, tm.0))
                .map(|tm| t.tick_of(tm.2))
                .min();
            if let Some(earliest) = earliest {
                let (next, _) = t.next_expiration().unwrap();
                assert!(next <= earliest, "next {next}, earliest {earliest}");
            }
        }
        assert!(t.is_empty());
    }
}
