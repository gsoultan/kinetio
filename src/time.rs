//! Timers: `sleep`, `sleep_until`, `timeout` and `interval`.
//!
//! Each core keeps a hierarchical timing wheel: 6 levels of 64 slots, with
//! 1 ms slots at the bottom and each level 64 times coarser than the one
//! below, which covers about 2 years. A timer due later than that waits in
//! the last slot and is put in place again when that slot comes up. Arming,
//! cancelling and firing a timer are O(1): entries live in a recycled slab
//! and link into their slot's list through indices, and each level keeps a
//! 64-bit mask of occupied slots so finding the next deadline is a few bit
//! operations. A timer far in the future moves down a level each time its
//! coarse slot comes up. Cancelled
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

use crate::runtime::Home;

const NONE: u32 = u32::MAX;
const LEVELS: usize = 6;
const SLOTS: usize = 64;
const BITS: u32 = 6;
/// How many ticks ahead the wheel can place a timer: up to the last slot of
/// the top level that is not the current one.
const MAX_AHEAD: u64 = (SLOTS as u64 - 1) << (BITS * (LEVELS as u32 - 1));

enum EntryState {
    Free { next: u32 },
    Armed { waker: Option<Waker> },
    Fired,
}

struct Entry {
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
        // Only a head start: the list grows as needed, so a capacity there is
        // no memory for is not an error.
        let mut entries = Vec::new();
        let _ = entries.try_reserve(capacity);
        Timers {
            last_now: start,
            start,
            elapsed: 0,
            heads: [NONE; LEVELS * SLOTS],
            occupied: [0; LEVELS],
            entries,
            free: NONE,
            armed: 0,
        }
    }

    /// The tick a deadline falls in, rounded up.
    #[inline]
    fn tick_of(&self, deadline: Instant) -> u64 {
        let d = deadline.saturating_duration_since(self.start);
        let ms = u64::from(d.subsec_nanos().div_ceil(1_000_000));
        d.as_secs().saturating_mul(1000).saturating_add(ms)
    }

    #[inline]
    fn instant_of(&self, tick: u64) -> Instant {
        self.start + Duration::from_millis(tick)
    }

    fn link(&mut self, idx: u32) {
        let when = self.entries[idx as usize].when;
        // Never behind the processed ticks: such a timer fires next time.
        // One too far ahead goes as far as the wheel reaches; `fire` finds it
        // there before its time and links it again.
        let when = when.clamp(self.elapsed + 1, self.elapsed + MAX_AHEAD);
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

    fn register(&mut self, deadline: Instant, waker: &Waker) -> u32 {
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
        idx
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
        self.entries[idx as usize].state = EntryState::Free { next: free };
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
        let up = now.saturating_duration_since(self.start);
        let now_tick = up.as_secs() * 1000 + u64::from(up.subsec_millis());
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
                            crate::task::wake(w);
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

/// `now + duration`, or 30 years from now where that is past what the clock
/// can express: `Duration::MAX` is a common way to say "never".
pub(crate) fn after(now: Instant, duration: Duration) -> Instant {
    const FAR: Duration = Duration::from_secs(30 * 365 * 24 * 3600);
    now.checked_add(duration).unwrap_or_else(|| now + FAR)
}

/// Wait until `duration` has elapsed. One too long for the clock to express,
/// such as [`Duration::MAX`], waits for 30 years.
pub fn sleep(duration: Duration) -> Sleep {
    let mut s = sleep_until(after(Instant::now(), duration));
    if duration.is_zero() {
        s.zero = true;
    }
    s
}

/// Wait until `deadline`.
pub fn sleep_until(deadline: Instant) -> Sleep {
    Sleep {
        deadline,
        entry: NONE,
        home: Home::NONE,
        zero: false,
        _not_send: PhantomData,
    }
}

/// Future returned by [`sleep`] and [`sleep_until`].
#[derive(Debug)]
#[must_use = "futures do nothing unless polled"]
pub struct Sleep {
    deadline: Instant,
    /// Its timer, once armed, or `NONE`.
    entry: u32,
    /// The core that timer is on.
    home: Home,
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

    /// Give the timer back to the core it is on, if that is still there.
    fn cancel(&mut self) {
        let idx = std::mem::replace(&mut self.entry, NONE);
        if idx == NONE {
            return;
        }
        let home = self.home;
        let released = crate::runtime::with_timers(|here, t| {
            if here == home {
                t.release(idx);
            }
            here == home
        });
        if released != Some(true) {
            crate::runtime::with_timers_at(home, |t| t.release(idx));
        }
    }
}

impl Future for Sleep {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = &mut *self;
        if this.zero {
            return Poll::Ready(());
        }
        // Outside a runtime no timer can fire, so the sleep never ends there
        // (it cannot be woken).
        let fired = crate::runtime::with_timers(|here, t| {
            if this.entry != NONE && this.home == here {
                let fired = t.poll_entry(this.entry, cx.waker());
                if fired {
                    t.release(this.entry);
                    this.entry = NONE;
                }
                return Some(fired);
            }
            if this.entry != NONE {
                return None;
            }
            // Compare against the time the core last read instead of reading
            // the clock again: if the deadline passed after that, the timer
            // simply fires at the next tick.
            let passed = this.deadline <= t.last_now;
            if !passed {
                this.entry = t.register(this.deadline, cx.waker());
                this.home = here;
            }
            Some(passed)
        });
        match fired {
            Some(Some(true)) => {
                // Make a second poll return Ready immediately.
                this.zero = true;
                Poll::Ready(())
            }
            Some(None) => {
                // Armed on another runtime of this thread, which cannot run
                // now: this one takes over.
                this.cancel();
                self.poll(cx)
            }
            _ => Poll::Pending,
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

/// Run `future`, giving up after `duration`. One too long for the clock to
/// express, such as [`Duration::MAX`], is as good as none.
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

/// Create an [`Interval`] that ticks first at now + `period`, then every
/// `period`. A period of zero counts as a millisecond, the shortest time a
/// timer can wait.
pub fn interval(period: Duration) -> Interval {
    let period = if period.is_zero() {
        Duration::from_millis(1)
    } else {
        period
    };
    Interval {
        next: after(Instant::now(), period),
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
        self.next = next_tick(at, self.period, Instant::now());
        at
    }
}

/// The first tick after `now` of an interval that ticked at `at`.
fn next_tick(at: Instant, period: Duration, now: Instant) -> Instant {
    let next = after(at, period);
    if next > now {
        return next;
    }
    // At least one tick was missed: skip to the one after `now`, a whole
    // number of periods after `at`.
    let period = period.as_nanos().max(1);
    let late = now.saturating_duration_since(at).as_nanos();
    let ahead = late / period * period + period;
    let secs = u64::try_from(ahead / 1_000_000_000).unwrap_or(u64::MAX);
    after(at, Duration::new(secs, (ahead % 1_000_000_000) as u32))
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
    #[cfg_attr(miri, ignore = "slow, and nothing in it is unsafe")]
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
            let idx = t.register(deadline, waker);
            timers.push((idx, deadline, false));
        }
        // Cancel a fifth of them.
        for (k, tm) in timers.iter_mut().enumerate() {
            if k % 5 == 0 {
                t.release(tm.0);
                tm.2 = true;
            }
        }
        let mut now = start;
        let end = start + Duration::from_secs(4 * 24 * 3600);
        while now < end {
            let step = rng(&mut seed) % (1 << (rng(&mut seed) % 30)) + 1;
            now += Duration::from_micros(step);
            t.fire(now);
            for &(idx, deadline, cancelled) in &timers {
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
                .filter(|tm| !tm.2 && !fired(&t, tm.0))
                .map(|tm| t.tick_of(tm.1))
                .min();
            if let Some(earliest) = earliest {
                let (next, _) = t.next_expiration().unwrap();
                assert!(next <= earliest, "next {next}, earliest {earliest}");
            }
        }
        assert!(t.is_empty());
    }

    const YEAR: Duration = Duration::from_secs(365 * 24 * 3600);

    /// Go from deadline to deadline as an idle core does, until nothing is
    /// armed or `end`. Returns the time reached and how often the core woke.
    fn sleep_through(t: &mut Timers, mut now: Instant, end: Instant) -> (Instant, u32) {
        let mut wakeups = 0;
        while let Some(next) = t.next_deadline() {
            if next > end {
                break;
            }
            now = now.max(next);
            t.fire(now);
            wakeups += 1;
            assert!(wakeups < 1000, "the core wakes over and over");
        }
        (now, wakeups)
    }

    /// The wheel spans about two years. That must not be the longest a core
    /// can run.
    #[test]
    fn timers_work_on_a_core_that_has_run_for_years() {
        let waker = Waker::noop();
        for years in [1, 2, 3, 10, 40] {
            let mut t = Timers::new(0);
            let now = t.start + YEAR * years;
            t.fire(now);
            let soon = t.register(now + Duration::from_millis(5), waker);
            let later = t.register(now + Duration::from_secs(5), waker);
            assert_eq!(t.fire(now + Duration::from_millis(4)), 0, "{years} years");
            assert_eq!(t.fire(now + Duration::from_millis(5)), 1, "{years} years");
            assert!(fired(&t, soon) && !fired(&t, later));
            let (end, _) = sleep_through(&mut t, now, now + YEAR);
            assert!(fired(&t, later), "{years} years");
            assert_eq!(end - now, Duration::from_secs(5), "{years} years");
        }
    }

    /// Nor the longest a timer can wait: it must not fire early, and the
    /// core must not keep waking up to look at it.
    #[test]
    fn a_timer_can_be_years_away() {
        let waker = Waker::noop();
        for years in [1, 3, 30, 400] {
            let mut t = Timers::new(0);
            let start = t.start;
            let deadline = start + YEAR * years + Duration::from_micros(300);
            let far = t.register(deadline, waker);
            let (end, wakeups) = sleep_through(&mut t, start, start + YEAR * (years + 1));
            assert!(fired(&t, far), "{years} years");
            assert!(end >= deadline, "fired {:?} early", deadline - end);
            assert!(end - deadline < Duration::from_millis(1));
            assert!(
                wakeups < 20 + 2 * years,
                "{wakeups} wake-ups in {years} years"
            );
        }
    }

    /// However far behind an interval falls, its next tick is in the future.
    #[test]
    fn a_late_interval_catches_up_in_one_step() {
        crate::block_on(async {
            let now = Instant::now();
            for (period, late) in [
                (Duration::from_nanos(1), Duration::from_secs(10)),
                (Duration::from_micros(7), Duration::from_secs(3600)),
                (Duration::from_secs(1), Duration::from_millis(2500)),
                (YEAR, Duration::from_millis(1)),
            ] {
                let Some(at) = now.checked_sub(late) else {
                    continue; // the machine started less than `late` ago
                };
                let mut i = Interval {
                    next: at,
                    period,
                    sleep: None,
                };
                assert_eq!(i.tick().await, at);
                assert!(i.next > now, "{period:?} period, {late:?} late");
                // Still a whole number of periods after the first.
                assert_eq!((i.next - at).as_nanos() % period.as_nanos(), 0);
            }
        });
    }
}
