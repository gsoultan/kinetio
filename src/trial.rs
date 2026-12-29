//! Finds out whether polling before sleep makes an idle core get more done.
//!
//! Polling answers sooner, and what that is worth depends on the other side.
//! A client that waits for each reply sends its next request sooner, so more
//! work gets done; requests that arrive at their own pace arrive no faster,
//! and the polling is wasted CPU. The length of the idle gaps does not tell
//! the two apart, so the core tries both: for a short window now and then it
//! alternates between polling and not polling, compares how many tasks it
//! ran each way, and then keeps polling only if that got more done.
//!
//! Windows and the alternation follow one process-wide clock, so that all
//! cores switch together. Cores that share clients or CPUs would otherwise
//! blur each other's results.

use std::cell::Cell;

/// One stretch of polling or not polling, in nanoseconds.
const SLICE: u64 = 4_000_000;
/// Slices in a window: eight pairs of one of each.
const SLICES: u64 = 16;
const PAIRS: f64 = (SLICES / 2) as f64;
/// After a verdict, how many windows to wait before the next trial: this many
/// after a new verdict, twice as many each time it stays the same, up to
/// `MAX_WAIT` (4 s).
const MIN_WAIT: u64 = 8;
const MAX_WAIT: u64 = 64;

/// The state of one core's trials.
#[derive(Default)]
pub(crate) struct Trial {
    /// The verdict: polling gets more done.
    wins: Cell<bool>,
    /// The first window to take part in again.
    next: Cell<u64>,
    /// How many windows the last verdict made us wait.
    wait: Cell<u64>,
    /// The slice being measured, plus one; 0 when none is.
    slice: Cell<u64>,
    /// When the slice was entered, and the work count then.
    since: Cell<(u64, u64)>,
    /// The first half of the current pair: tasks per ns.
    first: Cell<f64>,
    /// Sum and sum of squares of the pairs' relative gains, and their count.
    gains: Cell<(f64, f64, u32)>,
}

/// Whether to poll in slice `i` of a window. The order within pairs
/// alternates (on, off, off, on), which cancels a steady drift in load.
fn polls_in(i: u64) -> bool {
    matches!(i % 4, 0 | 3)
}

impl Trial {
    /// Whether a window is being measured; [`poll`](Self::poll) must then
    /// decide every time.
    pub(crate) fn running(&self) -> bool {
        self.slice.get() != 0
    }

    /// Whether to poll now. `now` is the time on the process-wide clock and
    /// `work` the number of tasks this core has run so far.
    pub(crate) fn poll(&self, now: u64, work: u64) -> bool {
        let slice = now / SLICE;
        let (window, i) = (slice / SLICES, slice % SLICES);
        let current = self.slice.get();
        if current == 0 {
            // Join only at the start of a window.
            if i != 0 || window < self.next.get() {
                return self.wins.get();
            }
            self.gains.set((0.0, 0.0, 0));
        } else if current == slice + 1 {
            return polls_in(i);
        } else {
            self.end_slice(current - 1, now, work);
            if i == 0 || slice != current {
                // The window is over, or the core slept through a slice.
                self.slice.set(0);
                if slice == current {
                    self.decide(window);
                }
                return self.wins.get();
            }
        }
        self.slice.set(slice + 1);
        self.since.set((now, work));
        polls_in(i)
    }

    fn end_slice(&self, slice: u64, now: u64, work: u64) {
        let (t, w) = self.since.get();
        let rate = work.wrapping_sub(w) as f64 / now.saturating_sub(t).max(1) as f64;
        let i = slice % SLICES;
        if i % 2 == 0 {
            self.first.set(rate);
            return;
        }
        let (on, off) = if polls_in(i) {
            (rate, self.first.get())
        } else {
            (self.first.get(), rate)
        };
        if on + off > 0.0 {
            let gain = 2.0 * (on - off) / (on + off);
            let (sum, squares, n) = self.gains.get();
            self.gains.set((sum + gain, squares + gain * gain, n + 1));
        }
    }

    /// Judge the trial that ended just before `window`.
    fn decide(&self, window: u64) {
        let (sum, squares, n) = self.gains.get();
        if f64::from(n) != PAIRS {
            return;
        }
        let mean = sum / PAIRS;
        let error = ((squares / PAIRS - mean * mean).max(0.0) / (PAIRS - 1.0)).sqrt();
        // To start polling takes a clear gain; to stop, the lack of one.
        let won = self.wins.get();
        let wins = mean > if won { 0.02 } else { 0.03 };
        if wins && !won && mean < 2.5 * error {
            // A gain, but it may be chance: ask again soon.
            self.next.set(window + 1);
            return;
        }
        // Each trial costs half a window of the worse way, so try less often
        // while the verdict stays the same.
        let wait = if wins == won {
            (self.wait.get() * 2).clamp(MIN_WAIT, MAX_WAIT)
        } else {
            MIN_WAIT
        };
        self.wins.set(wins);
        self.wait.set(wait);
        self.next.set(window + wait);
    }

    /// Whether the last verdict was that polling gets more done.
    pub(crate) fn wins(&self) -> bool {
        self.wins.get()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Run for `ms` with an idle spell every 20 µs; `work` gives the tasks
    /// run in one spell when polling and when not. Returns how many of the
    /// spells were polled.
    fn run(t: &Trial, clock: &mut u64, ms: u64, work: impl Fn(bool, u64) -> u64) -> f64 {
        const SPELL: u64 = 20_000;
        let (mut done, mut polled) = (0, 0);
        let n = ms * 1_000_000 / SPELL;
        for i in 0..n {
            let on = t.poll(*clock, done);
            polled += u64::from(on);
            done += work(on, i);
            *clock += SPELL;
        }
        polled as f64 / n as f64
    }

    #[cfg_attr(miri, ignore = "slow, and nothing in it is unsafe")]
    #[test]
    fn polls_only_where_it_gets_more_done() {
        let (t, mut clock) = (Trial::default(), 0);
        // Work that comes at its own pace: only the trials poll.
        let share = run(&t, &mut clock, 10_000, |_, _| 10);
        assert!(!t.wins.get());
        assert!(share < 0.03, "polled {share}");
        // A client that waits for replies: polling gets 20% more done.
        run(&t, &mut clock, 5_000, |on, _| if on { 12 } else { 10 });
        assert!(t.wins.get());
        let share = run(&t, &mut clock, 5_000, |on, _| if on { 12 } else { 10 });
        assert!(share > 0.9, "polled {share}");
        // And back.
        run(&t, &mut clock, 5_000, |_, _| 10);
        assert!(!t.wins.get());
    }

    #[test]
    fn a_waiting_client_is_noticed_at_once() {
        let (t, mut clock) = (Trial::default(), SLICE * 1001);
        run(&t, &mut clock, 130, |on, i| {
            10 + i % 3 + if on { 2 } else { 0 }
        });
        assert!(t.wins.get());
    }

    #[cfg_attr(miri, ignore = "slow, and nothing in it is unsafe")]
    #[test]
    fn noise_and_drift_are_not_a_gain() {
        let (t, mut clock) = (Trial::default(), 0);
        // Load that grows all the time, with bursts.
        let start = std::cell::Cell::new(0u64);
        let share = run(&t, &mut clock, 20_000, |_, i| {
            start.set(start.get() + 1);
            10 + start.get() / 50_000 + if i % 7 == 0 { 5 } else { 0 }
        });
        assert!(share < 0.03, "polled {share}");
    }

    #[test]
    fn a_core_that_sleeps_through_a_window_drops_it() {
        let t = Trial::default();
        assert!(t.poll(0, 0) && t.running());
        assert!(!t.poll(SLICE * 5, 100));
        assert!(!t.running() && !t.wins.get());
        // Nothing ran at all: no verdict, and no division by zero.
        let mut clock = SLICE * SLICES;
        run(&t, &mut clock, 100, |_, _| 0);
        assert!(!t.wins.get());
    }
}
