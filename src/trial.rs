//! Finds out whether polling before sleep is worth it for an idle core.
//!
//! Polling answers sooner, and what that is worth depends on the other side.
//! A client that waits for each reply sends its next request sooner, so more
//! work gets done; requests that arrive at their own pace arrive no faster,
//! and the polling is wasted CPU. The length of the idle gaps does not tell
//! the two apart, so the core tries both: for a short window now and then it
//! alternates between polling and not polling, compares how many tasks it
//! ran and how much CPU time it took each way, and then keeps polling only
//! if it got enough more done for that.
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
/// After a verdict, how many windows to wait at most before the next trial:
/// this many after a new verdict, twice as many each time it stays the same,
/// up to `MAX_WAIT` (4 s).
const MIN_WAIT: u64 = 8;
const MAX_WAIT: u64 = 64;
/// The price of CPU time: polling that takes 50% more of it has to get 10%
/// more done. Measured, polling takes 60 to 100% more and gets 20 to 40% more
/// done with HTTP clients that wait for each reply, 30% and 5% with gRPC,
/// and up to 100% and nothing with requests that arrive at their own pace.
const PRICE: f64 = 0.2;

/// The state of one core's trials.
#[derive(Default)]
pub(crate) struct Trial {
    /// The verdict: polling is worth it. None before the first trial.
    wins: Cell<Option<bool>>,
    /// The first window to take part in again, or the one in which the trial
    /// that is not complete yet began.
    next: Cell<u64>,
    /// How many windows the last verdict made us wait.
    wait: Cell<u64>,
    /// The slice being measured, plus one; 0 when none is.
    slice: Cell<u64>,
    /// When the slice was entered, and the work count and CPU time then.
    since: Cell<(u64, u64, u64)>,
    /// The first half of the current pair: tasks per ns.
    first: Cell<f64>,
    /// Sum and sum of squares of the pairs' relative gains, and their count.
    gains: Cell<(f64, f64, u32)>,
    /// CPU time and length of all slices so far: those without polling, and
    /// those with.
    cpu: Cell<[(u64, u64); 2]>,
}

/// By how much `on` is more than `off`, as a share of their mean.
fn more(on: f64, off: f64) -> f64 {
    if on + off > 0.0 {
        2.0 * (on - off) / (on + off)
    } else {
        0.0
    }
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

    /// Whether to poll now. `now` is the time on the process-wide clock,
    /// `work` the number of tasks this core has run so far, and `cpu` tells
    /// how much CPU time its thread has used. `untried` is the answer before
    /// the first trial.
    pub(crate) fn poll(&self, now: u64, work: u64, untried: bool, cpu: impl Fn() -> u64) -> bool {
        let slice = now / SLICE;
        let (window, i) = (slice / SLICES, slice % SLICES);
        let current = self.slice.get();
        if current == 0 {
            // Join only at the start of a window.
            if i != 0 || window < self.next.get() {
                return self.wins.get().unwrap_or(untried);
            }
            // A trial that was cut short goes on, unless that is long ago.
            if self.gains.get().2 == 0 || window > self.next.get() + MAX_WAIT {
                self.next.set(window);
                self.gains.take();
                self.cpu.take();
            }
        } else if current == slice + 1 {
            return polls_in(i);
        } else {
            // A core that slept or was busy through a whole slice cannot
            // tell how much of its work belongs to the one before.
            let cut = slice != current;
            if !cut {
                self.end_slice(current - 1, now, work, cpu());
            }
            if i == 0 || cut {
                self.slice.set(0);
                self.decide(window, untried);
                return self.wins.get().unwrap_or(untried);
            }
        }
        self.slice.set(slice + 1);
        self.since.set((now, work, cpu()));
        polls_in(i)
    }

    fn end_slice(&self, slice: u64, now: u64, work: u64, cpu: u64) {
        let (t, w, c) = self.since.get();
        let time = now.saturating_sub(t).max(1);
        let rate = work.wrapping_sub(w) as f64 / time as f64;
        let i = slice % SLICES;
        let mut all = self.cpu.get();
        let (used, of) = &mut all[usize::from(polls_in(i))];
        *used += cpu.saturating_sub(c);
        *of += time;
        self.cpu.set(all);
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
            let gain = more(on, off);
            let (sum, squares, n) = self.gains.get();
            self.gains.set((sum + gain, squares + gain * gain, n + 1));
        }
    }

    /// Judge the trial that ended just before `window`, or in it, if enough
    /// pairs are complete. Otherwise it goes on in the next window.
    fn decide(&self, window: u64, untried: bool) {
        let (sum, squares, n) = self.gains.get();
        let n = f64::from(n);
        if n < PAIRS {
            return;
        }
        let mean = sum / n;
        let error = ((squares / n - mean * mean).max(0.0) / (n - 1.0)).sqrt();
        let [off, on] = self.cpu.take().map(|(c, t)| c as f64 / t.max(1) as f64);
        self.gains.take();
        let cost = more(on, off);
        let worth = mean - PRICE * cost;
        // To start polling takes a clear gain. To stop has to save CPU time
        // or get more done: otherwise a core that is busy anyway goes on, and
        // then need not find out first when the load changes to one that
        // waits for its replies. A core can also take the time to poll from
        // the thread it waits for, and then it costs work, but no CPU time.
        let won = self.wins.get().unwrap_or(untried);
        let wins = if won {
            worth > 0.0 || (cost < 0.1 && mean > -2.5 * error.max(0.01))
        } else {
            worth > 0.03
        };
        if wins && !won && mean.max(worth) < 2.5 * error {
            // A gain, but it may be chance: ask again soon.
            self.next.set(window + 1);
            return;
        }
        self.wins.set(Some(wins));
        self.try_again(window, wins == won);
    }

    /// Set the next trial, after one that ended just before `window`.
    fn try_again(&self, window: u64, same: bool) {
        // Each trial costs half a window of the worse way, so try less often
        // while the verdict stays the same.
        let wait = if same {
            (self.wait.get() * 2).clamp(MIN_WAIT, MAX_WAIT)
        } else {
            MIN_WAIT
        };
        self.wait.set(wait);
        // At a multiple, so that cores with different waits meet: they gain
        // from each other's polling if they share clients, and each sees all
        // of that only if they try it together.
        self.next.set((window / wait + 1) * wait);
    }

    /// Whether the last verdict was that polling is worth it.
    pub(crate) fn wins(&self) -> bool {
        self.wins.get() == Some(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SPELL: u64 = 20_000;

    /// A core that goes idle once in every 20 µs, for long gaps or short.
    struct Core {
        trial: Trial,
        clock: u64,
        work: u64,
        cpu: Cell<u64>,
        short: bool,
    }

    impl Core {
        fn new(short: bool) -> Self {
            Core {
                trial: Trial::default(),
                clock: 0,
                work: 0,
                cpu: Cell::new(0),
                short,
            }
        }

        /// Run for `ms`. `work` gives the tasks run in one spell and `cpu`
        /// the share of the time that takes, when polling and when not.
        /// Returns how many of the spells were polled.
        fn run(&mut self, ms: u64, work: impl Fn(bool, u64) -> u64, cpu: [f64; 2]) -> f64 {
            let mut polled = 0;
            let n = ms * 1_000_000 / SPELL;
            for i in 0..n {
                let on = self
                    .trial
                    .poll(self.clock, self.work, self.short, || self.cpu.get());
                polled += u64::from(on);
                self.work += work(on, i);
                let share = cpu[usize::from(!on)];
                self.cpu.set(self.cpu.get() + (share * SPELL as f64) as u64);
                self.clock += SPELL;
            }
            polled as f64 / n as f64
        }
    }

    /// Shares of the time that a core is busy, when polling and when not.
    const DEAR: [f64; 2] = [0.9, 0.3];
    const FAIR: [f64; 2] = [0.9, 0.7];
    const FREE: [f64; 2] = [1.0, 1.0];

    #[cfg_attr(miri, ignore = "slow, and nothing in it is unsafe")]
    #[test]
    fn polls_only_where_it_gets_more_done() {
        for short in [false, true] {
            let mut c = Core::new(short);
            // Work that comes at its own pace: only the trials poll.
            c.run(200, |_, _| 10, DEAR);
            let share = c.run(10_000, |_, _| 10, DEAR);
            assert!(!c.trial.wins());
            assert!(share < 0.03, "polled {share}");
            // A client that waits for replies: polling gets 20% more done.
            c.run(5_000, |on, _| if on { 12 } else { 10 }, FAIR);
            assert!(c.trial.wins());
            let share = c.run(5_000, |on, _| if on { 12 } else { 10 }, FAIR);
            assert!(share > 0.9, "polled {share}");
            // And back.
            c.run(5_000, |_, _| 10, DEAR);
            assert!(!c.trial.wins());
        }
    }

    #[test]
    fn short_gaps_are_polled_until_a_trial() {
        for short in [false, true] {
            let mut c = Core::new(short);
            // In the middle of a window, which is too late to join it.
            c.clock = SLICE * 3;
            assert_eq!(c.run(40, |_, _| 10, DEAR), f64::from(u8::from(short)));
        }
    }

    #[cfg_attr(miri, ignore = "slow, and nothing in it is unsafe")]
    #[test]
    fn more_work_has_a_price() {
        for short in [false, true] {
            let mut c = Core::new(short);
            // 5% more work for a third more CPU time.
            c.run(5_000, |on, _| if on { 105 } else { 100 }, [0.8, 0.6]);
            assert!(!c.trial.wins());
            // Half as much again, for twice the CPU time.
            c.run(5_000, |on, _| if on { 150 } else { 100 }, [1.0, 0.5]);
            assert!(c.trial.wins());
        }
    }

    /// A core that is busy anyway saves nothing if it stops, and has to poll
    /// at once when the load changes to one that waits for its replies.
    #[cfg_attr(miri, ignore = "slow, and nothing in it is unsafe")]
    #[test]
    fn polling_goes_on_while_it_costs_nothing() {
        let mut c = Core::new(true);
        let share = c.run(10_000, |_, i| 10 + i % 3, FREE);
        assert!(share > 0.9, "polled {share}");
    }

    /// A core can take the time to poll from the very thread that it waits
    /// for. Its own CPU time is then the same either way.
    #[cfg_attr(miri, ignore = "slow, and nothing in it is unsafe")]
    #[test]
    fn polling_that_gets_less_done_stops() {
        for won in [false, true] {
            let mut c = Core::new(true);
            if won {
                c.run(5_000, |on, _| if on { 12 } else { 10 }, FAIR);
                assert!(c.trial.wins());
            }
            c.run(5_000, |on, _| if on { 7 } else { 10 }, [0.86, 0.83]);
            assert!(!c.trial.wins());
            let share = c.run(5_000, |on, _| if on { 7 } else { 10 }, [0.86, 0.83]);
            assert!(share < 0.03, "polled {share}");
        }
    }

    /// A long task now and then can cut every trial short.
    #[cfg_attr(miri, ignore = "slow, and nothing in it is unsafe")]
    #[test]
    fn trials_that_are_cut_short_add_up() {
        for before in [None, Some(false), Some(true)] {
            let mut c = Core::new(true);
            c.trial.wins.set(before);
            let mut share = 0.0;
            for _ in 0..200 {
                share += c.run(50, |_, _| 10, DEAR) / 200.0;
                c.clock += 2 * SLICE;
            }
            assert_eq!(c.trial.wins.get(), Some(false));
            assert!(share < 0.05, "polled {share}");
        }
    }

    #[test]
    fn a_trial_forgets_what_it_saw_long_ago() {
        let mut c = Core::new(false);
        // Cut short after six pairs in which polling got more done.
        c.run(50, |on, _| if on { 12 } else { 10 }, FAIR);
        c.clock = SLICE * SLICES * (MAX_WAIT + 10);
        // Now it gets nothing more done, and two pairs cannot tell.
        c.run(17, |_, _| 10, DEAR);
        c.clock += 2 * SLICE;
        c.run(1, |_, _| 10, DEAR);
        assert!(!c.trial.running());
        assert_eq!(c.trial.wins.get(), None);
    }

    /// Where sleeping takes more CPU time than polling, the next verdict is
    /// clear without more work done, and settles it.
    #[cfg_attr(miri, ignore = "slow, and nothing in it is unsafe")]
    #[test]
    fn polling_that_saves_cpu_time_wins() {
        let mut c = Core::new(false);
        c.run(5_000, |_, i| 10 + i % 7, [0.7, 0.9]);
        assert!(c.trial.wins());
        let share = c.run(5_000, |_, i| 10 + i % 7, [0.7, 0.9]);
        assert!(share > 0.9, "polled {share}");
    }

    /// Cores that share clients gain from each other's polling. So whatever
    /// each of them found before, they try it at the same time.
    #[test]
    fn cores_with_different_verdicts_meet_again() {
        // In which windows a core tries it if its verdict changes there.
        let windows = |changes: &[u64]| {
            let c = Core::new(true);
            let mut tries = vec![5];
            while tries[tries.len() - 1] < 500 {
                let window = tries[tries.len() - 1];
                c.trial.try_again(window + 1, !changes.contains(&window));
                tries.push(c.trial.next.get());
            }
            tries
        };
        let steady = windows(&[]);
        let changing = windows(&[5, 16, 64, 128, 136]);
        assert_eq!(steady[steady.len() - 5..], [256, 320, 384, 448, 512]);
        assert_eq!(changing[..7], [5, 8, 16, 24, 32, 64, 72]);
        let late: Vec<_> = steady.iter().filter(|w| **w > 64).collect();
        assert!(late.iter().all(|w| changing.contains(w)), "{changing:?}");
    }

    #[test]
    fn a_waiting_client_is_noticed_at_once() {
        let mut c = Core::new(false);
        c.clock = SLICE * 1001;
        c.run(130, |on, i| 10 + i % 3 + if on { 2 } else { 0 }, FAIR);
        assert!(c.trial.wins());
    }

    #[cfg_attr(miri, ignore = "slow, and nothing in it is unsafe")]
    #[test]
    fn noise_and_drift_are_not_a_gain() {
        let mut c = Core::new(false);
        // Load that grows all the time, with bursts.
        let load = |_, i: u64| 10 + i / 50_000 + if i % 7 == 0 { 5 } else { 0 };
        let share = c.run(20_000, load, DEAR);
        assert!(share < 0.03, "polled {share}");
    }

    #[test]
    fn a_core_that_sleeps_through_a_window_drops_it() {
        let mut c = Core::new(false);
        let cpu = || 0;
        assert!(c.trial.poll(0, 0, false, cpu) && c.trial.running());
        assert!(!c.trial.poll(SLICE * 5, 100, false, cpu));
        assert!(!c.trial.running() && !c.trial.wins());
        // Nothing ran at all: no verdict, and no division by zero.
        c.clock = SLICE * SLICES;
        c.run(100, |_, _| 0, [0.0, 0.0]);
        assert!(!c.trial.wins());
    }
}
