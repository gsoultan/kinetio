//! Finds out whether polling before sleep is worth it for an idle core, and
//! for how long.
//!
//! Polling answers sooner, and what that is worth depends on the other side.
//! A client that waits for each reply sends its next request sooner, so more
//! work gets done; requests that arrive at their own pace arrive no faster,
//! and the polling is wasted CPU. The length of the idle gaps does not tell
//! the two apart, so the core tries it out: for a short window now and then it
//! takes turns between not polling, polling for a short time and for a long
//! one, compares how many tasks it ran and how much CPU time it took each way,
//! and then polls only for as long as got enough more done for that.
//!
//! Windows and the turns follow one process-wide clock, so that all cores
//! switch together. Cores that share clients or CPUs would otherwise blur each
//! other's results.

use std::cell::Cell;

/// How long an idle core polls before it sleeps.
#[derive(Clone, Copy, Debug, PartialEq, PartialOrd)]
pub(crate) enum Polling {
    No,
    Short,
    Long,
}
use Polling::{Long, No, Short};

/// One stretch of polling in one way, in nanoseconds.
const SLICE: u64 = 4_000_000;
/// The order of the ways. Every other round goes back, which cancels a steady
/// drift in load.
const TURNS: [Polling; 6] = [Short, Long, No, No, Long, Short];
/// Slices in a window: eight rounds of one of each.
const SLICES: u64 = 24;
const ROUNDS: f64 = (SLICES / 3) as f64;
/// What a trial compares.
const MATCHES: [(Polling, Polling); 3] = [(Long, Short), (Long, No), (Short, No)];
/// After a verdict, how many windows to wait at most before the next trial:
/// this many after a new verdict, twice as many each time it stays the same,
/// up to `MAX_WAIT` (4 s), or `MAX_ASLEEP` (15 s) if polling is not worth it.
/// With little to do, a trial takes more CPU time than the work, and noticing
/// late that polling would pay only costs some latency.
const MIN_WAIT: u64 = 5;
const MAX_WAIT: u64 = 40;
const MAX_ASLEEP: u64 = 160;
/// The price of CPU time: polling that takes 50% more of it has to get 10%
/// more done. Measured, polling takes 60 to 100% more and gets 20 to 40% more
/// done with HTTP clients that wait for each reply, 30% and 5% with gRPC,
/// and up to 100% and nothing with requests that arrive at their own pace.
const PRICE: f64 = 0.2;

/// The state of one core's trials.
#[derive(Default)]
pub(crate) struct Trial {
    /// The verdict: this is worth it. None before the first trial.
    verdict: Cell<Option<Polling>>,
    /// The first window to take part in again, or the one in which the trial
    /// that is not complete yet began.
    next: Cell<u64>,
    /// How many windows the last verdict made us wait.
    wait: Cell<u64>,
    /// The slice being measured, plus one; 0 when none is.
    slice: Cell<u64>,
    /// When the slice was entered, and the work count and CPU time then.
    since: Cell<(u64, u64, u64)>,
    /// The current round: tasks per ns, for each way to poll that was
    /// measured.
    round: Cell<[Option<f64>; 3]>,
    /// Sum and sum of squares of the relative gains in each round, for each
    /// of the `MATCHES`, and the number of rounds.
    gains: Cell<([(f64, f64); 3], u32)>,
    /// CPU time and length of all slices so far, for each way to poll.
    cpu: Cell<[(u64, u64); 3]>,
}

/// By how much `a` is more than `b`, as a share of their mean.
fn more(a: f64, b: f64) -> f64 {
    if a + b > 0.0 {
        2.0 * (a - b) / (a + b)
    } else {
        0.0
    }
}

impl Trial {
    /// Whether a window is being measured; [`poll`](Self::poll) must then
    /// decide every time.
    pub(crate) fn running(&self) -> bool {
        self.slice.get() != 0
    }

    /// How long to poll now. `now` is the time on the process-wide clock,
    /// `work` the number of tasks this core has run so far, and `cpu` tells
    /// how much CPU time its thread has used. `untried` is the answer before
    /// the first trial.
    pub(crate) fn poll(
        &self,
        now: u64,
        work: u64,
        untried: Polling,
        cpu: impl Fn() -> u64,
    ) -> Polling {
        let slice = now / SLICE;
        let (window, i) = (slice / SLICES, slice % SLICES);
        let current = self.slice.get();
        if current == 0 {
            // Join only at the start of a window.
            if i != 0 || window < self.next.get() {
                return self.verdict.get().unwrap_or(untried);
            }
            // A trial that is not complete goes on, unless that is long ago.
            let new = self.cpu.get() == [(0, 0); 3];
            if new || window > self.next.get() + MAX_WAIT {
                self.next.set(window);
                self.round.take();
                self.gains.take();
                self.cpu.take();
            }
        } else if current == slice + 1 {
            return self.turn(i);
        } else {
            // A core that slept or was busy through a whole slice cannot
            // tell how much of its work belongs to the one before.
            if slice == current {
                self.end_slice(current - 1, now, work, cpu());
            }
            if window != (current - 1) / SLICES {
                self.slice.set(0);
                self.decide(window, untried);
                return self.verdict.get().unwrap_or(untried);
            }
        }
        self.slice.set(slice + 1);
        self.since.set((now, work, cpu()));
        self.turn(i)
    }

    /// How to poll in slice `i` of a window. Polling for long costs the most,
    /// so a core tries it only once a short time has proved to be worth it.
    fn turn(&self, i: u64) -> Polling {
        match TURNS[(i % 6) as usize] {
            Long if !self.wins() => No,
            way => way,
        }
    }

    fn end_slice(&self, slice: u64, now: u64, work: u64, cpu: u64) {
        let (t, w, c) = self.since.get();
        let time = now.saturating_sub(t).max(1);
        let way = TURNS[(slice % SLICES % 6) as usize] as usize;
        let mut all = self.cpu.get();
        all[way].0 += cpu.saturating_sub(c);
        all[way].1 += time;
        self.cpu.set(all);
        let mut round = self.round.get();
        round[way] = Some(work.wrapping_sub(w) as f64 / time as f64);
        self.round.set(round);
        // A long task can take a slice, so a round can need more than three.
        let [Some(no), Some(short), Some(long)] = round else {
            return;
        };
        self.round.take();
        let rates = [no, short, long];
        if rates != [0.0; 3] {
            let (mut gains, n) = self.gains.get();
            for ((sum, squares), (a, b)) in gains.iter_mut().zip(MATCHES) {
                let gain = more(rates[a as usize], rates[b as usize]);
                *sum += gain;
                *squares += gain * gain;
            }
            self.gains.set((gains, n + 1));
        }
    }

    /// Judge the trial that ended just before `window`, or in it, if enough
    /// rounds are complete. Otherwise it goes on in the next window.
    fn decide(&self, window: u64, untried: Polling) {
        let (gains, n) = self.gains.get();
        let n = f64::from(n);
        if n < ROUNDS {
            return;
        }
        self.gains.take();
        let cpu = self.cpu.take().map(|(c, t)| c as f64 / t.max(1) as f64);
        let before = self.verdict.get().unwrap_or(untried);
        let mut unsure = false;
        // Whether the first of a match is worth it, compared with the second.
        let mut wins = |i: usize| {
            let (a, b) = MATCHES[i];
            let (sum, squares) = gains[i];
            let mean = sum / n;
            let error = ((squares / n - mean * mean).max(0.0) / (n - 1.0)).sqrt();
            let cost = more(cpu[a as usize], cpu[b as usize]);
            let worth = mean - PRICE * cost;
            // To poll for longer takes a clear gain. To stop has to save CPU
            // time or get more done: otherwise a core that is busy anyway goes
            // on, and then need not find out first when the load changes to one
            // that waits for its replies. A core can also take the time to poll
            // from the thread it waits for, and then it costs work, but no CPU
            // time.
            if before > b {
                return worth > 0.0 || (cost < 0.1 && mean > -2.5 * error.max(0.01));
            }
            // A gain may be chance: then ask again soon.
            let clear = mean.max(worth) >= 2.5 * error;
            unsure |= worth > 0.03 && !clear;
            worth > 0.03 && clear
        };
        let verdict = if self.wins() && wins(0) && wins(1) {
            Long
        } else if wins(2) {
            Short
        } else {
            No
        };
        self.verdict.set(Some(verdict));
        if verdict != before {
            self.wait.set(0);
        }
        if unsure {
            self.next.set(window + 1);
        } else {
            self.try_again(window);
        }
    }

    /// Set the next trial, after one that ended just before `window`.
    fn try_again(&self, window: u64) {
        // Each trial spends a third or two of a window in worse ways, so try
        // less often while the verdict stays the same.
        let max = if self.wins() { MAX_WAIT } else { MAX_ASLEEP };
        let wait = (self.wait.get() * 2).clamp(MIN_WAIT, max);
        self.wait.set(wait);
        // At a multiple, so that cores with different waits meet: they gain
        // from each other's polling if they share clients, and each sees all
        // of that only if they try it together.
        self.next.set((window / wait + 1) * wait);
    }

    /// Whether the last verdict was that polling is worth it.
    pub(crate) fn wins(&self) -> bool {
        self.verdict.get().is_some_and(|v| v != Polling::No)
    }

    /// Settle the verdict for good.
    #[cfg(test)]
    pub(crate) fn settle(&self, verdict: Polling) {
        self.verdict.set(Some(verdict));
        self.next.set(u64::MAX);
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
        untried: Polling,
    }

    impl Core {
        fn new(short: bool) -> Self {
            Core {
                trial: Trial::default(),
                clock: 0,
                work: 0,
                cpu: Cell::new(0),
                untried: if short { Short } else { No },
            }
        }

        /// Run for `ms`. `work` gives the tasks run in one spell and `cpu`
        /// the share of the time that takes, when polling and when not.
        /// Returns how many of the spells were polled.
        fn run(&mut self, ms: u64, work: impl Fn(bool, u64) -> u64, cpu: [f64; 2]) -> f64 {
            let [on, off] = cpu;
            let work = |p, i| work(p != No, i);
            1.0 - self.run_all(ms, work, [off, on, on])[0]
        }

        /// The same with all three ways to poll, in the order of `Polling`.
        fn run_all(
            &mut self,
            ms: u64,
            work: impl Fn(Polling, u64) -> u64,
            cpu: [f64; 3],
        ) -> [f64; 3] {
            let mut taken = [0.0; 3];
            let n = ms * 1_000_000 / SPELL;
            for i in 0..n {
                let on = self.way();
                taken[on as usize] += 1.0 / n as f64;
                self.spend(work(on, i), cpu[on as usize]);
            }
            taken
        }

        fn way(&self) -> Polling {
            let cpu = || self.cpu.get();
            self.trial.poll(self.clock, self.work, self.untried, cpu)
        }

        /// One spell, with the core busy for a share of it.
        fn spend(&mut self, work: u64, busy: f64) {
            self.work += work;
            self.cpu.set(self.cpu.get() + (busy * SPELL as f64) as u64);
            self.clock += SPELL;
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
            c.run(16_000, |on, _| if on { 12 } else { 10 }, FAIR);
            assert!(c.trial.wins());
            let share = c.run(5_000, |on, _| if on { 12 } else { 10 }, FAIR);
            assert!(share > 0.9, "polled {share}");
            // And back.
            c.run(5_000, |_, _| 10, DEAR);
            assert!(!c.trial.wins());
        }
    }

    /// The polling in a trial costs a core with little to do far more than its
    /// work does.
    #[cfg_attr(miri, ignore = "slow, and nothing in it is unsafe")]
    #[test]
    fn trials_become_rare_where_polling_is_in_vain() {
        let mut c = Core::new(true);
        c.run(30_000, |_, _| 10, DEAR);
        let [_, short, long] = c.run_all(60_000, |_, _| 10, STEPS);
        assert!(short < 0.003 && long == 0.0, "polled {short}, {long}");
        // Where it is worth it, the core soon notices when that changes.
        c.run(60_000, |on, _| if on { 12 } else { 10 }, FAIR);
        assert!(c.trial.wins());
        c.run(5_000, |_, _| 10, DEAR);
        assert!(!c.trial.wins());
    }

    #[test]
    fn short_gaps_are_polled_until_a_trial() {
        for short in [false, true] {
            let mut c = Core::new(short);
            // In the middle of a window, which is too late to join it.
            c.clock = SLICE * 3;
            let share = c.run(40, |_, _| 10, DEAR);
            assert_eq!(share.round(), f64::from(u8::from(short)));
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

    /// Long tasks can leave no time in which a core polls in all three ways.
    #[cfg_attr(miri, ignore = "slow, and nothing in it is unsafe")]
    #[test]
    fn long_tasks_do_not_keep_trials_from_their_end() {
        for before in [None, Some(No), Some(Short), Some(Long)] {
            let mut c = Core::new(true);
            c.trial.verdict.set(before);
            for clients_wait in [false, true, false] {
                let work = |on, _| if on && clients_wait { 13 } else { 10 };
                for _ in 0..2_000 {
                    c.run(8, work, FAIR);
                    c.cpu.set(c.cpu.get() + 9_000_000);
                    c.clock += 9_000_000;
                }
                assert_eq!(c.trial.wins(), clients_wait);
            }
        }
    }

    /// A long task now and then can cut every trial short.
    #[cfg_attr(miri, ignore = "slow, and nothing in it is unsafe")]
    #[test]
    fn trials_that_are_cut_short_add_up() {
        for before in [None, Some(No), Some(Short), Some(Long)] {
            let mut c = Core::new(true);
            c.trial.verdict.set(before);
            let mut share = 0.0;
            for _ in 0..200 {
                share += c.run(50, |_, _| 10, DEAR) / 200.0;
                c.clock += 2 * SLICE;
            }
            assert_eq!(c.trial.verdict.get(), Some(No));
            assert!(share < 0.05, "polled {share}");
        }
    }

    #[test]
    fn a_trial_forgets_what_it_saw_long_ago() {
        let mut c = Core::new(false);
        // Cut short after six rounds in which polling got more done.
        c.run(75, |on, _| if on { 12 } else { 10 }, FAIR);
        c.clock = SLICE * SLICES * (MAX_WAIT + 10);
        // Now it gets nothing more done, and two rounds cannot tell.
        c.run(25, |_, _| 10, DEAR);
        c.clock += SLICES * SLICE;
        c.run(1, |_, _| 10, DEAR);
        assert!(!c.trial.running());
        assert_eq!(c.trial.verdict.get(), None);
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
        let windows = |verdict, changes: &[u64]| {
            let c = Core::new(true);
            c.trial.verdict.set(Some(verdict));
            let mut tries = vec![5];
            while tries[tries.len() - 1] < 500 {
                let window = tries[tries.len() - 1];
                if changes.contains(&window) {
                    c.trial.wait.set(0);
                }
                c.trial.try_again(window + 1);
                tries.push(c.trial.next.get());
            }
            tries
        };
        let steady = windows(Short, &[]);
        let asleep = windows(No, &[]);
        let changing = windows(Long, &[5, 20, 40, 120, 125]);
        assert_eq!(steady[steady.len() - 5..], [360, 400, 440, 480, 520]);
        assert_eq!(asleep, [5, 10, 20, 40, 80, 160, 320, 480, 640]);
        assert_eq!(changing[..8], [5, 10, 20, 25, 30, 40, 45, 50]);
        for (some, others) in [(&steady, &changing), (&asleep, &steady)] {
            let late: Vec<_> = some.iter().filter(|w| (41..500).contains(*w)).collect();
            assert!(late.iter().all(|w| others.contains(w)), "{others:?}");
        }
    }

    /// Shares of the time that a core is busy: polling not at all, for a
    /// short time, and for a long one.
    const STEPS: [f64; 3] = [0.3, 0.6, 0.9];

    #[cfg_attr(miri, ignore = "slow, and nothing in it is unsafe")]
    #[test]
    fn polls_for_longer_only_where_that_is_worth_it_too() {
        for short in [false, true] {
            // Polling for a short time gets most of what there is to get.
            let mut c = Core::new(short);
            c.run_all(1_000, |p, _| [100, 120, 122][p as usize], STEPS);
            let [no, _, long] = c.run_all(60_000, |p, _| [100, 120, 122][p as usize], STEPS);
            assert!(no < 0.03 && long < 0.1, "{no} not at all, {long} for long");
            // Now it is the longer one that does.
            c.run_all(12_000, |p, _| [100, 120, 150][p as usize], STEPS);
            let [.., long] = c.run_all(10_000, |p, _| [100, 120, 150][p as usize], STEPS);
            assert!(long > 0.9, "{long} for long");
            // And now neither.
            c.run_all(6_000, |_, _| 100, STEPS);
            let [no, ..] = c.run_all(10_000, |_, _| 100, STEPS);
            assert!(no > 0.97, "{no} not at all");
        }
    }

    /// Cores that share clients lose little if only one of them stops polling,
    /// but much if all do. So they have to compare the same ways at the same
    /// time, even if their verdicts differ.
    #[cfg_attr(miri, ignore = "slow, and nothing in it is unsafe")]
    #[test]
    fn cores_that_share_clients_try_the_same() {
        // One of them has little to do, and polling for long is not worth it.
        let busy = [STEPS, [0.6, 0.95, 1.0], [0.6, 0.95, 1.0]];
        let mut cores = [(); 3].map(|_| Core::new(false));
        for i in 0..10_000 * 1_000_000 / SPELL {
            let ways = cores.each_ref().map(|c| c.way());
            let polls: usize = ways.iter().map(|w| [0, 2, 3][*w as usize]).sum();
            let work = [100, 120, 150, 165, 175, 180, 185, 190, 195, 200][polls];
            for ((c, way), busy) in cores.iter_mut().zip(ways).zip(busy) {
                c.spend(work + i % 7, busy[way as usize]);
            }
        }
        let verdicts = cores.map(|c| c.trial.verdict.get().unwrap());
        assert_eq!(verdicts, [Short, Long, Long]);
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
        assert_eq!(c.trial.poll(0, 0, No, cpu), Short);
        assert!(c.trial.running());
        let after = c.trial.poll(SLICE * (SLICES + 5), 100, No, cpu);
        assert_eq!(after, No);
        assert!(!c.trial.running() && !c.trial.wins());
        // Nothing ran at all: no verdict, and no division by zero.
        c.clock = SLICE * SLICES * 2;
        c.run(100, |_, _| 0, [0.0, 0.0]);
        assert!(!c.trial.wins());
    }
}
