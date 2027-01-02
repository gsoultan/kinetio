//! Finds out whether polling before sleep is worth it for an idle core, and
//! for how long.
//!
//! Polling answers sooner, and what that is worth depends on the other side.
//! A client that waits for each reply sends its next request sooner, so more
//! work gets done; requests that arrive at their own pace arrive no faster,
//! and the polling is wasted CPU. The length of the idle gaps does not tell
//! the two apart, so the core tries it out: for a short window now and then it
//! takes turns between not polling, polling for a short time and for a long
//! one, compares how much came and how much CPU time it took each way, and then
//! polls only for as long as brings enough more for that.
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
/// The orders in which a round can take its turns.
const ORDERS: [[Polling; 3]; 6] = [
    [Short, Long, No],
    [No, Short, Long],
    [Long, No, Short],
    [Long, Short, No],
    [No, Long, Short],
    [Short, No, Long],
];
/// Slices in a window: eight rounds of one of each.
const SLICES: u64 = 24;
const ROUNDS: u32 = (SLICES / 3) as u32;
/// A trial that leaves a doubt goes on, up to this many rounds.
const MAX_ROUNDS: u32 = 4 * ROUNDS;
/// One that does not get enough rounds together pauses after this many windows
/// (2 s), for as long as after a verdict.
const MAX_WINDOWS: u32 = 20;
/// A slice that the core left early, to sleep or for a long task, counts only
/// if it had been at it for this long.
const MIN_SLICE: u64 = SLICE / 4;
/// How often to note where a core is in a slice, at most. That asks the kernel
/// for the CPU time, which for a core that goes idle every 2 µs would otherwise
/// take a tenth of a trial.
const MARK_EVERY: u64 = 50_000;
/// What a trial compares.
const MATCHES: [(Polling, Polling); 3] = [(Long, Short), (Long, No), (Short, No)];
/// After a verdict, how many windows to wait at most before the next trial:
/// this many after a new verdict, twice as many each time it stays the same,
/// up to `MAX_WAIT` (4 s), or `MAX_ASLEEP` (15 s) if polling is not worth it.
/// With little to do, a trial takes more CPU time than the work. The price is
/// that a core which has slept for long can take that long to notice that it
/// would now get more done by polling.
const MIN_WAIT: u64 = 5;
const MAX_WAIT: u64 = 40;
const MAX_ASLEEP: u64 = 160;
/// The price of CPU time: polling that takes 50% more of it has to get 10%
/// more done. Measured, polling takes 60 to 100% more and gets 20 to 40% more
/// done with HTTP clients that wait for each reply, 30% and 5% with gRPC,
/// and up to 100% and nothing with requests that arrive at their own pace.
const PRICE: f64 = 0.2;

/// What came to a core from outside so far.
///
/// That is what polling can bring more of. All of it makes tasks run, but the
/// runs alone do not tell: with polling a task may find one message each time,
/// without it several at once. So a run in which a task moved something that is
/// counted stands for that, and not for itself.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Work {
    /// How often I/O, a timer or another thread made a task run.
    pub(crate) wakes: u64,
    /// Messages that tasks took from other threads or sent to them, datagrams
    /// included, and bytes that they read from streams or wrote.
    pub(crate) moved: [Moved; 2],
}

/// How much of a kind was moved, and in how many runs of a task.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Moved {
    pub(crate) amount: u64,
    pub(crate) runs: u64,
}

impl Work {
    pub(crate) fn since(self, before: Work) -> Work {
        let mut done = self;
        done.wakes = self.wakes.wrapping_sub(before.wakes);
        for (now, then) in done.moved.iter_mut().zip(before.moved) {
            now.amount = now.amount.wrapping_sub(then.amount);
            now.runs = now.runs.wrapping_sub(then.runs);
        }
        done
    }

    /// The same in one number: as many as there were runs that moved nothing,
    /// plus one for each time the amount that a run in `all` moved on average.
    fn units(self, all: Work) -> f64 {
        let moving: u64 = self.moved.iter().map(|m| m.runs).sum();
        let mut units = self.wakes.saturating_sub(moving) as f64;
        for (moved, all) in self.moved.iter().zip(all.moved) {
            units += moved.amount as f64 * all.runs as f64 / all.amount.max(1) as f64;
        }
        units
    }

    fn add(&mut self, more: Work) {
        self.wakes += more.wakes;
        for (all, more) in self.moved.iter_mut().zip(more.moved) {
            all.amount += more.amount;
            all.runs += more.runs;
        }
    }
}

/// What was measured so far in a trial.
#[derive(Clone, Copy, Default)]
struct Tally {
    /// Windows that it took part in since the last pause.
    windows: u32,
    /// The current round: what came, and in which time, for each way to poll
    /// that was measured.
    round: [Option<(Work, u64)>; 3],
    /// Complete rounds.
    rounds: u32,
    /// By how much more came, for each of the `MATCHES`: the sum and the sum
    /// of squares of the relative gains in all rounds.
    gains: [(f64, f64); 3],
    /// All that came.
    all: Work,
    /// CPU time and length of all slices, for each way to poll.
    cpu: [(u64, u64); 3],
}

/// Where a core was when it ran out of work.
#[derive(Clone, Copy, Default)]
struct Mark {
    now: u64,
    work: Work,
    cpu: u64,
}

/// The state of one core's trials.
#[derive(Default)]
pub(crate) struct Trial {
    /// The verdict: this is worth it. None before the first trial.
    verdict: Cell<Option<Polling>>,
    /// The first window to take part in again, or the last one so far of the
    /// trial that is not complete yet.
    next: Cell<u64>,
    /// How many windows the last verdict made us wait.
    wait: Cell<u64>,
    /// The slice being measured, plus one; 0 when none is.
    slice: Cell<u64>,
    /// When the slice was entered, and when the core last ran out of work in
    /// it, but for the last `MARK_EVERY`.
    since: Cell<Mark>,
    seen: Cell<Mark>,
    /// The trial so far.
    tally: Cell<Tally>,
}

/// By how much `a` is more than `b`, as a share of their mean.
fn more(a: f64, b: f64) -> f64 {
    if a + b > 0.0 {
        2.0 * (a - b) / (a + b)
    } else {
        0.0
    }
}

/// Whose turn slice number `slice` is, on every core. Every other round goes
/// back in the order of the one before, which cancels a steady drift in load.
/// The order changes from pair to pair as if by chance, so that work that comes
/// at regular intervals does not fall into the turns of the same way every time.
fn turn(slice: u64) -> Polling {
    let (pair, i) = (slice / 6, (slice % 6) as usize);
    let mut x = pair.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    let order = (x >> 32) % 6;
    ORDERS[order as usize][if i < 3 { i } else { 5 - i }]
}

impl Trial {
    /// Whether a window is being measured; [`poll`](Self::poll) must then
    /// decide every time.
    pub(crate) fn running(&self) -> bool {
        self.slice.get() != 0
    }

    /// How long to poll now. `now` is the time on the process-wide clock,
    /// `work` what came to this core so far, and `cpu` tells how much CPU time
    /// its thread has used. `untried` is the answer before the first
    /// trial.
    pub(crate) fn poll(
        &self,
        now: u64,
        work: Work,
        untried: Polling,
        cpu: impl Fn() -> u64,
    ) -> Polling {
        let slice = now / SLICE;
        let (window, i) = (slice / SLICES, slice % SLICES);
        let current = self.slice.get();
        if current == 0 {
            // Join at the start of a window. Only a core that had nothing to do
            // then, which can be so every time, joins later.
            let next = self.next.get();
            if window < next || (window == next && i != 0) {
                return self.verdict.get().unwrap_or(untried);
            }
            // A trial that is not complete goes on, unless that is long ago.
            if window > next + MAX_WAIT {
                self.tally.take();
            }
            self.next.set(window);
        }
        if current == slice + 1 && now.saturating_sub(self.seen.get().now) < MARK_EVERY {
            return self.turn(slice);
        }
        let mark = Mark {
            now,
            work,
            cpu: cpu(),
        };
        match current {
            0 => {}
            _ if current == slice + 1 => {
                self.seen.set(mark);
                return self.turn(slice);
            }
            _ if current == slice => self.end_slice(mark),
            _ => {
                // The core slept or was busy through a whole slice. Neither
                // that nor what it did after belongs to the one before.
                let seen = self.seen.get();
                if seen.now.saturating_sub(self.since.get().now) >= MIN_SLICE {
                    self.end_slice(seen);
                }
            }
        }
        if current != 0 && window != (current - 1) / SLICES {
            self.slice.set(0);
            self.decide(window, untried);
            return self.verdict.get().unwrap_or(untried);
        }
        self.slice.set(slice + 1);
        self.since.set(mark);
        self.seen.set(mark);
        self.turn(slice)
    }

    /// How to poll in a slice. Polling for long costs the most, so a core
    /// tries it only once a short time has proved to be worth it.
    fn turn(&self, slice: u64) -> Polling {
        match turn(slice) {
            Long if !self.wins() => No,
            way => way,
        }
    }

    /// The slice being measured ended at `end`.
    fn end_slice(&self, end: Mark) {
        let since = self.since.get();
        let time = end.now.saturating_sub(since.now).max(1);
        let work = end.work.since(since.work);
        let way = turn(self.slice.get() - 1) as usize;
        let mut tally = self.tally.get();
        tally.cpu[way].0 += end.cpu.saturating_sub(since.cpu);
        tally.cpu[way].1 += time;
        tally.all.add(work);
        tally.round[way] = Some((work, time));
        // A core can miss a slice, so a round can need more than three.
        if let [Some(no), Some(short), Some(long)] = tally.round {
            tally.round = [None; 3];
            let rates = [no, short, long].map(|(w, t)| w.units(tally.all) / t as f64);
            if rates != [0.0; 3] {
                for ((sum, squares), (a, b)) in tally.gains.iter_mut().zip(MATCHES) {
                    let gain = more(rates[a as usize], rates[b as usize]);
                    *sum += gain;
                    *squares += gain * gain;
                }
                tally.rounds += 1;
            }
        }
        self.tally.set(tally);
    }

    /// Judge the trial that ended just before `window`, or in it, if enough
    /// rounds are complete. Otherwise it goes on in the next window.
    fn decide(&self, window: u64, untried: Polling) {
        let mut tally = self.tally.get();
        tally.windows += 1;
        let last = tally.windows >= MAX_WINDOWS;
        if tally.rounds < ROUNDS {
            if last {
                // Too little to do to tell yet, or to matter much.
                tally.windows = 0;
                tally.round = [None; 3];
                self.try_again(window);
            }
            self.tally.set(tally);
            return;
        }
        let cpu = tally.cpu.map(|(c, t)| c as f64 / t.max(1) as f64);
        let won = self.wins();
        let before = self.verdict.get().unwrap_or(untried);
        let mut unsure = false;
        // Whether the first of a match is worth it, compared with the second.
        let mut wins = |i: usize| {
            let (a, b) = MATCHES[i];
            let (sum, squares) = tally.gains[i];
            let n = f64::from(tally.rounds);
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
            let clear = mean.max(worth) >= 2.5 * error;
            // Otherwise it may be chance.
            unsure |= worth > 0.03 && !clear;
            worth > 0.03 && clear
        };
        let verdict = if won && wins(0) && wins(1) {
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
        if unsure && tally.rounds < MAX_ROUNDS && !last {
            // Then more rounds tell, except that those before polling first won
            // did not try it for long.
            if won != self.wins() {
                tally = Tally::default();
            }
            self.tally.set(tally);
            self.next.set(window + 1);
        } else {
            self.tally.take();
            self.try_again(window);
        }
    }

    /// Set the next trial, or when to go on with one, after `window`.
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
    const MS: u64 = 1_000_000;

    /// Tasks run, and nothing counted that they received or sent.
    impl From<u64> for Work {
        fn from(wakes: u64) -> Work {
            Work {
                wakes,
                ..Work::default()
            }
        }
    }

    /// Tasks run, and the messages and bytes that some of them moved, each in
    /// so many runs.
    fn moving(wakes: u64, messages: [u64; 2], bytes: [u64; 2]) -> Work {
        let moved = [messages, bytes].map(|[amount, runs]| Moved {
            amount,
            runs: if amount > 0 { runs } else { 0 },
        });
        Work { wakes, moved }
    }

    /// A core that goes idle once in every 20 µs, for long gaps or short.
    struct Core {
        trial: Trial,
        clock: u64,
        work: Work,
        cpu: Cell<u64>,
        untried: Polling,
    }

    impl Core {
        fn new(short: bool) -> Self {
            Core {
                trial: Trial::default(),
                clock: 0,
                work: Work::default(),
                cpu: Cell::new(0),
                untried: if short { Short } else { No },
            }
        }

        /// Run for `ms`. `work` gives the tasks run in one spell and `cpu`
        /// the share of the time that takes, when polling and when not.
        /// Returns how many of the spells were polled.
        fn run<W: Into<Work>>(
            &mut self,
            ms: u64,
            work: impl Fn(bool, u64) -> W,
            cpu: [f64; 2],
        ) -> f64 {
            let [on, off] = cpu;
            let work = |p, i| work(p != No, i);
            1.0 - self.run_all(ms, work, [off, on, on])[0]
        }

        /// The same with all three ways to poll, in the order of `Polling`.
        fn run_all<W: Into<Work>>(
            &mut self,
            ms: u64,
            work: impl Fn(Polling, u64) -> W,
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

        /// Run until `until`, with work only during the first `on` of every
        /// `period`, `phase` later. Returns how many of the spells were
        /// polled.
        fn bursts(
            &mut self,
            until: u64,
            [on, period, phase]: [u64; 3],
            work: impl Fn(bool) -> u64,
            cpu: [f64; 2],
        ) -> f64 {
            let (mut polled, mut all) = (0.0, 0.0);
            while self.clock < until {
                if (self.clock + period - phase) % period < on {
                    let polls = self.way() != No;
                    polled += f64::from(u8::from(polls));
                    all += 1.0;
                    self.spend(work(polls), cpu[usize::from(!polls)]);
                } else {
                    self.clock += SPELL;
                }
            }
            polled / all
        }

        fn way(&self) -> Polling {
            let cpu = || self.cpu.get();
            self.trial.poll(self.clock, self.work, self.untried, cpu)
        }

        /// One spell, with the core busy for a share of it.
        fn spend(&mut self, work: impl Into<Work>, busy: f64) {
            self.work.add(work.into());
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
        c.way();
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

    /// A task that takes all there is at once runs more often if the core
    /// polls, with less to do each time. That is not more work done.
    #[cfg_attr(miri, ignore = "slow, and nothing in it is unsafe")]
    #[test]
    fn the_same_work_in_smaller_pieces_is_not_a_gain() {
        let pieces = |on, messages, bytes| {
            let runs = if on { 3 } else { 1 };
            let tasks = u64::from(messages > 0) + u64::from(bytes > 0);
            moving(runs * tasks, [messages, runs], [bytes, runs])
        };
        for (messages, bytes) in [(3, 0), (0, 300), (3, 300)] {
            for won in [false, true] {
                let mut c = Core::new(true);
                if won {
                    c.run(5_000, |on, _| if on { 12 } else { 10 }, FAIR);
                    assert!(c.trial.wins());
                }
                c.run(5_000, |on, _| pieces(on, messages, bytes), DEAR);
                let share = c.run(10_000, |on, _| pieces(on, messages, bytes), DEAR);
                assert!(share < 0.03, "polled {share}");
                // It is one if more of them arrive, and the other kind of
                // work that the core has does not hide that.
                let more = |on| if on { 1 } else { 0 };
                c.run(16_000, |on, _| pieces(on, 3 + more(on), bytes), FAIR);
                assert!(c.trial.wins());
                c.run(5_000, |on, _| pieces(on, messages, bytes), DEAR);
                c.run(
                    16_000,
                    |on, _| pieces(on, messages, 300 + 100 * more(on)),
                    FAIR,
                );
                assert!(c.trial.wins());
            }
        }
    }

    /// Work that comes in step with the turns of a trial must not make the
    /// same way look good every time.
    #[cfg_attr(miri, ignore = "slow, and nothing in it is unsafe")]
    #[test]
    fn a_rhythm_in_the_load_is_not_a_gain() {
        for (on, period) in [
            (8, 24),
            (12, 24),
            (4, 12),
            (4, 8),
            (16, 48),
            (24, 96),
            // These do not fill their last slice.
            (5, 60),
            (8, 60),
            (10, 60),
            (10, 100),
        ] {
            let phases = (0..period).step_by(4).map(|phase| {
                let mut c = Core::new(true);
                let times = [on, period, phase].map(|ms| ms * MS);
                c.bursts(60_000 * MS, times, |_| 10, DEAR)
            });
            let shares: Vec<_> = phases.collect();
            let mean = shares.iter().sum::<f64>() / shares.len() as f64;
            assert!(mean < 0.1, "{on} of {period} ms: polled {shares:.2?}");
        }
    }

    /// A burst ends in the middle of a slice. The time after it says nothing
    /// about the way to poll that had its turn.
    #[cfg_attr(miri, ignore = "slow, and nothing in it is unsafe")]
    #[test]
    fn a_gain_shows_in_bursts() {
        for (on, period) in [(3, 13), (3, 20), (10, 20), (10, 40), (10, 60), (18, 36)] {
            let phases = (0..period).step_by(2).map(|phase| {
                let mut c = Core::new(true);
                let times = [on, period, phase].map(|ms| ms * MS);
                let work = |polls| if polls { 13 } else { 10 };
                c.bursts(20_000 * MS, times, work, FAIR);
                c.bursts(60_000 * MS, times, work, FAIR)
            });
            let shares: Vec<_> = phases.collect();
            let least = shares.iter().copied().fold(1.0, f64::min);
            assert!(least > 0.7, "{on} of {period} ms: polled {shares:.2?}");
        }
    }

    /// A long task that begins after the work in a slice is over would hide
    /// what polling costs.
    #[cfg_attr(miri, ignore = "slow, and nothing in it is unsafe")]
    #[test]
    fn a_later_task_does_not_hide_the_cost() {
        for phase in 0..16 {
            let mut c = Core::new(true);
            c.run(5_000, |on, _| if on { 13 } else { 10 }, FAIR);
            assert!(c.trial.wins());
            let mut polled = 0.0;
            for i in 0..4_000 {
                let start = (5_100 + 16 * i + phase) * MS;
                c.clock = start;
                let share = c.run(3, |_, _| 10, DEAR);
                polled += if i < 2_000 { 0.0 } else { share / 2_000.0 };
                // It starts later, and takes 5 ms.
                c.clock = start + 13 * MS;
                c.cpu.set(c.cpu.get() + 5 * MS);
                c.work.wakes += 1;
            }
            assert!(polled < 0.1, "polled {polled} at {phase} ms");
        }
    }

    /// Most of what a core does may be something that nobody counts.
    #[cfg_attr(miri, ignore = "slow, and nothing in it is unsafe")]
    #[test]
    fn a_little_else_does_not_hide_a_gain() {
        for other in [(1, 0), (0, 100), (1, 65_536)] {
            for every in [5, 50, 250] {
                let mut c = Core::new(false);
                let work = |on, i| {
                    let (messages, bytes) = if i % every == 0 { other } else { (0, 0) };
                    let waits = if on { 13 } else { 10 };
                    let others = u64::from(messages > 0) + u64::from(bytes > 0);
                    moving(waits + others, [messages, 1], [bytes, 1])
                };
                c.run(20_000, work, FAIR);
                let share = c.run(10_000, work, FAIR);
                assert!(share > 0.9, "{other:?} every {every}: polled {share}");
            }
        }
    }

    /// A core that runs a task now and then has too little to do for a verdict,
    /// and must not try for ever.
    #[cfg_attr(miri, ignore = "slow, and nothing in it is unsafe")]
    #[test]
    fn a_core_with_too_little_to_do_gives_up() {
        for gap in [3_000_000, 10_000_000, 30_000_000] {
            let mut c = Core::new(false);
            let (mut polls, mut of) = (0.0, 0.0);
            while c.clock < 100_000_000_000 {
                of += 1.0;
                polls += f64::from(u8::from(c.way() != No));
                c.spend(1, 0.3);
                c.clock += gap;
            }
            assert!(polls / of < 0.1, "polled {} at {gap}", polls / of);
        }
    }

    /// Eight rounds can leave a doubt. More of them settle it, but if they do
    /// not the core must not try for ever.
    #[cfg_attr(miri, ignore = "slow, and nothing in it is unsafe")]
    #[test]
    fn doubts_are_settled() {
        // The load changes at random from slice to slice.
        let load = |seed: u64, clock: u64| {
            let x = (clock / SLICE + seed * 1_000_003).wrapping_mul(0x9E37_79B9_7F4A_7C15);
            4 + ((x ^ x >> 29).wrapping_mul(0xBF58_476D_1CE4_E5B9) >> 60)
        };
        let (mut won, mut polled) = (0, 0.0);
        for seed in 0..40 {
            for gain in [3, 0] {
                let mut c = Core::new(false);
                let mut polls = 0.0;
                while c.clock < 20_000_000_000 {
                    let way = c.way();
                    polls += f64::from(u8::from(way != No));
                    let more = if way == No { 0 } else { gain };
                    let work = load(seed, c.clock) * (10 + more);
                    c.spend(work, if way == No { 0.7 } else { 0.9 });
                    if gain > 0 && c.clock > 2_000_000_000 {
                        break;
                    }
                }
                if gain > 0 {
                    won += u32::from(c.trial.wins());
                } else {
                    polled += polls * SPELL as f64 / c.clock as f64 / 40.0;
                }
            }
        }
        assert!(won > 20 && polled < 0.1, "won {won} of 40, polled {polled}");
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

    /// The kernel has to be asked for the CPU time, and with little work in
    /// between that would take a good part of a trial.
    #[test]
    fn a_busy_core_seldom_asks_for_the_cpu_time() {
        let c = Core::new(false);
        let asked = Cell::new(0);
        let cpu = || {
            asked.set(asked.get() + 1);
            0
        };
        // A tenth of a window, idle for a moment every 2 µs.
        let polls = SLICES * SLICE / 10 / 2_000;
        for i in 0..polls {
            c.trial.poll(i * 2_000, i.into(), No, cpu);
            assert!(c.trial.running());
        }
        let asked = asked.get();
        assert!(asked <= polls / 20, "{asked} times in {polls}");
    }

    #[test]
    fn a_core_that_sleeps_through_a_window_drops_it() {
        let mut c = Core::new(false);
        let cpu = || 0;
        c.trial.poll(0, 0.into(), No, cpu);
        assert!(c.trial.running());
        let after = c.trial.poll(SLICE * (SLICES + 5), 100.into(), No, cpu);
        assert_eq!(after, No);
        assert!(!c.trial.running() && !c.trial.wins());
        // Nothing ran at all: no verdict, and no division by zero.
        c.clock = SLICE * SLICES * 2;
        c.run(100, |_, _| 0, [0.0, 0.0]);
        assert!(!c.trial.wins());
    }
}
