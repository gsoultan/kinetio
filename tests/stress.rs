//! Randomised cross-thread stress tests for the task, timer and channel
//! code. Every future counts its drops, so a double free, a leak or a lost
//! wake-up shows up as a wrong count or a hang (each test has a watchdog).
//!
//! `STRESS_ROUNDS=N` makes the runs longer.

mod common;

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::*};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use common::times;
use kinetio::sync::{mpsc, oneshot};
use kinetio::Builder;

fn rounds(default: usize) -> usize {
    std::env::var("STRESS_ROUNDS")
        .ok()
        .and_then(|r| r.parse().ok())
        .unwrap_or(if cfg!(miri) { 1 } else { default })
}

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Rng {
        Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// Fails the test (by aborting the process) if it runs longer than `secs`.
fn watchdog(name: &'static str, secs: u64) -> Arc<AtomicBool> {
    let secs = if cfg!(miri) { secs * 100 } else { secs };
    let done = Arc::new(AtomicBool::new(false));
    let d = done.clone();
    std::thread::spawn(move || {
        let t = Instant::now();
        while !d.load(SeqCst) {
            if t.elapsed() > Duration::from_secs(secs) {
                eprintln!("{name}: hung for {secs} s");
                std::process::abort();
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    });
    done
}

/// Counts how many live values exist.
struct Tracked(Arc<AtomicUsize>);

impl Tracked {
    fn new(live: &Arc<AtomicUsize>) -> Tracked {
        live.fetch_add(1, SeqCst);
        Tracked(live.clone())
    }
}

impl Drop for Tracked {
    fn drop(&mut self) {
        let prev = self.0.fetch_sub(1, SeqCst);
        assert!(prev > 0, "dropped twice");
    }
}

/// Wakers left for other threads to find.
///
/// The other cores look here in a tight loop, so they only take the lock when
/// there is something to take, and the lock has a cache line to itself (which
/// also keeps it off the `Arc`'s counts). Otherwise a core that needs either
/// can starve on ARM without LSE atomics, which Rust 1.101.0 leaves off
/// (rust-lang/rust#166418).
#[derive(Default)]
struct Board {
    waiting: OwnLine<AtomicUsize>,
    wakers: OwnLine<Mutex<Vec<Waker>>>,
}

#[derive(Default)]
#[repr(align(128))]
struct OwnLine<T>(T);

impl Board {
    fn post(&self, w: Waker) {
        let mut wakers = self.wakers.0.lock().unwrap();
        wakers.push(w);
        self.waiting.0.store(wakers.len(), SeqCst);
    }

    fn take(&self) -> Vec<Waker> {
        if self.waiting.0.load(SeqCst) == 0 {
            return Vec::new();
        }
        let mut wakers = self.wakers.0.lock().unwrap();
        self.waiting.0.store(0, SeqCst);
        std::mem::take(&mut *wakers)
    }
}

/// Pending until `flag` is set; its waker is left where other threads
/// can wake it (by value, by reference, or through clones).
struct Gate {
    flag: Arc<AtomicBool>,
    board: Arc<Board>,
}

impl Future for Gate {
    type Output = ();
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.flag.load(SeqCst) {
            return Poll::Ready(());
        }
        self.board.post(cx.waker().clone());
        if self.flag.load(SeqCst) {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

/// Tasks wait on gates while other cores wake, clone and drop their wakers
/// in every possible way, and some tasks are aborted from other cores.
#[test]
fn wakes_aborts_and_joins_across_cores() {
    let dog = watchdog("wakes_aborts_and_joins_across_cores", 120);
    let live = Arc::new(AtomicUsize::new(0));
    for round in 0..rounds(20) {
        let board: Arc<Board> = Arc::default();
        let stop = Arc::new(AtomicBool::new(false));
        let (live2, board2, stop2) = (live.clone(), board.clone(), stop.clone());
        let out = Builder::new()
            .workers(4)
            .run(move |core| {
                let (live, board, stop) = (live2.clone(), board2.clone(), stop2.clone());
                async move {
                    let mut rng = Rng::new((round * 4 + core) as u64 + 1);
                    if core == 0 {
                        // Spawn tasks on the other cores and join, abort or
                        // drop their handles from here.
                        let mut joined = 0usize;
                        for _ in 0..times(2_000) {
                            let target = 1 + rng.below(3) as usize;
                            let flag = Arc::new(AtomicBool::new(false));
                            let (l, b, f) = (live.clone(), board.clone(), flag.clone());
                            let h = kinetio::spawn_on(target, move || async move {
                                let _t = Tracked::new(&l);
                                Gate { flag: f, board: b }.await;
                                kinetio::yield_now().await;
                                7u32
                            });
                            match rng.below(4) {
                                0 => {
                                    h.abort();
                                    flag.store(true, SeqCst);
                                    let _ = h.await;
                                }
                                1 => {
                                    flag.store(true, SeqCst);
                                    drop(h);
                                }
                                2 => {
                                    kinetio::yield_now().await;
                                    h.abort();
                                    drop(h);
                                    flag.store(true, SeqCst);
                                }
                                _ => {
                                    flag.store(true, SeqCst);
                                    if matches!(h.await, Ok(7)) {
                                        joined += 1;
                                    }
                                }
                            }
                        }
                        stop.store(true, SeqCst);
                        joined
                    } else {
                        // Wake whatever is on the board, in random ways.
                        while !stop.load(SeqCst) {
                            let ws = board.take();
                            for w in ws {
                                match rng.below(4) {
                                    0 => w.wake(),
                                    1 => w.wake_by_ref(),
                                    2 => {
                                        let c = w.clone();
                                        drop(w);
                                        c.wake();
                                    }
                                    _ => {
                                        let c = w.clone();
                                        c.wake_by_ref();
                                        w.wake();
                                    }
                                }
                            }
                            kinetio::yield_now().await;
                        }
                        0
                    }
                }
            })
            .unwrap();
        assert!(out[0] > 0);
        // Wakers left on the board keep their tasks' memory, not the futures.
        board.take();
        assert_eq!(live.load(SeqCst), 0, "round {round}: futures leaked");
    }
    dog.store(true, SeqCst);
}

/// Unstarted balanced tasks are adopted by any core while handles are
/// dropped, aborted or awaited.
#[test]
fn balanced_spawns_with_aborts() {
    let dog = watchdog("balanced_spawns_with_aborts", 120);
    let live = Arc::new(AtomicUsize::new(0));
    for round in 0..rounds(20) {
        let l = live.clone();
        let out = Builder::new()
            .workers(4)
            .run(move |core| {
                let live = l.clone();
                async move {
                    let mut rng = Rng::new((round * 8 + core) as u64 + 7);
                    let mut sum = 0u64;
                    for i in 0..times(1_000) as u64 {
                        let live = live.clone();
                        let spins = rng.below(3);
                        let h = kinetio::spawn_balanced(move || async move {
                            let _t = Tracked::new(&live);
                            for _ in 0..spins {
                                kinetio::yield_now().await;
                            }
                            i
                        });
                        match rng.below(3) {
                            0 => h.abort(),
                            1 => drop(h),
                            _ => sum += h.await.unwrap(),
                        }
                    }
                    sum
                }
            })
            .unwrap();
        assert_eq!(out.len(), 4);
        assert_eq!(live.load(SeqCst), 0, "round {round}: futures leaked");
    }
    dog.store(true, SeqCst);
}

/// Random sleeps and timeouts, some cancelled: none may fire early, and
/// every one must finish.
#[test]
fn timers_never_fire_early() {
    let dog = watchdog("timers_never_fire_early", 120);
    let early = Arc::new(AtomicUsize::new(0));
    let e2 = early.clone();
    Builder::new()
        .workers(2)
        .run(move |core| {
            let early = e2.clone();
            async move {
                let mut rng = Rng::new(core as u64 + 99);
                let mut hs = Vec::new();
                for _ in 0..rounds(20) * times(100) {
                    let ms = rng.below(30);
                    let cancel_after = rng.below(40);
                    let early = early.clone();
                    hs.push(kinetio::spawn(async move {
                        let d = Duration::from_millis(ms);
                        let t = Instant::now();
                        if cancel_after < 20 {
                            let r = kinetio::time::timeout(
                                d,
                                kinetio::time::sleep(Duration::from_millis(cancel_after)),
                            )
                            .await;
                            if r.is_err() && t.elapsed() < d {
                                early.fetch_add(1, SeqCst);
                            }
                        } else {
                            kinetio::time::sleep(d).await;
                            if t.elapsed() < d {
                                early.fetch_add(1, SeqCst);
                            }
                        }
                    }));
                }
                for h in hs {
                    h.await.unwrap();
                }
            }
        })
        .unwrap();
    assert_eq!(early.load(SeqCst), 0, "timers fired early");
    dog.store(true, SeqCst);
}

/// Oneshots whose halves are sent, dropped or awaited on different cores
/// in random order.
#[test]
fn oneshot_races_across_cores() {
    let dog = watchdog("oneshot_races_across_cores", 120);
    let live = Arc::new(AtomicUsize::new(0));
    for round in 0..rounds(20) {
        let l = live.clone();
        Builder::new()
            .workers(3)
            .run(move |core| {
                let live = l.clone();
                async move {
                    // The other cores finish at once but stay up, running
                    // what core 0 sends them, until core 0 finishes too.
                    if core != 0 {
                        return;
                    }
                    let mut rng = Rng::new(round as u64 + 5);
                    for _ in 0..times(2_000) {
                        let (tx, mut rx) = oneshot::channel::<Tracked>();
                        let v = Tracked::new(&live);
                        let send_how = rng.below(3);
                        let h = kinetio::spawn_on(1 + rng.below(2) as usize, move || async move {
                            match send_how {
                                0 => {
                                    let _ = tx.send(v);
                                }
                                1 => {
                                    kinetio::yield_now().await;
                                    let _ = tx.send(v);
                                }
                                _ => drop((tx, v)),
                            }
                        });
                        match rng.below(3) {
                            0 => drop(rx),
                            1 => {
                                let _ = rx.try_recv();
                            }
                            _ => {
                                let _ = (&mut rx).await;
                            }
                        }
                        h.await.unwrap();
                    }
                }
            })
            .unwrap();
        assert_eq!(live.load(SeqCst), 0, "round {round}: values leaked");
    }
    dog.store(true, SeqCst);
}

/// Many producers on several cores, random capacities, receivers that stop
/// early: every value is either received or dropped exactly once.
#[test]
fn mpsc_values_are_never_lost_or_duplicated() {
    let dog = watchdog("mpsc_values_are_never_lost_or_duplicated", 180);
    /// Values that each of the three senders sends.
    const EACH: usize = times(3_000);
    let live = Arc::new(AtomicUsize::new(0));
    for round in 0..rounds(10) {
        let mut rng = Rng::new(round as u64 + 11);
        let cap = 1usize << rng.below(6);
        let stop_at = if rng.below(3) == 0 {
            rng.below(EACH as u64 * 2) as usize
        } else {
            usize::MAX
        };
        let (tx, rx) = mpsc::channel::<(u64, Tracked)>(cap);
        let senders: Vec<_> = (0..3).map(|_| Mutex::new(Some(tx.clone()))).collect();
        drop(tx);
        let rx = Mutex::new(Some(rx));
        let l = live.clone();
        let out = Builder::new()
            .workers(4)
            .run(|core| {
                let rx = if core == 0 {
                    rx.lock().unwrap().take()
                } else {
                    None
                };
                let tx = if core > 0 {
                    senders[core - 1].lock().unwrap().take()
                } else {
                    None
                };
                let live = l.clone();
                async move {
                    if let Some(mut rx) = rx {
                        let mut seen = vec![0u8; 3 * EACH];
                        let mut n = 0;
                        while n < stop_at {
                            match rx.recv().await {
                                Some((id, _t)) => {
                                    seen[id as usize] += 1;
                                    n += 1;
                                }
                                None => break,
                            }
                        }
                        drop(rx);
                        assert!(seen.iter().all(|&c| c <= 1), "value received twice");
                        n
                    } else {
                        let tx = tx.unwrap();
                        let base = (core - 1) * EACH;
                        for i in base..base + EACH {
                            if tx.send((i as u64, Tracked::new(&live))).await.is_err() {
                                break;
                            }
                        }
                        0
                    }
                }
            })
            .unwrap();
        if stop_at == usize::MAX {
            assert_eq!(
                out[0],
                3 * EACH,
                "round {round} (capacity {cap}): values lost"
            );
        }
        assert_eq!(live.load(SeqCst), 0, "round {round}: values leaked");
    }
    dog.store(true, SeqCst);
}

/// Two threads wake the same task, each for something of its own. The second
/// wake-up often finds that the first is still on its way, and leaves it at
/// that. The task must see what both of them did all the same.
#[test]
fn two_wake_ups_at_once_are_not_one_too_few() {
    const OVER: usize = usize::MAX;

    #[derive(Default)]
    struct Round {
        /// Counts up from 1. The threads wait for it, and the task ends it.
        current: OwnLine<AtomicUsize>,
        /// The last round in which each thread was done.
        done: [OwnLine<AtomicUsize>; 2],
        /// Lines that everybody writes to. A CPU has to get them back from
        /// another one first, and that keeps its next stores waiting too,
        /// while its loads go ahead.
        noise: [OwnLine<AtomicUsize>; 8],
        waker: Mutex<Option<Waker>>,
    }

    impl Round {
        fn write_noise(&self, value: usize) {
            for line in &self.noise {
                line.0.store(value, Relaxed);
            }
        }

        /// Wait for `round` to start. Returns false if there is none.
        fn wait(&self, round: usize) -> bool {
            for spins in 1.. {
                let current = self.current.0.load(Acquire);
                if current >= round {
                    return current != OVER;
                }
                match spins % 1_000 {
                    0 => std::thread::yield_now(),
                    _ => std::hint::spin_loop(),
                }
            }
            false
        }
    }

    let dog = watchdog("two_wake_ups_at_once_are_not_one_too_few", 60);
    let shared: Arc<Round> = Arc::default();
    let threads: Vec<_> = (0..2)
        .map(|me| {
            let shared = shared.clone();
            std::thread::spawn(move || {
                let mut rng = Rng::new(me as u64 + 1);
                let mut waker = None;
                for round in 1.. {
                    if !shared.wait(round) {
                        return;
                    }
                    let waker: &Waker =
                        waker.get_or_insert_with(|| shared.waker.lock().unwrap().clone().unwrap());
                    for _ in 0..rng.below(32) {
                        std::hint::spin_loop();
                    }
                    shared.write_noise(round);
                    shared.done[me].0.store(round, Release);
                    waker.wake_by_ref();
                }
            })
        })
        .collect();
    let rounds = rounds(20) * times(20_000);
    let end = Instant::now() + Duration::from_secs(10);
    let rt = Builder::new().build().unwrap();
    let task = rt.spawn(std::future::poll_fn(move |cx| {
        let round = shared.current.0.load(Relaxed);
        if round == 0 {
            *shared.waker.lock().unwrap() = Some(cx.waker().clone());
        } else if shared.done.iter().any(|t| t.0.load(Acquire) < round) {
            return Poll::Pending;
        } else if round == rounds || Instant::now() > end {
            shared.current.0.store(OVER, Release);
            return Poll::Ready(());
        }
        shared.write_noise(0);
        shared.current.0.store(round + 1, Release);
        Poll::Pending
    }));
    rt.block_on(task).unwrap();
    for thread in threads {
        thread.join().unwrap();
    }
    dog.store(true, SeqCst);
}

/// A panic on one core reaches the caller of `run` instead of leaving the
/// other cores waiting.
#[test]
fn panic_on_one_core_is_reported() {
    let dog = watchdog("panic_on_one_core_is_reported", 60);
    let r = std::panic::catch_unwind(|| {
        Builder::new().workers(3).run(|core| async move {
            if core == 1 {
                panic!("boom");
            }
            kinetio::time::sleep(Duration::from_millis(5)).await;
        })
    });
    assert!(r.is_err());
    dog.store(true, SeqCst);
}
