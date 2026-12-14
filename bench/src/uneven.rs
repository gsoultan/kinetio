//! Uneven load: every job arrives on one core. Shows what spreading
//! unstarted work across idle cores (`spawn_balanced`) buys over keeping it
//! where it was spawned, against Tokio's work-stealing scheduler.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use kinetio::sys::{cpu_time, RUSAGE_SELF};

const WORKERS: usize = 4;

/// CPU-bound work with one await in the middle, like a request handler
/// that computes, waits on something, then computes again.
#[inline(never)]
fn work(seed: u64, rounds: u32) -> u64 {
    let mut x = seed | 1;
    for _ in 0..rounds {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
    }
    std::hint::black_box(x)
}

#[derive(Clone, Copy)]
enum Mode {
    KinetioLocal,
    KinetioBalanced,
    TokioMt,
    MonoioLocal,
}

impl Mode {
    fn name(self) -> &'static str {
        match self {
            Mode::KinetioLocal => "kinetio, spawn (stays on core 0)",
            Mode::KinetioBalanced => "kinetio, spawn_balanced",
            Mode::TokioMt => "tokio multi_thread, spawn (work stealing)",
            Mode::MonoioLocal => "monoio, spawn (stays on core 0)",
        }
    }
}

fn run(mode: Mode, jobs: u64, rounds: u32) -> u64 {
    match mode {
        Mode::KinetioLocal | Mode::KinetioBalanced => {
            let balanced = matches!(mode, Mode::KinetioBalanced);
            let done = Arc::new(AtomicBool::new(false));
            let out = kinetio::Builder::new()
                .workers(WORKERS)
                .run(move |i| {
                    let done = done.clone();
                    async move {
                        if i != 0 {
                            while !done.load(Ordering::Acquire) {
                                kinetio::time::sleep(Duration::from_millis(2)).await;
                            }
                            return 0;
                        }
                        let mut handles = Vec::with_capacity(jobs as usize);
                        for j in 0..jobs {
                            let job = move || async move {
                                let a = work(j, rounds);
                                kinetio::yield_now().await;
                                a ^ work(a, rounds)
                            };
                            handles.push(if balanced {
                                kinetio::spawn_balanced(job)
                            } else {
                                kinetio::spawn(job())
                            });
                        }
                        let mut acc = 0;
                        for h in handles {
                            acc ^= h.await.unwrap();
                        }
                        done.store(true, Ordering::Release);
                        acc
                    }
                })
                .unwrap();
            out[0]
        }
        Mode::TokioMt => {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(WORKERS)
                .enable_time()
                .build()
                .unwrap();
            rt.block_on(async move {
                // Spawn from a worker so the jobs start in one worker's queue.
                tokio::spawn(async move {
                    let mut handles = Vec::with_capacity(jobs as usize);
                    for j in 0..jobs {
                        handles.push(tokio::spawn(async move {
                            let a = work(j, rounds);
                            tokio::task::yield_now().await;
                            a ^ work(a, rounds)
                        }));
                    }
                    let mut acc = 0;
                    for h in handles {
                        acc ^= h.await.unwrap();
                    }
                    acc
                })
                .await
                .unwrap()
            })
        }
        Mode::MonoioLocal => monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
            .enable_timer()
            .build()
            .unwrap()
            .block_on(async move {
                let mut handles = Vec::with_capacity(jobs as usize);
                for j in 0..jobs {
                    handles.push(monoio::spawn(async move {
                        let a = work(j, rounds);
                        monoio::time::sleep(Duration::ZERO).await;
                        a ^ work(a, rounds)
                    }));
                }
                let mut acc = 0;
                for h in handles {
                    acc ^= h.await;
                }
                acc
            }),
    }
}

pub fn bench_uneven(quick: bool) {
    let jobs: u64 = if quick { 2_000 } else { 20_000 };
    // About 10 µs of work on each side of the await.
    let rounds: u32 = std::env::var("ROUNDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(4_000);
    println!(
        "\n## Uneven load: {jobs} CPU-bound jobs (about 20 µs each) all spawned on one core, {WORKERS} cores\n"
    );
    println!("| runtime | wall time | jobs/s | speed-up over one core | total CPU |");
    println!("|---|---:|---:|---:|---:|");
    let mut base = None;
    for mode in [
        Mode::KinetioLocal,
        Mode::KinetioBalanced,
        Mode::TokioMt,
        Mode::MonoioLocal,
    ] {
        if let Ok(only) = std::env::var("ONLY") {
            if !mode.name().starts_with(&only) {
                continue;
            }
        }
        let c0 = cpu_time(RUSAGE_SELF);
        let t0 = Instant::now();
        std::hint::black_box(run(mode, jobs, rounds));
        let wall = t0.elapsed();
        let cpu = cpu_time(RUSAGE_SELF) - c0;
        let b = *base.get_or_insert(wall);
        println!(
            "| {} | {:.1} ms | {:.0} | {:.2}x | {:.1} ms |",
            mode.name(),
            wall.as_secs_f64() * 1e3,
            jobs as f64 / wall.as_secs_f64(),
            b.as_secs_f64() / wall.as_secs_f64(),
            cpu.as_secs_f64() * 1e3,
        );
    }
}
