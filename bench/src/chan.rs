//! Channel benchmarks: kinetio's channels against Tokio's.

use std::time::{Duration, Instant};

use kinetio::sys::{cpu_time, RUSAGE_SELF, RUSAGE_THREAD};

use crate::allocs;

fn row(name: &str, n: u64, wall: Duration, cpu: Duration, allocs: Option<u64>) {
    let a = allocs.map_or("–".to_string(), |a| format!("{:.2}", a as f64 / n as f64));
    println!(
        "| {name} | {:.1} ns | {:.1} ns | {:.1} M/s | {a} |",
        wall.as_nanos() as f64 / n as f64,
        cpu.as_nanos() as f64 / n as f64,
        n as f64 / wall.as_secs_f64() / 1e6,
    );
}

fn header(title: &str) {
    println!("\n## {title}\n");
    println!("| runtime | time/message | CPU/message | messages/s | allocs/message |");
    println!("|---|---:|---:|---:|---:|");
}

pub fn bench_chan(quick: bool) {
    let n: u64 = if quick { 200_000 } else { 2_000_000 };
    const CAP: usize = 1024;

    header(&format!(
        "mpsc, one producer and one consumer on the same core ({n} messages, capacity {CAP})"
    ));
    {
        let c0 = cpu_time(RUSAGE_THREAD);
        let a0 = allocs();
        let t0 = Instant::now();
        let sum = kinetio::block_on(async move {
            let (tx, mut rx) = kinetio::sync::mpsc::channel::<u64>(CAP);
            kinetio::spawn(async move {
                for i in 0..n {
                    tx.send(i).await.unwrap();
                }
            });
            let mut s = 0u64;
            while let Some(v) = rx.recv().await {
                s = s.wrapping_add(v);
            }
            s
        });
        std::hint::black_box(sum);
        row(
            "kinetio",
            n,
            t0.elapsed(),
            cpu_time(RUSAGE_THREAD) - c0,
            Some(allocs() - a0),
        );
    }
    {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let c0 = cpu_time(RUSAGE_THREAD);
        let a0 = allocs();
        let t0 = Instant::now();
        let sum = rt.block_on(async move {
            let (tx, mut rx) = tokio::sync::mpsc::channel::<u64>(CAP);
            tokio::spawn(async move {
                for i in 0..n {
                    tx.send(i).await.unwrap();
                }
            });
            let mut s = 0u64;
            while let Some(v) = rx.recv().await {
                s = s.wrapping_add(v);
            }
            s
        });
        std::hint::black_box(sum);
        row(
            "tokio (current_thread)",
            n,
            t0.elapsed(),
            cpu_time(RUSAGE_THREAD) - c0,
            Some(allocs() - a0),
        );
    }

    header(&format!(
        "mpsc, producer and consumer on different cores ({n} messages, capacity {CAP})"
    ));
    {
        let c0 = cpu_time(RUSAGE_SELF);
        let t0 = Instant::now();
        let (tx, rx) = kinetio::sync::mpsc::channel::<u64>(CAP);
        let rx = std::sync::Mutex::new(Some(rx));
        let tx = std::sync::Mutex::new(Some(tx));
        let out = kinetio::Builder::new()
            .workers(2)
            .run(|i| {
                let rx = if i == 0 {
                    rx.lock().unwrap().take()
                } else {
                    None
                };
                let tx = if i == 1 {
                    tx.lock().unwrap().take()
                } else {
                    None
                };
                async move {
                    if let Some(tx) = tx {
                        for v in 0..n {
                            tx.send(v).await.unwrap();
                        }
                        return 0;
                    }
                    let mut rx = rx.unwrap();
                    let mut s = 0u64;
                    while let Some(v) = rx.recv().await {
                        s = s.wrapping_add(v);
                    }
                    s
                }
            })
            .unwrap();
        std::hint::black_box(out);
        row(
            "kinetio (2 cores)",
            n,
            t0.elapsed(),
            cpu_time(RUSAGE_SELF) - c0,
            None,
        );
    }
    {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .build()
            .unwrap();
        let c0 = cpu_time(RUSAGE_SELF);
        let t0 = Instant::now();
        let sum = rt.block_on(async move {
            let (tx, mut rx) = tokio::sync::mpsc::channel::<u64>(CAP);
            let p = tokio::spawn(async move {
                for i in 0..n {
                    tx.send(i).await.unwrap();
                }
            });
            let c = tokio::spawn(async move {
                let mut s = 0u64;
                while let Some(v) = rx.recv().await {
                    s = s.wrapping_add(v);
                }
                s
            });
            p.await.unwrap();
            c.await.unwrap()
        });
        std::hint::black_box(sum);
        row(
            "tokio (multi_thread, 2 workers)",
            n,
            t0.elapsed(),
            cpu_time(RUSAGE_SELF) - c0,
            None,
        );
    }

    let m = n / 4;
    header(&format!(
        "oneshot: create, send from a spawned task, await ({m} rounds, one core)"
    ));
    {
        let c0 = cpu_time(RUSAGE_THREAD);
        let a0 = allocs();
        let t0 = Instant::now();
        kinetio::block_on(async move {
            for i in 0..m {
                let (tx, rx) = kinetio::sync::oneshot::channel::<u64>();
                kinetio::spawn(async move {
                    let _ = tx.send(i);
                });
                std::hint::black_box(rx.await.unwrap());
            }
        });
        row(
            "kinetio",
            m,
            t0.elapsed(),
            cpu_time(RUSAGE_THREAD) - c0,
            Some(allocs() - a0),
        );
    }
    {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let c0 = cpu_time(RUSAGE_THREAD);
        let a0 = allocs();
        let t0 = Instant::now();
        rt.block_on(async move {
            for i in 0..m {
                let (tx, rx) = tokio::sync::oneshot::channel::<u64>();
                tokio::spawn(async move {
                    let _ = tx.send(i);
                });
                std::hint::black_box(rx.await.unwrap());
            }
        });
        row(
            "tokio (current_thread)",
            m,
            t0.elapsed(),
            cpu_time(RUSAGE_THREAD) - c0,
            Some(allocs() - a0),
        );
    }
}
