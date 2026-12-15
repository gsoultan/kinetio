//! kinetio vs Tokio on any platform (Linux, macOS, Windows).
//!
//! The full suite (`src/main.rs`) also compares Monoio and the io_uring
//! features, so it runs on Linux only. This one runs the core comparisons
//! wherever kinetio does, each runtime on one thread (pinned where the OS
//! allows):
//!
//! * `spawn`: spawn a batch of tiny tasks and await them all.
//! * `yield`: one task yields to the scheduler over and over.
//! * `timer`: many 1 ms sleeps in flight at once.
//! * `echo`: TCP echo server; the same pool of blocking client threads for
//!   both runtimes sends 64-byte requests and waits for each reply. Reports
//!   requests/second, p50/p99 latency, and the server thread's CPU time per
//!   request.
//!
//! Usage: `cargo run --release --no-default-features --bin portable -- [spawn|yield|timer|echo|all] [--quick]`

use std::io::{Read, Write};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use kinetio::sys::{cpu_time, pin_to_cpu, RUSAGE_THREAD};

#[derive(Clone, Copy, PartialEq)]
enum Rt {
    Kinetio,
    Tokio,
}

const ALL: [Rt; 2] = [Rt::Kinetio, Rt::Tokio];

impl Rt {
    fn name(self) -> String {
        match self {
            Rt::Kinetio => format!("kinetio ({})", kinetio_rt().stats().driver),
            Rt::Tokio => "tokio (current_thread)".into(),
        }
    }
}

fn kinetio_rt() -> kinetio::Runtime {
    kinetio::Runtime::new().unwrap()
}

fn tokio_rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

/// Run `f` on a fresh thread, pinned to CPU 0 where the OS allows, and
/// return its result with the wall and CPU time it took.
fn measured<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> (T, Duration, Duration) {
    std::thread::spawn(move || {
        let _ = pin_to_cpu(0);
        let c0 = cpu_time(RUSAGE_THREAD);
        let t0 = Instant::now();
        let out = f();
        (out, t0.elapsed(), cpu_time(RUSAGE_THREAD) - c0)
    })
    .join()
    .unwrap()
}

fn header(title: &str, cols: &str) {
    println!("\n### {title}\n");
    println!("| runtime | {cols} |");
    println!("|---|{}", "---:|".repeat(cols.split('|').count()));
}

fn ns(d: Duration, n: u64) -> f64 {
    d.as_nanos() as f64 / n as f64
}

// ---------------------------------------------------------------------------

fn spawn(quick: bool) {
    let (batch, rounds) = if quick { (1_000, 50) } else { (10_000, 100) };
    header(
        &format!("spawn ({batch} tasks x {rounds} rounds)"),
        "ns per task",
    );
    for rt in ALL {
        let ((), wall, _) = measured(move || match rt {
            Rt::Kinetio => kinetio_rt().block_on(async move {
                let mut hs = Vec::with_capacity(batch);
                for _ in 0..rounds {
                    hs.extend((0..batch).map(|i| kinetio::spawn(async move { i })));
                    for h in hs.drain(..) {
                        h.await.unwrap();
                    }
                }
            }),
            Rt::Tokio => tokio_rt().block_on(async move {
                let mut hs = Vec::with_capacity(batch);
                for _ in 0..rounds {
                    hs.extend((0..batch).map(|i| tokio::spawn(async move { i })));
                    for h in hs.drain(..) {
                        h.await.unwrap();
                    }
                }
            }),
        });
        let n = (batch * rounds) as u64;
        println!("| {} | {:.0} |", rt.name(), ns(wall, n));
    }
}

fn yields(quick: bool) {
    let n: u64 = if quick { 1_000_000 } else { 10_000_000 };
    header(&format!("yield ({n} yields)"), "ns per yield");
    for rt in ALL {
        let ((), wall, _) = measured(move || match rt {
            Rt::Kinetio => kinetio_rt().block_on(async move {
                for _ in 0..n {
                    kinetio::yield_now().await;
                }
            }),
            Rt::Tokio => tokio_rt().block_on(async move {
                for _ in 0..n {
                    tokio::task::yield_now().await;
                }
            }),
        });
        println!("| {} | {:.1} |", rt.name(), ns(wall, n));
    }
}

fn timer(quick: bool) {
    let (tasks, sleeps) = if quick { (1_000, 20) } else { (10_000, 50) };
    header(
        &format!("timer ({tasks} tasks x {sleeps} sleeps of 1 ms)"),
        "wall ms | CPU ns per sleep",
    );
    for rt in ALL {
        let ((), wall, cpu) = measured(move || match rt {
            Rt::Kinetio => kinetio_rt().block_on(async move {
                let hs: Vec<_> = (0..tasks)
                    .map(|_| {
                        kinetio::spawn(async move {
                            for _ in 0..sleeps {
                                kinetio::time::sleep(Duration::from_millis(1)).await;
                            }
                        })
                    })
                    .collect();
                for h in hs {
                    h.await.unwrap();
                }
            }),
            Rt::Tokio => tokio_rt().block_on(async move {
                let hs: Vec<_> = (0..tasks)
                    .map(|_| {
                        tokio::spawn(async move {
                            for _ in 0..sleeps {
                                tokio::time::sleep(Duration::from_millis(1)).await;
                            }
                        })
                    })
                    .collect();
                for h in hs {
                    h.await.unwrap();
                }
            }),
        });
        let n = (tasks * sleeps) as u64;
        println!(
            "| {} | {} | {:.0} |",
            rt.name(),
            wall.as_millis(),
            ns(cpu, n)
        );
    }
}

// ---------------------------------------------------------------------------

const MSG: usize = 64;

fn echo_server(rt: Rt, listener: std::net::TcpListener, stop: Arc<AtomicBool>) -> Duration {
    let _ = pin_to_cpu(0);
    let c0 = cpu_time(RUSAGE_THREAD);
    match rt {
        Rt::Kinetio => kinetio_rt().block_on(async move {
            let l = kinetio::net::TcpListener::from(listener);
            let accept = kinetio::spawn(async move {
                loop {
                    let Ok((s, _)) = l.accept().await else { break };
                    s.set_nodelay(true).unwrap();
                    kinetio::spawn(async move {
                        let mut buf = Vec::with_capacity(4096);
                        loop {
                            buf.clear();
                            let (r, b) = s.read(buf).await;
                            match r {
                                Ok(0) | Err(_) => break,
                                Ok(_) => {}
                            }
                            let (r, b) = s.write_all(b).await;
                            if r.is_err() {
                                break;
                            }
                            buf = b;
                        }
                    });
                }
            });
            while !stop.load(Ordering::Relaxed) {
                kinetio::time::sleep(Duration::from_millis(20)).await;
            }
            accept.abort();
        }),
        Rt::Tokio => tokio_rt().block_on(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            listener.set_nonblocking(true).unwrap();
            let l = tokio::net::TcpListener::from_std(listener).unwrap();
            let accept = tokio::spawn(async move {
                loop {
                    let Ok((mut s, _)) = l.accept().await else { break };
                    s.set_nodelay(true).unwrap();
                    tokio::spawn(async move {
                        let mut buf = vec![0u8; 4096];
                        loop {
                            let n = match s.read(&mut buf).await {
                                Ok(0) | Err(_) => break,
                                Ok(n) => n,
                            };
                            if s.write_all(&buf[..n]).await.is_err() {
                                break;
                            }
                        }
                    });
                }
            });
            while !stop.load(Ordering::Relaxed) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            accept.abort();
        }),
    }
    cpu_time(RUSAGE_THREAD) - c0
}

fn echo(quick: bool) {
    let clients = 16;
    let secs = if quick { 2 } else { 5 };
    header(
        &format!("echo ({clients} clients, {MSG}-byte messages, {secs} s)"),
        "requests/s | p50 µs | p99 µs | server CPU ns per request",
    );
    for rt in ALL {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let s2 = stop.clone();
        let server = std::thread::spawn(move || echo_server(rt, listener, s2));

        let measuring = Arc::new(AtomicBool::new(false));
        let done = Arc::new(AtomicBool::new(false));
        let count = Arc::new(AtomicU64::new(0));
        let lat = Arc::new(Mutex::new(Vec::new()));
        let threads: Vec<_> = (0..clients)
            .map(|_| {
                let (measuring, done, count, lat) =
                    (measuring.clone(), done.clone(), count.clone(), lat.clone());
                std::thread::spawn(move || {
                    let mut s = std::net::TcpStream::connect(addr).unwrap();
                    s.set_nodelay(true).unwrap();
                    let msg = [7u8; MSG];
                    let mut back = [0u8; MSG];
                    let mut mine = Vec::with_capacity(1 << 16);
                    while !done.load(Ordering::Relaxed) {
                        let t = Instant::now();
                        s.write_all(&msg).unwrap();
                        s.read_exact(&mut back).unwrap();
                        if measuring.load(Ordering::Relaxed) {
                            count.fetch_add(1, Ordering::Relaxed);
                            if mine.len() < mine.capacity() {
                                mine.push(t.elapsed());
                            }
                        }
                    }
                    lat.lock().unwrap().extend(mine);
                })
            })
            .collect();
        std::thread::sleep(Duration::from_millis(300));
        measuring.store(true, Ordering::Relaxed);
        let t0 = Instant::now();
        std::thread::sleep(Duration::from_secs(secs));
        measuring.store(false, Ordering::Relaxed);
        let elapsed = t0.elapsed();
        let requests = count.load(Ordering::Relaxed);
        done.store(true, Ordering::Relaxed);
        for t in threads {
            t.join().unwrap();
        }
        stop.store(true, Ordering::Relaxed);
        let server_cpu = server.join().unwrap();

        let mut lat = std::mem::take(&mut *lat.lock().unwrap());
        lat.sort();
        let pct = |p: f64| lat[((lat.len() - 1) as f64 * p) as usize].as_secs_f64() * 1e6;
        // The server's CPU covers warmup and shutdown too; spread it over
        // the requests measured, scaled to the whole run, as an estimate.
        let rps = requests as f64 / elapsed.as_secs_f64();
        let run = elapsed.as_secs_f64() + 0.3;
        println!(
            "| {} | {:.0} | {:.0} | {:.0} | {:.0} |",
            rt.name(),
            rps,
            pct(0.5),
            pct(0.99),
            server_cpu.as_nanos() as f64 / (rps * run),
        );
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let quick = args.iter().any(|a| a == "--quick");
    let which = args
        .iter()
        .find(|a| !a.starts_with("--"))
        .map(String::as_str)
        .unwrap_or("all");
    println!(
        "## kinetio vs Tokio on {} {} ({} CPUs)",
        std::env::consts::OS,
        std::env::consts::ARCH,
        std::thread::available_parallelism().map_or(0, |n| n.get())
    );
    let all = which == "all";
    if all || which == "spawn" {
        spawn(quick);
    }
    if all || which == "yield" {
        yields(quick);
    }
    if all || which == "timer" {
        timer(quick);
    }
    if all || which == "echo" {
        echo(quick);
    }
}
