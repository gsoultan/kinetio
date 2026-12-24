//! `tcpmulti`: one TCP port served by several cores, with connections
//! spread by the kernel's hash (`TcpListener::bind_reuseport`) or steered to
//! the core of the CPU that received them (`net::TcpGroup`).
//!
//! 64 blocking client threads, pinned round-robin over the server's own
//! CPUs, each send 64 bytes and wait for the echo. On loopback a packet is
//! received on the CPU that sent it, so this is the best case for steering:
//! a server whose network card has one receive queue per CPU. `WORKERS=n`
//! sets the number of server cores (all CPUs by default).

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream as StdStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::*};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use kinetio::net::{TcpGroup, TcpListener, TcpStream};
use kinetio::sys::{cpu_time, pin_to_cpu, RUSAGE_THREAD};

const CLIENTS: usize = 64;

async fn echo(s: TcpStream) {
    let _ = s.set_nodelay(true);
    let mut buf = Vec::with_capacity(4096);
    loop {
        buf.clear();
        let (r, b) = s.read(buf).await;
        if !matches!(r, Ok(n) if n > 0) {
            return;
        }
        let (r, b) = s.write_all(b).await;
        if r.is_err() {
            return;
        }
        buf = b;
    }
}

/// Requests/s, median latency and server CPU per request.
fn run(steer: bool, dur: Duration) -> (f64, Duration, Duration) {
    let mut builder = kinetio::Builder::new();
    if let Some(n) = std::env::var("WORKERS").ok().and_then(|w| w.parse().ok()) {
        builder = builder.workers(n);
    }
    let cpus = builder.core_cpus();
    let (addr, listeners): (SocketAddr, Vec<_>) = if steer {
        let g = TcpGroup::bind("127.0.0.1:0", &cpus).unwrap();
        let l = (0..g.len()).map(|i| g.take(i).unwrap()).collect();
        (g.local_addr(), l)
    } else {
        let first = TcpListener::bind_reuseport("127.0.0.1:0").unwrap();
        let addr = first.local_addr().unwrap();
        let rest = (1..cpus.len()).map(|_| TcpListener::bind_reuseport(addr).unwrap());
        (addr, std::iter::once(first).chain(rest).collect())
    };
    let listeners: Vec<_> = listeners.into_iter().map(|l| Mutex::new(Some(l))).collect();
    let (measuring, stop) = (AtomicBool::new(false), AtomicBool::new(false));
    let cpu_ns = AtomicU64::new(0);
    let tick = Duration::from_millis(5);
    std::thread::scope(|s| {
        let (measuring, stop, cpu_ns, listeners) = (&measuring, &stop, &cpu_ns, &listeners);
        s.spawn(move || {
            let served = builder.run(|core| async move {
                let l = listeners[core].lock().unwrap().take().unwrap();
                kinetio::spawn(async move {
                    while let Ok((s, _)) = l.accept().await {
                        kinetio::spawn(echo(s));
                    }
                });
                while !measuring.load(Acquire) {
                    kinetio::time::sleep(tick).await;
                }
                let c0 = cpu_time(RUSAGE_THREAD);
                while measuring.load(Acquire) {
                    kinetio::time::sleep(tick).await;
                }
                let used = cpu_time(RUSAGE_THREAD) - c0;
                cpu_ns.fetch_add(used.as_nanos() as u64, Relaxed);
                while !stop.load(Acquire) {
                    kinetio::time::sleep(tick).await;
                }
            });
            served.unwrap();
        });
        let clients: Vec<_> = (0..CLIENTS)
            .map(|i| {
                let cpu = cpus[i % cpus.len()];
                s.spawn(move || {
                    let _ = pin_to_cpu(cpu);
                    let mut c = StdStream::connect(addr).unwrap();
                    c.set_nodelay(true).unwrap();
                    let (msg, mut back) = ([7u8; 64], [0u8; 64]);
                    let mut lat = Vec::with_capacity(1 << 18);
                    while !stop.load(Relaxed) {
                        let t = Instant::now();
                        c.write_all(&msg).unwrap();
                        c.read_exact(&mut back).unwrap();
                        assert_eq!(msg, back);
                        if measuring.load(Relaxed) {
                            lat.push(t.elapsed());
                        }
                    }
                    lat
                })
            })
            .collect();
        std::thread::sleep(Duration::from_millis(300));
        let t0 = Instant::now();
        measuring.store(true, Release);
        std::thread::sleep(dur);
        measuring.store(false, Release);
        let elapsed = t0.elapsed();
        // Let the cores note their CPU time before the clients stop.
        std::thread::sleep(4 * tick);
        stop.store(true, Release);
        let mut lat: Vec<Duration> = clients
            .into_iter()
            .flat_map(|c| c.join().unwrap())
            .collect();
        lat.sort_unstable();
        let n = lat.len().max(1);
        (
            n as f64 / elapsed.as_secs_f64(),
            lat.get(n / 2).copied().unwrap_or_default(),
            Duration::from_nanos(cpu_ns.load(Relaxed) / n as u64),
        )
    })
}

pub fn bench_tcp_multi(quick: bool) {
    let dur = Duration::from_secs(if quick { 2 } else { 5 });
    println!("\n## One TCP port on several cores: {CLIENTS} clients on the server's CPUs, 64-byte echo\n");
    println!("Median of 5 runs, taken in turn.\n");
    println!("| listeners | requests/s (min to max) | p50 | server CPU/request |");
    println!("|---|---:|---:|---:|");
    let mut rows = [Vec::new(), Vec::new()];
    for _ in 0..5 {
        for (steer, row) in [false, true].into_iter().zip(&mut rows) {
            row.push(run(steer, dur));
        }
    }
    for (name, mut r) in ["bind_reuseport (hash)", "TcpGroup"].into_iter().zip(rows) {
        r.sort_by(|a, b| a.0.total_cmp(&b.0));
        let m = r[r.len() / 2];
        println!(
            "| {name} | {:.0}k ({:.0}k to {:.0}k) | {:.0} µs | {:.2} µs |",
            m.0 / 1e3,
            r[0].0 / 1e3,
            r[r.len() - 1].0 / 1e3,
            m.1.as_secs_f64() * 1e6,
            m.2.as_secs_f64() * 1e6,
        );
    }
}
