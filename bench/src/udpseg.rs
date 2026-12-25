//! One sender and one receiver, each on its own pinned core, 1200-byte
//! datagrams over loopback: one per call, or many per call with
//! `send_segments` and `recv_segments`.
//!
//! `cargo run --release -- udpseg [--quick]`

use std::time::{Duration, Instant};

use kinetio::net::UdpSocket;
use kinetio::sys::{cpu_time, RUSAGE_THREAD};
use kinetio::{Builder, DriverKind};

const SIZE: usize = 1200;

/// Nanoseconds of CPU per datagram: sender, receiver; and the share received.
fn run(kind: DriverKind, batch: usize, gro: bool, total: usize) -> (f64, f64, f64) {
    let (tx, rx) = std::sync::mpsc::channel();
    let receiver = std::thread::spawn(move || {
        let rt = Builder::new().cpus(vec![1]).driver(kind).build().unwrap();
        rt.block_on(async {
            let s = UdpSocket::bind("127.0.0.1:0").unwrap();
            if gro {
                s.set_gro(true).unwrap();
            }
            tx.send(s.local_addr().unwrap()).unwrap();
            let mut buf = Vec::with_capacity(65536);
            let (mut n, mut cpu, c0) = (0, Duration::ZERO, cpu_time(RUSAGE_THREAD));
            loop {
                buf.clear();
                let recv = s.recv_segments(buf);
                let Ok((r, b)) = kinetio::time::timeout(Duration::from_millis(300), recv).await
                else {
                    break;
                };
                n += b.chunks(r.unwrap().segment).count();
                buf = b;
                if n % 4096 < 64 {
                    cpu = cpu_time(RUSAGE_THREAD) - c0;
                }
            }
            (n, cpu)
        })
    });
    let to = rx.recv().unwrap();
    let rt = Builder::new().cpus(vec![0]).driver(kind).build().unwrap();
    let send = rt.block_on(async {
        let s = UdpSocket::bind("127.0.0.1:0").unwrap();
        let mut buf = vec![7u8; SIZE * batch];
        let (t0, c0) = (Instant::now(), cpu_time(RUSAGE_THREAD));
        let mut sent = 0;
        while sent < total && t0.elapsed() < Duration::from_secs(10) {
            let r;
            (r, buf) = s.send_segments(buf, SIZE, to).await;
            r.unwrap();
            sent += batch;
        }
        (sent, cpu_time(RUSAGE_THREAD) - c0)
    });
    let (got, cpu) = receiver.join().unwrap();
    (
        send.1.as_nanos() as f64 / send.0 as f64,
        cpu.as_nanos() as f64 / got.max(1) as f64,
        got as f64 / send.0 as f64,
    )
}

pub fn bench_udp_segments(quick: bool) {
    let total = if quick { 200_000 } else { 1_000_000 };
    println!("\n## UDP datagrams per call, {SIZE} bytes, medians of 5 runs\n");
    println!("| driver | datagrams per send | receive | sender CPU/datagram | receiver CPU/datagram | received |");
    println!("|---|---:|---|---:|---:|---:|");
    for (kind, name) in [
        (DriverKind::IoUring, "io_uring"),
        (DriverKind::Epoll, "epoll"),
    ] {
        for (batch, gro) in [(1, false), (16, false), (16, true), (54, true)] {
            let mut runs: Vec<_> = (0..5).map(|_| run(kind, batch, gro, total)).collect();
            let mut median = |f: fn(&(f64, f64, f64)) -> f64| {
                runs.sort_by(|a, b| f(a).total_cmp(&f(b)));
                f(&runs[2])
            };
            println!(
                "| {name} | {batch} | {} | {:.0} ns | {:.0} ns | {:.0}% |",
                if gro { "merged" } else { "one by one" },
                median(|r| r.0),
                median(|r| r.1),
                median(|r| r.2) * 100.0,
            );
        }
    }
}
