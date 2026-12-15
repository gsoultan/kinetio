//! Bulk TCP send: one connection streams a large payload in 256 KiB writes
//! to a blocking reader thread on another core. Reports throughput and the
//! sending thread's CPU per GiB. kinetio runs both a plain send and a
//! zero-copy send (`write_all_zc`).

use std::io::Read;
use std::time::{Duration, Instant};

use kinetio::sys::{cpu_time, pin_to_cpu, RUSAGE_THREAD};

const CHUNK: usize = 256 << 10;

#[derive(Clone, Copy)]
enum Mode {
    Kinetio,
    KinetioZc,
    KinetioEpoll,
    Tokio,
    Monoio,
}

impl Mode {
    fn name(self) -> &'static str {
        match self {
            Mode::Kinetio => "kinetio (io_uring, send)",
            Mode::KinetioZc => "kinetio (io_uring, send_zc)",
            Mode::KinetioEpoll => "kinetio (epoll, send)",
            Mode::Tokio => "tokio (current_thread)",
            Mode::Monoio => "monoio (io_uring)",
        }
    }
}

fn reader(listener: std::net::TcpListener, total: usize) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let _ = pin_to_cpu(1);
        let (mut s, _) = listener.accept().unwrap();
        let mut buf = vec![0u8; 1 << 20];
        let mut got = 0;
        while got < total {
            let n = s.read(&mut buf).unwrap();
            assert!(n > 0, "early EOF");
            got += n;
        }
    })
}

fn sender(mode: Mode, addr: std::net::SocketAddr, total: usize) -> (Duration, Duration) {
    std::thread::spawn(move || {
        let _ = pin_to_cpu(0);
        let chunks = total / CHUNK;
        let cpu0 = cpu_time(RUSAGE_THREAD);
        let t0 = Instant::now();
        match mode {
            Mode::Kinetio | Mode::KinetioZc | Mode::KinetioEpoll => {
                let kind = match mode {
                    Mode::KinetioEpoll => kinetio::DriverKind::Epoll,
                    _ => kinetio::DriverKind::IoUring,
                };
                let rt = kinetio::Builder::new().driver(kind).build().unwrap();
                rt.block_on(async move {
                    let s = kinetio::net::TcpStream::connect(addr).await.unwrap();
                    let mut buf = vec![1u8; CHUNK];
                    for _ in 0..chunks {
                        let (r, b) = if matches!(mode, Mode::KinetioZc) {
                            s.write_all_zc(buf).await
                        } else {
                            s.write_all(buf).await
                        };
                        r.unwrap();
                        buf = b;
                    }
                });
            }
            Mode::Tokio => {
                use tokio::io::AsyncWriteExt;
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(async move {
                        let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
                        let buf = vec![1u8; CHUNK];
                        for _ in 0..chunks {
                            s.write_all(&buf).await.unwrap();
                        }
                    });
            }
            Mode::Monoio => {
                use monoio::io::AsyncWriteRentExt;
                monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
                    .build()
                    .unwrap()
                    .block_on(async move {
                        let mut s = monoio::net::TcpStream::connect(addr).await.unwrap();
                        let mut buf = vec![1u8; CHUNK];
                        for _ in 0..chunks {
                            let (r, b) = s.write_all(buf).await;
                            r.unwrap();
                            buf = b;
                        }
                    });
            }
        }
        (t0.elapsed(), cpu_time(RUSAGE_THREAD) - cpu0)
    })
    .join()
    .unwrap()
}

pub fn bench_bulk(quick: bool) {
    let total: usize = if quick { 1 << 30 } else { 8 << 30 };
    println!(
        "\n## Bulk TCP send, {} GiB in 256 KiB writes, sender on 1 pinned core\n",
        total >> 30
    );
    println!("| runtime | throughput | sender CPU/GiB |");
    println!("|---|---:|---:|");
    for mode in [
        Mode::Kinetio,
        Mode::KinetioZc,
        Mode::KinetioEpoll,
        Mode::Tokio,
        Mode::Monoio,
    ] {
        // `ONLY=<substring>` runs just the matching rows (for profiling).
        if let Ok(only) = std::env::var("ONLY") {
            if !mode.name().contains(only.as_str()) {
                continue;
            }
        }
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let r = reader(listener, total);
        let (wall, cpu) = sender(mode, addr, total);
        r.join().unwrap();
        let gib = total as f64 / (1u64 << 30) as f64;
        println!(
            "| {} | {:.2} GiB/s | {:.1} ms |",
            mode.name(),
            gib / wall.as_secs_f64(),
            cpu.as_secs_f64() * 1e3 / gib
        );
    }
}
