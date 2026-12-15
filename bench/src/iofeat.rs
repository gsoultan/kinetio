//! The newer I/O paths: file metadata (`statx`) and Unix datagram
//! ping-pong, each runtime on one pinned core.

use std::time::Instant;

use kinetio::sys::{cpu_time, RUSAGE_THREAD};

use crate::{allocs, block_on, print_header, print_row, Measured, Rt, ALL};

pub fn bench_iofeat(quick: bool) {
    bench_metadata(quick);
    bench_unix_dgram(quick);
}

fn bench_metadata(quick: bool) {
    let n: u64 = if quick { 50_000 } else { 300_000 };
    let path = std::env::temp_dir().join(format!("kinetio-bench-meta-{}", std::process::id()));
    std::fs::write(&path, b"hello").unwrap();
    print_header(&format!("fs::metadata ({n} calls, one at a time)"), "call");
    for rt in ALL {
        let p = path.clone();
        let m = rt.run(0, move |rt| {
            block_on!(rt, async move {
                let a0 = allocs();
                let c0 = cpu_time(RUSAGE_THREAD);
                let t0 = Instant::now();
                let mut total = 0u64;
                for _ in 0..n {
                    total += match rt {
                        Rt::Kinetio | Rt::KinetioEpoll => {
                            kinetio::fs::metadata(&p).await.unwrap().len()
                        }
                        Rt::Tokio => tokio::fs::metadata(&p).await.unwrap().len(),
                        Rt::Monoio => monoio::fs::metadata(&p).await.unwrap().len(),
                    };
                }
                assert_eq!(total, 5 * n);
                Measured {
                    wall: t0.elapsed(),
                    cpu: cpu_time(RUSAGE_THREAD) - c0,
                    allocs: allocs() - a0,
                }
            })
        });
        print_row(rt, &m, n);
    }
    println!("\nCPU is the runtime thread only. Tokio runs each call on its blocking pool, whose threads are not counted; io_uring may also use kernel worker threads.");
    let _ = std::fs::remove_file(&path);
}

fn bench_unix_dgram(quick: bool) {
    let n: u64 = if quick { 100_000 } else { 500_000 };
    print_header(
        &format!("Unix datagram ping-pong ({n} round trips, 64 bytes, socketpair)"),
        "round trip",
    );
    for rt in ALL {
        let m = rt.run(0, move |rt| {
            block_on!(rt, async move {
                let a0 = allocs();
                let c0 = cpu_time(RUSAGE_THREAD);
                let t0 = Instant::now();
                match rt {
                    Rt::Kinetio | Rt::KinetioEpoll => {
                        let (a, b) = kinetio::net::UnixDatagram::pair().unwrap();
                        let echo = kinetio::spawn(async move {
                            let mut buf = Vec::with_capacity(64);
                            for _ in 0..n {
                                buf.clear();
                                let (r, bb) = b.recv(buf).await;
                                r.unwrap();
                                let (r, bb) = b.send(bb).await;
                                r.unwrap();
                                buf = bb;
                            }
                        });
                        let mut buf = vec![7u8; 64];
                        for _ in 0..n {
                            let (r, bb) = a.send(buf).await;
                            r.unwrap();
                            let mut bb = bb;
                            bb.clear();
                            let (r, bb) = a.recv(bb).await;
                            assert_eq!(r.unwrap(), 64);
                            buf = bb;
                        }
                        echo.await.unwrap();
                    }
                    Rt::Tokio => {
                        let (a, b) = tokio::net::UnixDatagram::pair().unwrap();
                        let echo = tokio::spawn(async move {
                            let mut buf = [0u8; 64];
                            for _ in 0..n {
                                let k = b.recv(&mut buf).await.unwrap();
                                b.send(&buf[..k]).await.unwrap();
                            }
                        });
                        let buf = [7u8; 64];
                        let mut rbuf = [0u8; 64];
                        for _ in 0..n {
                            a.send(&buf).await.unwrap();
                            assert_eq!(a.recv(&mut rbuf).await.unwrap(), 64);
                        }
                        echo.await.unwrap();
                    }
                    Rt::Monoio => {
                        let (a, b) = monoio::net::unix::UnixDatagram::pair().unwrap();
                        let echo = monoio::spawn(async move {
                            let mut buf = Vec::with_capacity(64);
                            for _ in 0..n {
                                buf.clear();
                                let (r, bb) = b.recv(buf).await;
                                r.unwrap();
                                let (r, bb) = b.send(bb).await;
                                r.unwrap();
                                buf = bb;
                            }
                        });
                        let mut buf = vec![7u8; 64];
                        for _ in 0..n {
                            let (r, bb) = a.send(buf).await;
                            r.unwrap();
                            let mut bb = bb;
                            bb.clear();
                            let (r, bb) = a.recv(bb).await;
                            assert_eq!(r.unwrap(), 64);
                            buf = bb;
                        }
                        echo.await;
                    }
                }
                Measured {
                    wall: t0.elapsed(),
                    cpu: cpu_time(RUSAGE_THREAD) - c0,
                    allocs: allocs() - a0,
                }
            })
        });
        print_row(rt, &m, n);
    }
}
