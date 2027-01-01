//! HTTP/1.1 keep-alive load: the same hyper service on kinetio (through
//! `io::PollStream`) and on Tokio (through `hyper_util::rt::TokioIo`). The
//! server runs in its own process and the load generator is the same one
//! as `load`, sending `GET /` in a closed loop on every connection.

use std::convert::Infallible;
use std::io::{Read, Write};
use std::time::Duration;

use http_body_util::Full;
use hyper::body::{Bytes, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};

use super::load::{run_one, Proto, HTTP_BODY, HTTP_REQ};
use super::reuseport_listener;

async fn hello(_: Request<Incoming>) -> Result<Response<Full<Bytes>>, Infallible> {
    Ok(Response::new(Full::new(Bytes::from_static(HTTP_BODY))))
}

/// With `STATS=1` the kinetio servers count connections and requests per
/// core and print them to stderr when they stop, to show how evenly the
/// kernel spread the connections over the listeners.
static STATS: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
static CORE_CONNS: [std::sync::atomic::AtomicU64; 256] =
    [const { std::sync::atomic::AtomicU64::new(0) }; 256];
static CORE_REQS: [std::sync::atomic::AtomicU64; 256] =
    [const { std::sync::atomic::AtomicU64::new(0) }; 256];

fn count(counters: &[std::sync::atomic::AtomicU64; 256]) {
    use std::sync::atomic::Ordering::Relaxed;
    if STATS.load(Relaxed) {
        counters[kinetio::current_core() % 256].fetch_add(1, Relaxed);
    }
}

async fn hello_counted(r: Request<Incoming>) -> Result<Response<Full<Bytes>>, Infallible> {
    count(&CORE_REQS);
    hello(r).await
}

/// Child process: serve hyper on `workers` cores until stdin closes.
pub fn serve(kind: &str, workers: usize) {
    // `BIND=0.0.0.0:8080` serves on a fixed address, for a load generator
    // on another machine (see docs/BENCHMARKS.md).
    let bind = std::env::var("BIND").unwrap_or_else(|_| "127.0.0.1:0".into());
    let first = reuseport_listener(bind.parse().expect("BIND must be ip:port"));
    let addr = first.local_addr().unwrap();
    let mut listeners = vec![first];
    for _ in 1..workers {
        listeners.push(reuseport_listener(addr));
    }
    let cpus = kinetio::sys::allowed_cpus();
    STATS.store(
        std::env::var_os("STATS").is_some(),
        std::sync::atomic::Ordering::Relaxed,
    );
    match kind {
        "kinetio" => {
            let listeners: Vec<_> = listeners
                .into_iter()
                .map(std::sync::Mutex::new)
                .map(Some)
                .collect();
            let listeners = std::sync::Mutex::new(listeners);
            std::thread::spawn(move || {
                let mut b = kinetio::Builder::new().workers(workers);
                // `SPIN_US` overrides how long idle cores poll (for tuning).
                if let Some(us) = std::env::var("SPIN_US").ok().and_then(|v| v.parse().ok()) {
                    b = b.spin(Duration::from_micros(us));
                }
                b.run(|i| {
                    let l = listeners.lock().unwrap()[i]
                        .take()
                        .unwrap()
                        .into_inner()
                        .unwrap();
                    async move {
                        let l = kinetio::net::TcpListener::from(l);
                        loop {
                            let Ok((s, _)) = l.accept().await else {
                                continue;
                            };
                            let _ = s.set_nodelay(true);
                            count(&CORE_CONNS);
                            kinetio::spawn(async move {
                                let _ = http1::Builder::new()
                                    .serve_connection(
                                        kinetio::io::PollStream::new(s),
                                        service_fn(hello_counted),
                                    )
                                    .await;
                            });
                        }
                    }
                })
                .unwrap();
            });
        }
        "kinetio-ring" => {
            let listeners: Vec<_> = listeners
                .into_iter()
                .map(std::sync::Mutex::new)
                .map(Some)
                .collect();
            let listeners = std::sync::Mutex::new(listeners);
            std::thread::spawn(move || {
                let mut b = kinetio::Builder::new()
                    .workers(workers)
                    .buffer_ring(1024, 4096);
                // `SPIN_US` overrides how long idle cores poll (for tuning).
                if let Some(us) = std::env::var("SPIN_US").ok().and_then(|v| v.parse().ok()) {
                    b = b.spin(Duration::from_micros(us));
                }
                b.run(|i| {
                    let l = listeners.lock().unwrap()[i]
                        .take()
                        .unwrap()
                        .into_inner()
                        .unwrap();
                    async move {
                        let l = kinetio::net::TcpListener::from(l);
                        loop {
                            let Ok((s, _)) = l.accept().await else {
                                continue;
                            };
                            let _ = s.set_nodelay(true);
                            count(&CORE_CONNS);
                            kinetio::spawn(async move {
                                let _ = http1::Builder::new()
                                    .serve_connection(
                                        kinetio::io::RingStream::new(s).unwrap(),
                                        service_fn(hello_counted),
                                    )
                                    .await;
                            });
                        }
                    }
                })
                .unwrap();
            });
        }
        "tachyon" => {
            // tachyon's HTTP/1.1 server on the same per-core listeners,
            // through `serve_on`, its building block for a kinetio runtime
            // managed by the caller.
            let listeners: Vec<_> = listeners
                .into_iter()
                .map(std::sync::Mutex::new)
                .map(Some)
                .collect();
            let listeners = std::sync::Mutex::new(listeners);
            std::thread::spawn(move || {
                let mut b = kinetio::Builder::new().workers(workers);
                if let Some(us) = std::env::var("SPIN_US").ok().and_then(|v| v.parse().ok()) {
                    b = b.spin(Duration::from_micros(us));
                }
                b.run(|i| {
                    let l = listeners.lock().unwrap()[i]
                        .take()
                        .unwrap()
                        .into_inner()
                        .unwrap();
                    async move {
                        let app = tachyon::Router::new().route(
                            "/",
                            tachyon::routing::get(async |_req: tachyon::Request<'_>| {
                                count(&CORE_REQS);
                                "Hello, World!"
                            }),
                        );
                        tachyon::serve_on(
                            kinetio::net::TcpListener::from(l),
                            app,
                            tachyon::Config::default(),
                            None,
                        )
                        .await
                    }
                })
                .unwrap();
            });
        }
        "tokio" => {
            std::thread::spawn(move || {
                let rt = if workers == 1 {
                    let _ = kinetio::sys::pin_to_cpu(cpus[0]);
                    tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                } else {
                    // Pin the workers to the server's CPUs, as kinetio's and
                    // Monoio's are, so no runtime borrows the clients' cores.
                    let next = std::sync::atomic::AtomicUsize::new(0);
                    let server_cpus: Vec<usize> = cpus[..workers].to_vec();
                    tokio::runtime::Builder::new_multi_thread()
                        .worker_threads(workers)
                        .on_thread_start(move || {
                            let i = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            let _ = kinetio::sys::pin_to_cpu(server_cpus[i % server_cpus.len()]);
                        })
                        .enable_all()
                        .build()
                }
                .unwrap();
                rt.block_on(async move {
                    let mut tasks = Vec::new();
                    for l in listeners {
                        l.set_nonblocking(true).unwrap();
                        let l = tokio::net::TcpListener::from_std(l).unwrap();
                        tasks.push(tokio::spawn(async move {
                            loop {
                                let Ok((s, _)) = l.accept().await else {
                                    continue;
                                };
                                let _ = s.set_nodelay(true);
                                tokio::spawn(async move {
                                    let _ = http1::Builder::new()
                                        .serve_connection(
                                            hyper_util::rt::TokioIo::new(s),
                                            service_fn(hello),
                                        )
                                        .await;
                                });
                            }
                        }));
                    }
                    for t in tasks {
                        let _ = t.await;
                    }
                });
            });
        }
        "kinetio-raw" => {
            let listeners: Vec<_> = listeners
                .into_iter()
                .map(std::sync::Mutex::new)
                .map(Some)
                .collect();
            let listeners = std::sync::Mutex::new(listeners);
            std::thread::spawn(move || {
                kinetio::Builder::new().workers(workers).buffer_ring(1024, 4096).run(|i| {
                    let l = listeners.lock().unwrap()[i].take().unwrap().into_inner().unwrap();
                    async move {
                        let l = kinetio::net::TcpListener::from(l);
                        loop {
                            let Ok((s, _)) = l.accept().await else { continue };
                            let _ = s.set_nodelay(true);
                            kinetio::spawn(async move {
                                const REQ_LEN: usize = HTTP_REQ.len();
                                const RESP: &[u8] = b"HTTP/1.1 200 OK\r\ncontent-length: 13\r\ndate: Tue, 15 Dec 2026 06:00:00 GMT\r\n\r\nHello, World!";
                                let mut rs = s.recv_stream().unwrap();
                                // Not an HTTP parser: the load generator sends one
                                // fixed request at a time, so count its bytes.
                                let mut pending = 0;
                                while let Some(Ok(b)) = rs.next().await {
                                    pending += b.len();
                                    drop(b);
                                    while pending >= REQ_LEN {
                                        pending -= REQ_LEN;
                                        if s.write_all(RESP).await.0.is_err() {
                                            return;
                                        }
                                    }
                                }
                            });
                        }
                    }
                }).unwrap();
            });
        }
        "monoio" => {
            // One pinned thread per core, each with its own runtime and
            // SO_REUSEPORT listener, served through Monoio's poll-io
            // compatibility layer (its documented way to run hyper).
            for (i, l) in listeners.into_iter().enumerate() {
                let cpu = cpus[i];
                std::thread::spawn(move || {
                    let _ = kinetio::sys::pin_to_cpu(cpu);
                    let mut rt = monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
                        .enable_timer()
                        .build()
                        .unwrap();
                    rt.block_on(async move {
                        let l = monoio::net::TcpListener::from_std(l).unwrap();
                        loop {
                            let Ok((s, _)) = l.accept().await else {
                                continue;
                            };
                            let _ = s.set_nodelay(true);
                            let Ok(s) = monoio::io::IntoPollIo::into_poll_io(s) else {
                                continue;
                            };
                            monoio::spawn(async move {
                                let _ = http1::Builder::new()
                                    .serve_connection(
                                        monoio_compat::hyper::MonoioIo::new(s),
                                        service_fn(hello),
                                    )
                                    .await;
                            });
                        }
                    });
                });
            }
        }
        other => panic!("unknown hyper runtime {other}"),
    }
    std::thread::sleep(Duration::from_millis(50));
    println!("{addr}");
    std::io::stdout().flush().unwrap();
    let mut sink = Vec::new();
    let _ = std::io::stdin().read_to_end(&mut sink);
    if STATS.load(std::sync::atomic::Ordering::Relaxed) {
        use std::sync::atomic::Ordering::Relaxed;
        for i in 0..workers {
            eprintln!(
                "{kind} core {i}: {} connections, {} requests",
                CORE_CONNS[i].load(Relaxed),
                CORE_REQS[i].load(Relaxed)
            );
        }
    }
    // The server threads never return; leaving ends the process.
    std::process::exit(0);
}

pub fn bench_http(quick: bool) {
    let dur = Duration::from_secs(if quick { 3 } else { 10 });
    let workers: usize = std::env::var("WORKERS")
        .ok()
        .and_then(|w| w.parse().ok())
        .unwrap_or(1);
    // `ONLY=kinetio-ring` runs a single row.
    let only = std::env::var("ONLY").ok();
    let conns_list: Vec<usize> = match std::env::var("CONNS") {
        Ok(c) => c.split(',').map(|c| c.parse().unwrap()).collect(),
        Err(_) => vec![64, 1000],
    };
    for conns in conns_list {
        println!("\n## HTTP/1.1 keep-alive with hyper: {conns} connections, server process on {workers} core(s)\n");
        println!("| server | requests/s | p50 | p99 | server CPU/request | in kernel | server RSS/connection | server peak RSS | clients busy | slowest tenth | errors |");
        println!("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|");
        for (rt, name) in [
            ("hyper-kinetio", "hyper on kinetio"),
            ("hyper-kinetio-ring", "hyper on kinetio (RingStream)"),
            ("hyper-kinetio-raw", "kinetio without hyper"),
            ("hyper-tachyon", "tachyon on kinetio"),
            ("hyper-tokio", "hyper on tokio"),
            ("hyper-monoio", "hyper on monoio"),
        ] {
            if only.as_deref().is_some_and(|o| !rt.ends_with(o)) {
                continue;
            }
            let r = run_one(rt, workers, conns, dur, Proto::Http);
            println!(
                "| {name} | {:.0} | {:.0} µs | {:.0} µs | {:.2} µs | {:.0}% | {:.1} KiB | {:.1} MiB | {:.0}% | {:.0}% | {} |",
                r.rps,
                r.p50.as_secs_f64() * 1e6,
                r.p99.as_secs_f64() * 1e6,
                r.cpu_per_req.as_secs_f64() * 1e6,
                r.kernel_share * 100.0,
                r.rss_per_conn_kb,
                r.peak_rss_mb,
                r.clients_busy * 100.0,
                r.slowest_tenth * 100.0,
                r.errors,
            );
        }
    }
}
