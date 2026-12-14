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

use super::load::{run_one, Proto, HTTP_BODY};
use super::reuseport_listener;

async fn hello(_: Request<Incoming>) -> Result<Response<Full<Bytes>>, Infallible> {
    Ok(Response::new(Full::new(Bytes::from_static(HTTP_BODY))))
}

/// Child process: serve hyper on `workers` cores until stdin closes.
pub fn serve(kind: &str, workers: usize) {
    let first = reuseport_listener("127.0.0.1:0".parse().unwrap());
    let addr = first.local_addr().unwrap();
    let mut listeners = vec![first];
    for _ in 1..workers {
        listeners.push(reuseport_listener(addr));
    }
    let cpus = kinetio::sys::allowed_cpus();
    match kind {
        "kinetio" => {
            let listeners: Vec<_> = listeners
                .into_iter()
                .map(std::sync::Mutex::new)
                .map(Some)
                .collect();
            let listeners = std::sync::Mutex::new(listeners);
            std::thread::spawn(move || {
                kinetio::Builder::new()
                    .workers(workers)
                    .run(|i| {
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
                                kinetio::spawn(async move {
                                    let _ = http1::Builder::new()
                                        .serve_connection(
                                            kinetio::io::PollStream::new(s),
                                            service_fn(hello),
                                        )
                                        .await;
                                });
                            }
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
                    tokio::runtime::Builder::new_multi_thread()
                        .worker_threads(workers)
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
        other => panic!("unknown hyper runtime {other}"),
    }
    std::thread::sleep(Duration::from_millis(50));
    println!("{addr}");
    std::io::stdout().flush().unwrap();
    let mut sink = Vec::new();
    let _ = std::io::stdin().read_to_end(&mut sink);
    // The server threads never return; leaving ends the process.
    std::process::exit(0);
}

pub fn bench_http(quick: bool) {
    let dur = Duration::from_secs(if quick { 3 } else { 10 });
    let workers: usize = std::env::var("WORKERS")
        .ok()
        .and_then(|w| w.parse().ok())
        .unwrap_or(1);
    let conns_list: Vec<usize> = match std::env::var("CONNS") {
        Ok(c) => c.split(',').map(|c| c.parse().unwrap()).collect(),
        Err(_) => vec![64, 1000],
    };
    for conns in conns_list {
        println!("\n## HTTP/1.1 keep-alive with hyper: {conns} connections, server process on {workers} core(s)\n");
        println!("| server | requests/s | p50 | p99 | server CPU/request | in kernel | server RSS/connection | server peak RSS | errors |");
        println!("|---|---:|---:|---:|---:|---:|---:|---:|---:|");
        for (rt, name) in [
            ("hyper-kinetio", "hyper on kinetio"),
            ("hyper-tokio", "hyper on tokio"),
        ] {
            let r = run_one(rt, workers, conns, dur, Proto::Http);
            println!(
                "| {name} | {:.0} | {:.0} µs | {:.0} µs | {:.2} µs | {:.0}% | {:.1} KiB | {:.1} MiB | {} |",
                r.rps,
                r.p50.as_secs_f64() * 1e6,
                r.p99.as_secs_f64() * 1e6,
                r.cpu_per_req.as_secs_f64() * 1e6,
                r.kernel_share * 100.0,
                r.rss_per_conn_kb,
                r.peak_rss_mb,
                r.errors,
            );
        }
    }
}
