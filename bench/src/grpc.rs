//! gRPC unary calls over HTTP/2 with tonic: the same service served by
//! kinetio (hyper's HTTP/2 connection over `io::PollStream`), by tonic's
//! own `transport::Server` on Tokio, and by the same hyper connection on
//! Tokio. The server runs on one pinned core; the load is tonic clients on
//! a Tokio runtime pinned to the other cores.

use std::convert::Infallible;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use kinetio::sys::{cpu_time, pin_to_cpu, RUSAGE_THREAD};
use tonic::body::Body;
use tonic::{Request, Response, Status};

use crate::allocs;

#[derive(Clone, PartialEq, prost::Message)]
pub struct HelloRequest {
    #[prost(string, tag = "1")]
    pub name: String,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct HelloReply {
    #[prost(string, tag = "1")]
    pub message: String,
}

type BoxFut<T> = Pin<Box<dyn Future<Output = T> + Send>>;

struct SayHello;

impl tonic::server::UnaryService<HelloRequest> for SayHello {
    type Response = HelloReply;
    type Future = BoxFut<Result<Response<HelloReply>, Status>>;

    fn call(&mut self, req: Request<HelloRequest>) -> Self::Future {
        Box::pin(async move {
            let mut message = String::with_capacity(6 + req.get_ref().name.len());
            message.push_str("Hello ");
            message.push_str(&req.get_ref().name);
            Ok(Response::new(HelloReply { message }))
        })
    }
}

/// What `tonic-build` generates for `helloworld.Greeter`, written out.
#[derive(Clone, Copy)]
pub struct Greeter;

impl tonic::server::NamedService for Greeter {
    const NAME: &'static str = "helloworld.Greeter";
}

impl<B> tower_service::Service<http::Request<B>> for Greeter
where
    B: http_body::Body + Send + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>> + Send + 'static,
{
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFut<Result<Self::Response, Infallible>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: http::Request<B>) -> Self::Future {
        match req.uri().path() {
            "/helloworld.Greeter/SayHello" => Box::pin(async move {
                let codec = tonic_prost::ProstCodec::<HelloReply, HelloRequest>::default();
                let mut grpc = tonic::server::Grpc::new(codec);
                Ok(grpc.unary(SayHello, req).await)
            }),
            _ => Box::pin(async { Ok(Status::unimplemented("").into_http()) }),
        }
    }
}

/// The same service on tachyon: its own HTTP/2, gRPC framing and protobuf
/// codec, on kinetio.
mod tachyon_greeter {
    use tachyon::grpc::{Call, GrpcService, Status};

    #[derive(tachyon::protobuf::Message, Default)]
    pub struct HelloRequest {
        #[proto(1)]
        pub name: String,
    }

    #[derive(tachyon::protobuf::Message, Default)]
    pub struct HelloReply {
        #[proto(1)]
        pub message: String,
    }

    pub struct Greeter;

    impl GrpcService for Greeter {
        const NAME: &'static str = "helloworld.Greeter";

        async fn call(&self, method: &str, call: Call<'_>) -> Result<(), Status> {
            match method {
                "SayHello" => {
                    call.unary(async |req: HelloRequest| {
                        let mut message = String::with_capacity(6 + req.name.len());
                        message.push_str("Hello ");
                        message.push_str(&req.name);
                        Ok(HelloReply { message })
                    })
                    .await
                }
                _ => Err(Status::unimplemented("")),
            }
        }
    }
}

#[derive(Clone, Copy)]
enum Server {
    Tachyon,
    Kinetio,
    KinetioEpoll,
    TonicTokio,
    HyperTokio,
}

impl Server {
    fn name(self) -> &'static str {
        match self {
            Server::Tachyon => "tachyon on kinetio (io_uring)",
            Server::Kinetio => "kinetio (io_uring) + hyper h2",
            Server::KinetioEpoll => "kinetio (epoll) + hyper h2",
            Server::TonicTokio => "tokio + tonic transport::Server",
            Server::HyperTokio => "tokio + hyper h2",
        }
    }
}

/// A kinetio runtime builder; `SPIN_US` overrides how long an idle core
/// polls before sleeping (`SPIN_US=0` for CPU figures free of polling).
fn kinetio_builder() -> kinetio::Builder {
    let b = kinetio::Builder::new();
    match std::env::var("SPIN_US").ok().and_then(|v| v.parse().ok()) {
        Some(us) => b.spin(Duration::from_micros(us)),
        None => b,
    }
}

/// Serve on this thread until `stop`; returns the thread's CPU time and
/// allocations.
fn serve(kind: Server, listener: std::net::TcpListener, stop: Arc<AtomicBool>) -> (Duration, u64) {
    listener.set_nonblocking(true).unwrap();
    let c0 = cpu_time(RUSAGE_THREAD);
    let a0 = allocs();
    match kind {
        Server::Tachyon => {
            let rt = kinetio_builder().build().unwrap();
            rt.block_on(async move {
                let shutdown = tachyon::Shutdown::new();
                let server = kinetio::spawn(tachyon::serve_on(
                    kinetio::net::TcpListener::from(listener),
                    tachyon::grpc::Routes::new().add_service(tachyon_greeter::Greeter),
                    tachyon::Config::default(),
                    Some(shutdown.clone()),
                ));
                while !stop.load(Ordering::Relaxed) {
                    kinetio::time::sleep(Duration::from_millis(20)).await;
                }
                shutdown.shutdown();
                let _ = server.await;
            });
        }
        Server::Kinetio | Server::KinetioEpoll => {
            let driver = match kind {
                Server::KinetioEpoll => kinetio::DriverKind::Epoll,
                _ => kinetio::DriverKind::IoUring,
            };
            let rt = kinetio_builder().driver(driver).build().unwrap();
            rt.block_on(async move {
                let l = kinetio::net::TcpListener::from(listener);
                let accept = kinetio::spawn(async move {
                    loop {
                        let Ok((s, _)) = l.accept().await else { break };
                        let _ = s.set_nodelay(true);
                        kinetio::spawn(async move {
                            let _ = hyper::server::conn::http2::Builder::new(
                                kinetio::compat::HyperExecutor,
                            )
                            .serve_connection(
                                kinetio::io::PollStream::new(s),
                                hyper_util::service::TowerToHyperService::new(Greeter),
                            )
                            .await;
                        });
                    }
                });
                while !stop.load(Ordering::Relaxed) {
                    kinetio::time::sleep(Duration::from_millis(20)).await;
                }
                accept.abort();
            });
        }
        Server::TonicTokio | Server::HyperTokio => {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let l = tokio::net::TcpListener::from_std(listener).unwrap();
                let shutdown = async move {
                    while !stop.load(Ordering::Relaxed) {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                };
                if let Server::TonicTokio = kind {
                    let incoming = tokio_stream_incoming(l);
                    tonic::transport::Server::builder()
                        .tcp_nodelay(true)
                        .add_service(Greeter)
                        .serve_with_incoming_shutdown(incoming, shutdown)
                        .await
                        .unwrap();
                } else {
                    let accept = tokio::spawn(async move {
                        loop {
                            let Ok((s, _)) = l.accept().await else { break };
                            let _ = s.set_nodelay(true);
                            tokio::spawn(async move {
                                let _ = hyper::server::conn::http2::Builder::new(
                                    hyper_util::rt::TokioExecutor::new(),
                                )
                                .serve_connection(
                                    hyper_util::rt::TokioIo::new(s),
                                    hyper_util::service::TowerToHyperService::new(Greeter),
                                )
                                .await;
                            });
                        }
                    });
                    shutdown.await;
                    accept.abort();
                }
            });
        }
    }
    (cpu_time(RUSAGE_THREAD) - c0, allocs() - a0)
}

/// A stream of accepted connections for tonic, without the tokio-stream
/// crate's wrapper.
fn tokio_stream_incoming(
    l: tokio::net::TcpListener,
) -> impl futures_core_stream::Stream<Item = std::io::Result<tokio::net::TcpStream>> {
    futures_core_stream::Unfold(l)
}

mod futures_core_stream {
    use std::pin::Pin;
    use std::task::{Context, Poll};
    pub use tokio_stream::Stream;

    pub struct Unfold(pub tokio::net::TcpListener);

    impl Stream for Unfold {
        type Item = std::io::Result<tokio::net::TcpStream>;
        fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            self.0.poll_accept(cx).map(|r| Some(r.map(|(s, _)| s)))
        }
    }
}

struct LoadResult {
    rps: f64,
    p50: Duration,
    p99: Duration,
    errors: u64,
}

/// tonic clients on a Tokio runtime pinned to CPUs 1.., `conns` HTTP/2
/// connections with `per_conn` requests in flight on each.
fn load(addr: std::net::SocketAddr, conns: usize, per_conn: usize, dur: Duration) -> LoadResult {
    let cpus = kinetio::sys::allowed_cpus();
    let client_cpus: Vec<usize> = cpus.iter().copied().skip(1).collect();
    let next = Arc::new(AtomicU64::new(0));
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(client_cpus.len().max(1))
        .on_thread_start(move || {
            let i = next.fetch_add(1, Ordering::Relaxed) as usize;
            if !client_cpus.is_empty() {
                let _ = pin_to_cpu(client_cpus[i % client_cpus.len()]);
            }
        })
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async move {
        let mut tasks = Vec::new();
        let start = Instant::now();
        let warm = Duration::from_millis(300);
        for _ in 0..conns {
            let ch = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
                .unwrap()
                .tcp_nodelay(true)
                .connect()
                .await
                .unwrap();
            for _ in 0..per_conn {
                let ch = ch.clone();
                tasks.push(tokio::spawn(async move {
                    let mut grpc = tonic::client::Grpc::new(ch);
                    let path = http::uri::PathAndQuery::from_static("/helloworld.Greeter/SayHello");
                    let mut lat = Vec::with_capacity(1 << 16);
                    let mut errors = 0u64;
                    loop {
                        let now = Instant::now();
                        if now - start > warm + dur {
                            break;
                        }
                        if grpc.ready().await.is_err() {
                            errors += 1;
                            continue;
                        }
                        let codec = tonic_prost::ProstCodec::<HelloRequest, HelloReply>::default();
                        let r = grpc
                            .unary(
                                Request::new(HelloRequest {
                                    name: "kinetio".into(),
                                }),
                                path.clone(),
                                codec,
                            )
                            .await;
                        match r {
                            Ok(resp) => {
                                debug_assert_eq!(resp.get_ref().message, "Hello kinetio");
                                if now - start >= warm {
                                    lat.push(now.elapsed());
                                }
                            }
                            Err(_) => errors += 1,
                        }
                    }
                    (lat, errors)
                }));
            }
        }
        let mut lat = Vec::new();
        let mut errors = 0;
        for t in tasks {
            let (l, e) = t.await.unwrap();
            lat.extend(l);
            errors += e;
        }
        lat.sort_unstable();
        let pct = |p: f64| {
            lat.get(((lat.len() as f64 * p) as usize).min(lat.len().saturating_sub(1)))
                .copied()
                .unwrap_or_default()
        };
        LoadResult {
            rps: lat.len() as f64 / dur.as_secs_f64(),
            p50: pct(0.50),
            p99: pct(0.99),
            errors,
        }
    })
}

pub fn bench_grpc(quick: bool) {
    let dur = Duration::from_secs(if quick { 3 } else { 10 });
    let conns: usize = std::env::var("CONNS")
        .ok()
        .and_then(|c| c.parse().ok())
        .unwrap_or(4);
    let per_conn: usize = std::env::var("STREAMS")
        .ok()
        .and_then(|c| c.parse().ok())
        .unwrap_or(16);
    println!(
        "\n## gRPC unary SayHello (tonic, HTTP/2): {conns} connections x {per_conn} in flight, server on 1 pinned core\n"
    );
    println!(
        "| server | requests/s | p50 | p99 | server CPU/request | server allocs/request | errors |"
    );
    println!("|---|---:|---:|---:|---:|---:|---:|");
    for kind in [
        Server::Tachyon,
        Server::Kinetio,
        Server::KinetioEpoll,
        Server::TonicTokio,
        Server::HyperTokio,
    ] {
        if let Ok(only) = std::env::var("ONLY") {
            if !kind.name().contains(only.as_str()) {
                continue;
            }
        }
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let s2 = stop.clone();
        let server = std::thread::spawn(move || {
            let _ = pin_to_cpu(kinetio::sys::allowed_cpus()[0]);
            serve(kind, listener, s2)
        });
        // Count only requests inside the timed window.
        let r = load(addr, conns, per_conn, dur);
        stop.store(true, Ordering::Relaxed);
        let (cpu, allocs) = server.join().unwrap();
        // Server CPU covers warm-up too; approximate requests served by
        // scaling the measured rate over the whole run.
        let served = r.rps * (dur.as_secs_f64() + 0.3);
        println!(
            "| {} | {:.0} | {:.0} µs | {:.0} µs | {:.2} µs | {:.1} | {} |",
            kind.name(),
            r.rps,
            r.p50.as_secs_f64() * 1e6,
            r.p99.as_secs_f64() * 1e6,
            cpu.as_secs_f64() * 1e6 / served,
            allocs as f64 / served,
            r.errors
        );
    }
}
