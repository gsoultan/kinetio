//! A gRPC (HTTP/2) server on kinetio with tonic, one listener per core.
//!
//! tonic's own `transport::Server` is built on Tokio, so this serves the
//! gRPC service with hyper's HTTP/2 connection directly: the same codec and
//! service code tonic generates, with kinetio doing the I/O and spawning.
//! The service is written out by hand here (what `tonic-build` would
//! generate for `helloworld.proto`) so the example needs no `protoc`.
//!
//! cargo run --release --example grpc_hello --features hyper
//! grpcurl -plaintext -d '{"name":"you"}' -import-path . -proto helloworld.proto \
//!     127.0.0.1:50051 helloworld.Greeter/SayHello

use std::convert::Infallible;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use hyper::server::conn::http2;
use hyper_util::service::TowerToHyperService;
use kinetio::compat::HyperExecutor;
use kinetio::io::PollStream;
use kinetio::net::TcpListener;
use tonic::body::Body;
use tonic::{Request, Response, Status};

/// `message HelloRequest { string name = 1; }`
#[derive(Clone, PartialEq, prost::Message)]
pub struct HelloRequest {
    #[prost(string, tag = "1")]
    pub name: String,
}

/// `message HelloReply { string message = 1; }`
#[derive(Clone, PartialEq, prost::Message)]
pub struct HelloReply {
    #[prost(string, tag = "1")]
    pub message: String,
}

/// The handler: `rpc SayHello (HelloRequest) returns (HelloReply);`
async fn say_hello(req: Request<HelloRequest>) -> Result<Response<HelloReply>, Status> {
    let mut message = String::with_capacity(6 + req.get_ref().name.len());
    message.push_str("Hello ");
    message.push_str(&req.get_ref().name);
    Ok(Response::new(HelloReply { message }))
}

/// Routes `/helloworld.Greeter/*` to the handlers, as generated code does.
#[derive(Clone, Copy)]
pub struct Greeter;

struct SayHello;

impl tonic::server::UnaryService<HelloRequest> for SayHello {
    type Response = HelloReply;
    type Future = Pin<Box<dyn Future<Output = Result<Response<HelloReply>, Status>>>>;

    fn call(&mut self, req: Request<HelloRequest>) -> Self::Future {
        Box::pin(say_hello(req))
    }
}

impl<B> tower_service::Service<http::Request<B>> for Greeter
where
    B: http_body::Body + Send + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>> + Send + 'static,
{
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Infallible>>>>;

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
            _ => Box::pin(async { Ok(Status::unimplemented("no such method").into_http()) }),
        }
    }
}

fn main() {
    let addr = std::env::var("ADDR").unwrap_or_else(|_| "127.0.0.1:50051".into());
    let workers = std::env::var("WORKERS")
        .ok()
        .and_then(|w| w.parse().ok())
        .unwrap_or(1);
    println!("gRPC listening on {addr} with {workers} core(s)");
    kinetio::Builder::new()
        .workers(workers)
        .run(|_| {
            let addr = addr.clone();
            async move {
                let listener = TcpListener::bind_reuseport(addr.as_str()).unwrap();
                loop {
                    let Ok((stream, _)) = listener.accept().await else {
                        continue;
                    };
                    let _ = stream.set_nodelay(true);
                    kinetio::spawn(async move {
                        let _ = http2::Builder::new(HyperExecutor)
                            .serve_connection(
                                PollStream::new(stream),
                                TowerToHyperService::new(Greeter),
                            )
                            .await;
                    });
                }
            }
        })
        .unwrap();
}
