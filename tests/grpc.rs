//! The gRPC example's service over HTTP/2, called with a hand-built gRPC
//! request through hyper's HTTP/2 client, all on kinetio.
#![cfg(feature = "hyper")]

#[allow(dead_code)]
#[path = "../examples/grpc_hello.rs"]
mod grpc_hello;

use grpc_hello::{Greeter, HelloReply, HelloRequest};
use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use kinetio::compat::HyperExecutor;
use kinetio::io::PollStream;
use kinetio::net::{TcpListener, TcpStream};
use prost::Message;

/// A gRPC message frame: uncompressed flag, big-endian length, payload.
fn frame(msg: &impl Message) -> Bytes {
    let body = msg.encode_to_vec();
    let mut out = Vec::with_capacity(5 + body.len());
    out.push(0);
    out.extend_from_slice(&(body.len() as u32).to_be_bytes());
    out.extend_from_slice(&body);
    out.into()
}

#[test]
fn grpc_unary_over_http2() {
    for driver in [kinetio::DriverKind::IoUring, kinetio::DriverKind::Epoll] {
        let rt = kinetio::Builder::new().driver(driver).build().unwrap();
        rt.block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let server = kinetio::spawn(async move {
                let (s, _) = listener.accept().await.unwrap();
                hyper::server::conn::http2::Builder::new(HyperExecutor)
                    .serve_connection(
                        PollStream::new(s),
                        hyper_util::service::TowerToHyperService::new(Greeter),
                    )
                    .await
                    .unwrap();
            });

            let s = TcpStream::connect(addr).await.unwrap();
            let (mut send, conn) =
                hyper::client::conn::http2::handshake(HyperExecutor, PollStream::new(s))
                    .await
                    .unwrap();
            let conn = kinetio::spawn(conn);

            // Several calls on one connection, some in flight together.
            let mut calls = Vec::new();
            for i in 0..8 {
                let req = http::Request::post(format!("http://{addr}/helloworld.Greeter/SayHello"))
                    .header("content-type", "application/grpc")
                    .header("te", "trailers")
                    .body(Full::new(frame(&HelloRequest {
                        name: format!("n{i}"),
                    })))
                    .unwrap();
                calls.push((i, send.send_request(req)));
            }
            for (i, call) in calls {
                let resp = call.await.unwrap();
                assert_eq!(resp.status(), 200);
                let body = resp.into_body().collect().await.unwrap();
                let status = body
                    .trailers()
                    .and_then(|t| t.get("grpc-status"))
                    .map(|v| v.to_str().unwrap().to_owned());
                assert_eq!(status.as_deref(), Some("0"));
                let bytes = body.to_bytes();
                assert_eq!(bytes[0], 0);
                let len = u32::from_be_bytes(bytes[1..5].try_into().unwrap()) as usize;
                let reply = HelloReply::decode(&bytes[5..5 + len]).unwrap();
                assert_eq!(reply.message, format!("Hello n{i}"));
            }

            // An unknown method is a gRPC error, not an HTTP one.
            let req = http::Request::post(format!("http://{addr}/helloworld.Greeter/Nope"))
                .header("content-type", "application/grpc")
                .body(Full::new(Bytes::new()))
                .unwrap();
            let resp = send.send_request(req).await.unwrap();
            assert_eq!(resp.headers()["grpc-status"], "12");
            // Read the (empty) body to the end. A response dropped unread
            // leaves its HTTP/2 stream open, which keeps the server's
            // connection alive (hyper does the same on Tokio).
            resp.into_body().collect().await.unwrap();

            drop(send);
            conn.await.unwrap().unwrap();
            server.await.unwrap();
        });
        assert_eq!(rt.stats().io_in_flight, 0);
    }
}
