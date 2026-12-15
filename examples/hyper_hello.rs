//! A hyper HTTP/1.1 server on kinetio, one listener per core.
//!
//! cargo run --release --example hyper_hello --features hyper
//! curl http://127.0.0.1:3000/

use std::convert::Infallible;

use http_body_util::Full;
use hyper::body::{Bytes, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use kinetio::io::PollStream;
use kinetio::net::TcpListener;

async fn hello(_: Request<Incoming>) -> Result<Response<Full<Bytes>>, Infallible> {
    Ok(Response::new(Full::new(Bytes::from_static(
        b"Hello from kinetio\n",
    ))))
}

fn main() {
    let addr = std::env::var("ADDR").unwrap_or_else(|_| "127.0.0.1:3000".into());
    let workers = std::env::var("WORKERS")
        .ok()
        .and_then(|w| w.parse().ok())
        .unwrap_or(1);
    println!("listening on http://{addr} with {workers} core(s)");
    kinetio::Builder::new()
        .workers(workers)
        .run(|_| {
            let addr = addr.clone();
            async move {
                let listener = TcpListener::bind_reuseport(addr.as_str()).unwrap();
                loop {
                    let (stream, _) = match listener.accept().await {
                        Ok(s) => s,
                        Err(_) => continue,
                    };
                    let _ = stream.set_nodelay(true);
                    kinetio::spawn(async move {
                        let io = PollStream::new(stream);
                        let _ = http1::Builder::new()
                            .serve_connection(io, service_fn(hello))
                            .await;
                    });
                }
            }
        })
        .unwrap();
}
