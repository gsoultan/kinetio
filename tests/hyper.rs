//! hyper and Tokio-trait interop on kinetio sockets.

use std::convert::Infallible;
use std::io::{Read, Write};

use http_body_util::{BodyExt, Full};
use hyper::body::{Bytes, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use kinetio::io::PollStream;
#[cfg(unix)]
use kinetio::net::UnixStream;
use kinetio::net::{TcpListener, TcpStream};

async fn echo(req: Request<Incoming>) -> Result<Response<Full<Bytes>>, Infallible> {
    let path = req.uri().path().to_string();
    let body = req.into_body().collect().await.unwrap().to_bytes();
    let reply = format!("{path}:{}", body.len());
    Ok(Response::new(Full::new(Bytes::from(reply))))
}

#[test]
fn hyper_server_keep_alive_and_bodies() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop = done.clone();
    let server = std::thread::spawn(move || {
        kinetio::block_on(async move {
            let listener = TcpListener::from(listener);
            kinetio::spawn(async move {
                loop {
                    let (s, _) = listener.accept().await.unwrap();
                    let conn = http1::Builder::new()
                        .serve_connection(PollStream::new(s), service_fn(echo));
                    kinetio::spawn(conn);
                }
            });
            while !stop.load(std::sync::atomic::Ordering::Acquire) {
                kinetio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
    });
    for _ in 0..2 {
        let mut c = std::net::TcpStream::connect(addr).unwrap();
        for i in 0..20 {
            // A large body crosses the adapter's 16 KiB buffer.
            let body = vec![b'x'; i * 4000];
            let req = format!(
                "POST /p{i} HTTP/1.1\r\nHost: t\r\nContent-Length: {}\r\n\r\n",
                body.len()
            );
            c.write_all(req.as_bytes()).unwrap();
            c.write_all(&body).unwrap();
            let want = format!("/p{i}:{}", body.len());
            let mut got = Vec::new();
            let mut buf = [0u8; 4096];
            while !got.ends_with(want.as_bytes()) {
                let n = c.read(&mut buf).unwrap();
                assert!(n > 0, "connection closed early");
                got.extend_from_slice(&buf[..n]);
            }
            let text = String::from_utf8(got).unwrap();
            assert!(text.starts_with("HTTP/1.1 200 OK"), "{text}");
        }
    }
    done.store(true, std::sync::atomic::Ordering::Release);
    server.join().unwrap();
}

#[cfg(unix)]
#[test]
fn tokio_traits_copy_through_a_unix_pair() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    kinetio::block_on(async {
        let (a, b) = UnixStream::pair().unwrap();
        let mut a = PollStream::new(a);
        let mut b = PollStream::new(b);
        let data: Vec<u8> = (0..100_000u32).map(|i| (i % 251) as u8).collect();
        let d2 = data.clone();
        let writer = kinetio::spawn(async move {
            a.write_all(&d2).await.unwrap();
            a.shutdown().await.unwrap();
        });
        let mut got = Vec::new();
        b.read_to_end(&mut got).await.unwrap();
        writer.await.unwrap();
        assert_eq!(got, data);
    });
}

#[test]
fn poll_stream_tcp_echo() {
    kinetio::block_on(async {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = l.local_addr().unwrap();
        kinetio::spawn(async move {
            let (s, _) = l.accept().await.unwrap();
            let mut s = PollStream::new(s);
            let mut buf = [0u8; 100];
            loop {
                let n = s.read(&mut buf).await.unwrap();
                if n == 0 {
                    break;
                }
                s.write_all(&buf[..n]).await.unwrap();
            }
        });
        let mut c = PollStream::new(TcpStream::connect(addr).await.unwrap());
        for i in 0..100u32 {
            let msg = i.to_le_bytes();
            c.write_all(&msg).await.unwrap();
            let mut back = [0u8; 4];
            let mut got = 0;
            while got < 4 {
                got += c.read(&mut back[got..]).await.unwrap();
            }
            assert_eq!(back, msg);
        }
    });
}
