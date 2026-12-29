//! The readiness backend, selected explicitly so these run even where
//! io_uring works: epoll on Linux, kqueue on macOS. On Windows they run on
//! the I/O completion port backend. (CI also runs the whole suite with
//! `KINETIO_DRIVER=epoll` on Linux.)

mod common;

use std::time::{Duration, Instant};

use kinetio::net::{TcpListener, TcpStream};
use kinetio::time::{sleep, timeout};
use kinetio::{spawn, Builder, Runtime};

fn rt() -> Runtime {
    let (kind, name) = common::fallback();
    let rt = Builder::new().driver(kind).build().unwrap();
    assert_eq!(rt.stats().driver, name);
    assert_eq!(rt.stats().ring_fd, -1);
    rt
}

#[test]
fn bulk_transfer_waits_for_writable() {
    // 16 MiB is far beyond the socket buffers, so writes hit EAGAIN and must
    // be resumed by EPOLLOUT while the reader drains.
    const TOTAL: usize = 16 << 20;
    let rt = rt();
    rt.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let writer = spawn(async move {
            let (s, _) = listener.accept().await.unwrap();
            let chunk: Vec<u8> = (0..TOTAL).map(|i| i as u8).collect();
            let (r, _) = s.write_all(chunk).await;
            r.unwrap();
        });
        let c = TcpStream::connect(addr).await.unwrap();
        let mut got = 0usize;
        let mut buf = Vec::with_capacity(64 << 10);
        loop {
            let (r, b) = c.read(buf).await;
            let n = r.unwrap();
            if n == 0 {
                break;
            }
            for (i, &byte) in b.iter().enumerate() {
                assert_eq!(byte, (got + i) as u8);
            }
            got += n;
            buf = b;
            buf.clear();
            if got % (1 << 20) < n {
                // Let the writer fill the buffer and block now and then.
                sleep(Duration::from_millis(1)).await;
            }
        }
        assert_eq!(got, TOTAL);
        writer.await.unwrap();
    });
    assert_eq!(rt.stats().io_in_flight, 0);
}

#[test]
fn many_connections_echo() {
    let rt = rt();
    rt.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        spawn(async move {
            loop {
                let Ok((s, _)) = listener.accept().await else {
                    return;
                };
                spawn(async move {
                    let mut buf = Vec::with_capacity(256);
                    loop {
                        let (r, b) = s.read(buf).await;
                        if r.unwrap_or(0) == 0 {
                            return;
                        }
                        let (r, b) = s.write_all(b).await;
                        if r.is_err() {
                            return;
                        }
                        buf = b;
                        buf.clear();
                    }
                });
            }
        });
        let clients: Vec<_> = (0..64u32)
            .map(|id| {
                spawn(async move {
                    let c = TcpStream::connect(addr).await.unwrap();
                    for i in 0..50u32 {
                        let msg = format!("{id}:{i}").into_bytes();
                        let (r, msg) = c.write_all(msg).await;
                        r.unwrap();
                        let mut got = Vec::with_capacity(32);
                        while got.len() < msg.len() {
                            let (r, g) = c.read(got).await;
                            assert!(r.unwrap() > 0);
                            got = g;
                        }
                        assert_eq!(got, msg);
                    }
                })
            })
            .collect();
        for c in clients {
            c.await.unwrap();
        }
    });
}

#[test]
fn cancelled_ops_unlink_cleanly() {
    let rt = rt();
    rt.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        for _ in 0..20 {
            assert!(timeout(Duration::from_millis(1), listener.accept())
                .await
                .is_err());
        }
        let addr = listener.local_addr().unwrap();
        let c = spawn(async move { TcpStream::connect(addr).await.unwrap() });
        let (s, _) = listener.accept().await.unwrap();
        let client = c.await.unwrap();
        for _ in 0..20 {
            assert!(
                timeout(Duration::from_millis(1), s.read(Vec::with_capacity(8)))
                    .await
                    .is_err()
            );
        }
        let (r, _) = client.write_all(b"ok".to_vec()).await;
        r.unwrap();
        let (r, b) = s.read(Vec::with_capacity(8)).await;
        assert_eq!(r.unwrap(), 2);
        assert_eq!(b, b"ok");
    });
    assert_eq!(rt.stats().io_in_flight, 0);
}

#[test]
fn connect_refused() {
    let rt = rt();
    rt.block_on(async {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = l.local_addr().unwrap();
        drop(l);
        let err = TcpStream::connect(addr).await.err().unwrap();
        assert_eq!(err.kind(), std::io::ErrorKind::ConnectionRefused);
    });
}

#[test]
fn idle_sleeps_and_wakes_from_other_threads() {
    let rt = rt();
    let cpu0 = kinetio::sys::cpu_time(kinetio::sys::RUSAGE_THREAD);
    rt.block_on(sleep(Duration::from_millis(100)));
    let used = kinetio::sys::cpu_time(kinetio::sys::RUSAGE_THREAD) - cpu0;
    assert!(
        used < Duration::from_millis(20),
        "idle epoll core used {used:?}"
    );
    rt.block_on(async {
        let start = Instant::now();
        kinetio::spawn_blocking(|| std::thread::sleep(Duration::from_millis(20))).await;
        assert!(start.elapsed() < Duration::from_secs(2));
    });
}

#[test]
fn multi_core_on_epoll() {
    let out = Builder::new()
        .driver(common::fallback().0)
        .workers(2)
        .run(|core| async move {
            sleep(Duration::from_millis(5)).await;
            core
        })
        .unwrap();
    assert_eq!(out, vec![0, 1]);
}

#[test]
fn connect_from_a_port() {
    let rt = rt();
    rt.block_on(connect_from_a_chosen_port());
}

/// `connect_from` binds the port asked for, the server sees it, and a
/// port another socket holds is refused rather than shared.
async fn connect_from_a_chosen_port() {
    use std::net::SocketAddr;
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    // A free port to bind: one the system just gave out and took back.
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let local: SocketAddr = ([127, 0, 0, 1], port).into();
    let accept = spawn(async move { listener.accept().await.unwrap() });
    let c = TcpStream::connect_from(addr, local).await.unwrap();
    assert_eq!(c.local_addr().unwrap(), local);
    let (_s, peer) = accept.await.unwrap();
    assert_eq!(peer, local);
    // The port is taken now, by this connection and by a listener.
    let held = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let busy = held.local_addr().unwrap();
    let err = TcpStream::connect_from(addr, busy).await.err().unwrap();
    assert!(
        matches!(
            err.kind(),
            std::io::ErrorKind::AddrInUse | std::io::ErrorKind::AddrNotAvailable
        ),
        "{err:?}"
    );
    // Families must match.
    let v6: SocketAddr = (std::net::Ipv6Addr::LOCALHOST, 0).into();
    let err = TcpStream::connect_from(addr, v6).await.err().unwrap();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
    drop(c);
}

/// Open a connection and send a byte each way, waiting for each, so that the
/// core has to be told when the sockets are ready.
async fn talk() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let accept = spawn(async move { listener.accept().await.unwrap().0 });
    let client = TcpStream::connect(addr).await.unwrap();
    let server = std::rc::Rc::new(accept.await.unwrap());
    let echo = server.clone();
    let echo = spawn(async move {
        let (r, buf) = echo.read(Vec::with_capacity(1)).await;
        assert_eq!(r.unwrap(), 1);
        echo.write_all(buf).await.0.unwrap();
    });
    sleep(Duration::from_millis(1)).await;
    client.write_all(b"x".to_vec()).await.0.unwrap();
    let (r, _) = client.read(Vec::with_capacity(1)).await;
    assert_eq!(r.unwrap(), 1);
    echo.await.unwrap();
    let server = std::rc::Rc::into_inner(server).unwrap();
    (server, client)
}

/// A core watches each socket once, and must notice when the socket is gone:
/// the system gives its number to the next one. It used to miss that for
/// sockets closed out of its sight, and then waited for ever for the next.
#[test]
fn sockets_closed_out_of_sight_are_forgotten() {
    type Close = fn(TcpStream);
    let ways: [(&str, Close); 3] = [
        ("outside a runtime", |s| drop(s)),
        ("on another thread", |s| {
            std::thread::spawn(move || drop(s)).join().unwrap();
        }),
        ("on another runtime", |s| {
            let other = rt();
            other.block_on(async move { drop(s) });
        }),
    ];
    for (place, close) in ways {
        let rt = rt();
        for round in 0..3 {
            let sockets = rt.block_on(timeout(Duration::from_secs(5), talk()));
            let Ok((server, client)) = sockets else {
                panic!("round {round}, sockets closed {place}: a socket is never ready");
            };
            close(server);
            close(client);
        }
    }
}
