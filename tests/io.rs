mod common;

use std::time::Duration;

use kinetio::fs::{self, File, OpenOptions};
use kinetio::net::UdpSocket;
#[cfg(unix)]
use kinetio::net::{UnixListener, UnixStream};
use kinetio::spawn;

fn tmp(name: &str) -> std::path::PathBuf {
    let p = std::env::temp_dir().join(format!("kinetio-{}-{name}", std::process::id()));
    let _ = std::fs::remove_file(&p);
    p
}

#[test]
fn udp_send_to_and_recv_from() {
    kinetio::block_on(async {
        let a = UdpSocket::bind("127.0.0.1:0").unwrap();
        let b = UdpSocket::bind("127.0.0.1:0").unwrap();
        let b_addr = b.local_addr().unwrap();
        let a_addr = a.local_addr().unwrap();
        let (r, _) = a.send_to(b"ping".to_vec(), b_addr).await;
        assert_eq!(r.unwrap(), 4);
        let (r, buf) = b.recv_from(Vec::with_capacity(64)).await;
        let (n, from) = r.unwrap();
        assert_eq!(n, 4);
        assert_eq!(from, a_addr);
        assert_eq!(&buf[..], b"ping");
    });
}

#[test]
fn udp_connected_and_many_datagrams() {
    kinetio::block_on(async {
        let a = UdpSocket::bind("127.0.0.1:0").unwrap();
        let b = UdpSocket::bind("127.0.0.1:0").unwrap();
        a.connect(b.local_addr().unwrap()).unwrap();
        b.connect(a.local_addr().unwrap()).unwrap();
        let reader = spawn(async move {
            let mut total = 0;
            for i in 0..100u8 {
                let (r, buf) = b.recv(Vec::with_capacity(16)).await;
                assert_eq!(r.unwrap(), 3);
                assert_eq!(buf, vec![i, i, i]);
                total += 1;
            }
            total
        });
        for i in 0..100u8 {
            let (r, _) = a.send(vec![i, i, i]).await;
            r.unwrap();
            if i % 16 == 0 {
                kinetio::yield_now().await;
            }
        }
        assert_eq!(reader.await.unwrap(), 100);
    });
}

#[test]
fn udp_ipv6() {
    kinetio::block_on(async {
        let Ok(a) = UdpSocket::bind("[::1]:0") else {
            return; // No IPv6 here.
        };
        let b = UdpSocket::bind("[::1]:0").unwrap();
        let (r, _) = a.send_to(&b"v6"[..], b.local_addr().unwrap()).await;
        r.unwrap();
        let (r, buf) = b.recv_from(Vec::with_capacity(8)).await;
        assert_eq!(r.unwrap().1, a.local_addr().unwrap());
        assert_eq!(&buf[..], b"v6");
    });
}

#[cfg(unix)]
#[test]
fn unix_listener_echo() {
    let path = tmp("echo.sock");
    let p2 = path.clone();
    kinetio::block_on(async move {
        let listener = UnixListener::bind(&p2).unwrap();
        assert_eq!(
            listener.local_path().unwrap().as_deref(),
            Some(p2.as_path())
        );
        spawn(async move {
            let s = listener.accept().await.unwrap();
            loop {
                let (r, buf) = s.read(Vec::with_capacity(64)).await;
                if r.unwrap() == 0 {
                    break;
                }
                let (r, _) = s.write_all(buf).await;
                r.unwrap();
            }
        });
        let c = UnixStream::connect(&p2).await.unwrap();
        for i in 0..50u32 {
            let msg = format!("hello {i}");
            let (r, _) = c.write_all(msg.clone().into_bytes()).await;
            r.unwrap();
            let (r, buf) = c.read(Vec::with_capacity(64)).await;
            assert_eq!(r.unwrap(), msg.len());
            assert_eq!(buf, msg.as_bytes());
        }
        c.shutdown(std::net::Shutdown::Write).unwrap();
    });
    let _ = std::fs::remove_file(path);
}

#[cfg(unix)]
#[test]
fn unix_pair_and_connect_missing() {
    kinetio::block_on(async {
        let (a, b) = UnixStream::pair().unwrap();
        let (r, _) = a.write_all(&b"pair"[..]).await;
        r.unwrap();
        let (r, buf) = b.read(Vec::with_capacity(8)).await;
        assert_eq!(r.unwrap(), 4);
        assert_eq!(&buf[..], b"pair");
        let missing = tmp("missing.sock");
        assert!(UnixStream::connect(&missing).await.is_err());
    });
}

#[test]
fn file_write_read_sync() {
    let path = tmp("file.bin");
    let p2 = path.clone();
    kinetio::block_on(async move {
        let f = File::create(&p2).await.unwrap();
        let data: Vec<u8> = (0..100_000u32).map(|i| i as u8).collect();
        let (r, data) = f.write_all_at(data, 0).await;
        r.unwrap();
        let (r, _) = f.write_at(&b"XYZ"[..], 10).await;
        assert_eq!(r.unwrap(), 3);
        f.sync_all().await.unwrap();
        f.sync_data().await.unwrap();
        drop(f);

        let f = File::open(&p2).await.unwrap();
        let (r, buf) = f.read_at(Vec::with_capacity(16), 8).await;
        assert_eq!(r.unwrap(), 16);
        assert_eq!(&buf[..2], &data[8..10]);
        assert_eq!(&buf[2..5], b"XYZ");
        let (r, _) = f.read_at(Vec::with_capacity(16), 1 << 30).await;
        assert_eq!(r.unwrap(), 0);

        let all = fs::read(&p2).await.unwrap();
        assert_eq!(all.len(), data.len());
        assert_eq!(&all[13..], &data[13..]);
    });
    let _ = std::fs::remove_file(path);
}

#[test]
fn file_open_errors() {
    let path = tmp("exists.txt");
    let p2 = path.clone();
    kinetio::block_on(async move {
        let e = File::open(tmp("does-not-exist")).await.err().unwrap();
        assert_eq!(e.kind(), std::io::ErrorKind::NotFound);
        fs::write(&p2, b"x".to_vec()).await.unwrap();
        let e = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&p2)
            .await
            .err()
            .unwrap();
        assert_eq!(e.kind(), std::io::ErrorKind::AlreadyExists);
        let f = OpenOptions::new().append(true).open(&p2).await.unwrap();
        let (r, _) = f.write_at(&b"yz"[..], 0).await;
        r.unwrap();
        drop(f);
        kinetio::time::sleep(Duration::from_millis(1)).await;
        assert_eq!(fs::read(&p2).await.unwrap(), b"xyz");
    });
    let _ = std::fs::remove_file(path);
}

#[test]
fn tcp_connect_from_a_port() {
    use kinetio::net::{TcpListener, TcpStream};
    kinetio::block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let local: std::net::SocketAddr = ([127, 0, 0, 1], port).into();
        let accept = spawn(async move { listener.accept().await.unwrap() });
        let c = TcpStream::connect_from(addr, local).await.unwrap();
        let (_s, peer) = accept.await.unwrap();
        assert_eq!(peer, local);
        assert_eq!(c.local_addr().unwrap(), local);
    });
}

/// Closing a socket is queued like any other request. The queue must reach
/// the kernel when the runtime ends, also when nothing else is in flight,
/// or the socket stays open for the rest of the process.
#[test]
fn sockets_dropped_last_are_closed_when_the_runtime_ends() {
    for kind in [
        kinetio::DriverKind::Auto,
        #[cfg(target_os = "linux")]
        kinetio::DriverKind::Epoll,
    ] {
        let Ok(rt) = kinetio::Builder::new().driver(kind).build() else {
            continue; // not on this system
        };
        let addr = rt.block_on(async {
            let l = kinetio::net::TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap()
        });
        drop(rt);
        assert!(
            std::net::TcpStream::connect(addr).is_err(),
            "still listening ({kind:?})"
        );
    }
}

/// A connection accepted by the kernel for an `accept` that is dropped
/// before it is looked at again (the other branch of a `select!` won, or the
/// task was aborted) is closed, not left open with nobody to serve it.
#[test]
fn a_connection_nobody_took_is_closed() {
    use std::future::Future;
    use std::io::Read;
    for (kind, name) in common::drivers() {
        let rt = kinetio::Builder::new().driver(kind).build().unwrap();
        let mut client = rt.block_on(async {
            let listener = kinetio::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let mut accept = Box::pin(listener.accept());
            std::future::poll_fn(|cx| {
                assert!(accept.as_mut().poll(cx).is_pending());
                std::task::Poll::Ready(())
            })
            .await;
            let client = std::net::TcpStream::connect(addr).unwrap();
            // The accept completes while this task waits for something else.
            kinetio::time::sleep(std::time::Duration::from_millis(20)).await;
            drop(accept);
            kinetio::time::sleep(std::time::Duration::from_millis(20)).await;
            client
        });
        client
            .set_read_timeout(Some(std::time::Duration::from_millis(500)))
            .unwrap();
        match client.read(&mut [0u8; 1]) {
            Ok(0) => {}
            Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => {}
            r => panic!("{name}: the connection is still open: {r:?}"),
        }
    }
}

/// The same for a file whose `open` is dropped after it completed.
#[cfg(target_os = "linux")]
#[test]
fn a_file_nobody_took_is_closed() {
    use std::future::Future;
    let path = tmp("nobody-took");
    std::fs::write(&path, b"x").unwrap();
    let open_here = || {
        std::fs::read_dir("/proc/self/fd")
            .unwrap()
            .filter_map(|e| std::fs::read_link(e.ok()?.path()).ok())
            .filter(|target| *target == path)
            .count()
    };
    for (kind, name) in common::drivers() {
        let rt = kinetio::Builder::new().driver(kind).build().unwrap();
        rt.block_on(async {
            let mut open = Box::pin(kinetio::fs::File::open(&path));
            let ready = std::future::poll_fn(|cx| {
                std::task::Poll::Ready(open.as_mut().poll(cx).is_ready())
            })
            .await;
            if !ready {
                kinetio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            drop(open);
            kinetio::time::sleep(std::time::Duration::from_millis(20)).await;
        });
        assert_eq!(open_here(), 0, "{name}: the file is still open");
    }
    let _ = std::fs::remove_file(&path);
}

/// A registered buffer is known to one ring only. On other runtimes it is
/// memory like any other, rather than the wrong buffer.
#[test]
fn a_fixed_buffer_works_on_another_runtime() {
    use kinetio::buf::FixedBuf;
    use kinetio::net::{TcpListener, TcpStream};
    let build = || {
        kinetio::Builder::new()
            .fixed_buffers(4, 4096)
            .build()
            .unwrap()
    };
    let (one, two) = (build(), build());
    let Some(mut out) = one.block_on(async { FixedBuf::get() }) else {
        eprintln!("fixed buffers unavailable here; skipping");
        return;
    };
    out.copy_from(b"registered elsewhere");
    two.block_on(async move {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let c = kinetio::spawn(async move { TcpStream::connect(addr).await.unwrap() });
        let (s, _) = listener.accept().await.unwrap();
        let client = c.await.unwrap();
        let (r, mut buf) = client.write_all(out).await;
        r.unwrap();
        buf.clear();
        let (r, buf) = s.read(buf).await;
        assert_eq!(r.unwrap(), 20);
        assert_eq!(&buf[..], b"registered elsewhere");
    });
}
