//! Zero-copy send, Unix datagram sockets and file metadata, on both drivers.

use kinetio::net::{TcpListener, TcpStream};
use kinetio::{spawn, Builder, Runtime};

mod common;

/// The default runtime, and on Linux the epoll one as well.
fn runtimes() -> Vec<Runtime> {
    let mut v = vec![Builder::new().build().unwrap()];
    if common::drivers().len() > 1 {
        v.push(Builder::new().driver(common::fallback().0).build().unwrap());
    }
    v
}

#[test]
fn zero_copy_send_bulk() {
    const TOTAL: usize = 8 << 20;
    for rt in runtimes() {
        rt.block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let writer = spawn(async move {
                let (s, _) = listener.accept().await.unwrap();
                let mut chunk: Vec<u8> = vec![0; 256 << 10];
                let mut sent = 0;
                while sent < TOTAL {
                    for (i, b) in chunk.iter_mut().enumerate() {
                        *b = (sent + i) as u8;
                    }
                    // The buffer comes back only once the kernel is done with
                    // it, so rewriting it on the next pass is safe.
                    let (r, c) = s.write_all_zc(chunk).await;
                    r.unwrap();
                    chunk = c;
                    sent += chunk.len();
                }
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
                    assert_eq!(byte, (got + i) as u8, "at {}", got + i);
                }
                got += n;
                buf = b;
                buf.clear();
            }
            assert_eq!(got, TOTAL);
            writer.await.unwrap();
        });
        assert_eq!(rt.stats().io_in_flight, 0);
    }
}

#[test]
fn zero_copy_send_dropped_midway() {
    // Dropping a zero-copy send must keep the buffer until the kernel's
    // notification arrives, and must not leak the slot.
    for rt in runtimes() {
        rt.block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let c = TcpStream::connect(addr).await.unwrap();
            let (s, _) = listener.accept().await.unwrap();
            for _ in 0..20 {
                let fut = s.write_zc(vec![7u8; 1 << 20]);
                let _ = kinetio::time::timeout(std::time::Duration::from_micros(10), fut).await;
            }
            drop(c);
            drop(s);
            for _ in 0..50 {
                kinetio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        });
        assert_eq!(rt.stats().io_in_flight, 0);
    }
}

fn tmp(name: &str) -> std::path::PathBuf {
    let p = std::env::temp_dir().join(format!("kinetio-{}-{name}", std::process::id()));
    let _ = std::fs::remove_file(&p);
    p
}

#[cfg(unix)]
#[test]
fn unix_datagram_bound_and_pair() {
    for (i, rt) in runtimes().into_iter().enumerate() {
        rt.block_on(async {
            use kinetio::net::UnixDatagram;
            let a_path = tmp(&format!("dg-a-{i}"));
            let b_path = tmp(&format!("dg-b-{i}"));
            let a = UnixDatagram::bind(&a_path).unwrap();
            let b = UnixDatagram::bind(&b_path).unwrap();
            assert_eq!(a.local_path().unwrap().as_deref(), Some(a_path.as_path()));

            // Boundaries are kept: three sends, three receives.
            for msg in [&b"one"[..], b"two!", b"three"] {
                let (r, _) = a.send_to(msg.to_vec(), &b_path).await;
                assert_eq!(r.unwrap(), msg.len());
            }
            for msg in [&b"one"[..], b"two!", b"three"] {
                let (r, buf) = b.recv_from(Vec::with_capacity(64)).await;
                let (n, from) = r.unwrap();
                assert_eq!(&buf[..n], msg);
                assert_eq!(from.as_pathname(), Some(a_path.as_path()));
            }

            // An unbound sender shows up unnamed.
            let u = UnixDatagram::unbound().unwrap();
            let (r, _) = u.send_to(b"anon".to_vec(), &b_path).await;
            r.unwrap();
            let (r, buf) = b.recv_from(Vec::with_capacity(64)).await;
            let (n, from) = r.unwrap();
            assert_eq!(&buf[..n], b"anon");
            assert!(from.is_unnamed());

            // Connected send/recv.
            u.connect(&b_path).unwrap();
            let (r, _) = u.send(b"hi".to_vec()).await;
            r.unwrap();
            let (r, buf) = b.recv(Vec::with_capacity(8)).await;
            assert_eq!(&buf[..r.unwrap()], b"hi");

            // A pair, with the receiver waiting before the send.
            let (x, y) = UnixDatagram::pair().unwrap();
            let rx = spawn(async move {
                let (r, buf) = y.recv(Vec::with_capacity(16)).await;
                buf[..r.unwrap()].to_vec()
            });
            kinetio::time::sleep(std::time::Duration::from_millis(5)).await;
            let (r, _) = x.send(b"paired".to_vec()).await;
            r.unwrap();
            assert_eq!(rx.await.unwrap(), b"paired");

            let _ = std::fs::remove_file(&a_path);
            let _ = std::fs::remove_file(&b_path);
        });
        assert_eq!(rt.stats().io_in_flight, 0);
    }
}

#[test]
fn file_metadata() {
    for (i, rt) in runtimes().into_iter().enumerate() {
        rt.block_on(async {
            use kinetio::fs::{self, FileType};
            let path = tmp(&format!("meta-{i}"));
            fs::write(&path, vec![9u8; 12345]).await.unwrap();

            let m = fs::metadata(&path).await.unwrap();
            let std_m = std::fs::metadata(&path).unwrap();
            assert!(m.is_file());
            assert_eq!(m.len(), 12345);
            assert_eq!(m.modified().unwrap(), std_m.modified().unwrap());
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                assert_eq!(m.ino(), std_m.ino());
                assert_eq!(m.mode(), std_m.mode());
                assert_eq!(m.uid(), std_m.uid());
                assert_eq!(m.nlink(), std_m.nlink());
            }

            let f = fs::File::open(&path).await.unwrap();
            let fm = f.metadata().await.unwrap();
            assert_eq!(fm.len(), 12345);
            #[cfg(unix)]
            assert_eq!(fm.ino(), m.ino());

            let dir = fs::metadata(std::env::temp_dir()).await.unwrap();
            assert_eq!(dir.file_type(), FileType::Dir);

            // Creating a symlink on Windows needs a privilege CI may lack.
            #[cfg(unix)]
            let link = {
                let link = tmp(&format!("meta-link-{i}"));
                std::os::unix::fs::symlink(&path, &link).unwrap();
                assert!(fs::metadata(&link).await.unwrap().is_file());
                assert!(fs::symlink_metadata(&link).await.unwrap().is_symlink());
                link
            };

            let missing = fs::metadata(tmp("does-not-exist")).await.unwrap_err();
            assert_eq!(missing.kind(), std::io::ErrorKind::NotFound);

            #[cfg(unix)]
            let _ = std::fs::remove_file(&link);
            let _ = std::fs::remove_file(&path);
        });
        assert_eq!(rt.stats().io_in_flight, 0);
    }
}

/// A stream that was in use on one core goes on on another, and comes back.
/// Once it is closed elsewhere, the first core can use its number again.
#[cfg(unix)]
#[test]
fn streams_move_between_cores() {
    use kinetio::net::UnixStream;
    use std::sync::mpsc;
    use std::time::Duration;

    for (kind, _) in common::drivers() {
        type Moved = std::os::unix::net::UnixStream;
        let (there, from_here) = mpsc::channel::<Moved>();
        let (back, from_there) = mpsc::channel::<Moved>();
        let echo = async |s: &UnixStream, times: usize| {
            for _ in 0..times {
                // Waits for the peer, so the driver learns about the fd.
                let (n, buf) = s.read(Vec::with_capacity(8)).await;
                assert_eq!(n.unwrap(), 1);
                s.write_all(buf).await.0.unwrap();
            }
        };
        let other = std::thread::spawn(move || {
            let rt = Builder::new().driver(kind).build().unwrap();
            rt.block_on(async move {
                let s = UnixStream::from(from_here.recv().unwrap());
                echo(&s, 3).await;
                back.send(s.into()).unwrap();
                // This one is closed here.
                let s = UnixStream::from(from_here.recv().unwrap());
                echo(&s, 1).await;
            });
        });
        let rt = Builder::new().driver(kind).build().unwrap();
        rt.block_on(async move {
            let ping = async |c: &UnixStream, times: usize| {
                for _ in 0..times {
                    kinetio::time::sleep(Duration::from_millis(1)).await;
                    c.write_all(b"x".to_vec()).await.0.unwrap();
                    assert_eq!(c.read(Vec::with_capacity(8)).await.0.unwrap(), 1);
                }
            };
            let (s, c) = UnixStream::pair().unwrap();
            let here = spawn(async move {
                echo(&s, 2).await;
                s
            });
            ping(&c, 2).await;
            there.send(here.await.unwrap().into()).unwrap();
            ping(&c, 3).await;
            let s = UnixStream::from(from_there.recv().unwrap());
            let here = spawn(async move {
                echo(&s, 1).await;
                s
            });
            ping(&c, 1).await;
            there.send(here.await.unwrap().into()).unwrap();
            ping(&c, 1).await;
            // Closed there.
            assert_eq!(c.read(Vec::with_capacity(8)).await.0.unwrap(), 0);
            for _ in 0..4 {
                let (s, c) = UnixStream::pair().unwrap();
                let here = spawn(async move { echo(&s, 2).await });
                ping(&c, 2).await;
                here.await.unwrap();
            }
        });
        other.join().unwrap();
    }
}
