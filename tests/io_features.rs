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

/// Linux lets few datagrams wait for a receiver. A sender that is faster then
/// has to wait as well. (Other systems refuse the datagram.)
#[cfg(target_os = "linux")]
mod unix_datagrams_that_wait {
    use super::{common, runtimes, tmp};
    use kinetio::{net::UnixDatagram, spawn, time};
    use std::future::{poll_fn, Future};
    use std::{io, path::Path, pin::pin, rc::Rc, time::Duration};

    const SHORT: Duration = Duration::from_micros(200);

    /// Something that a broken program would wait for for ever.
    async fn soon<T>(what: &str, future: impl Future<Output = T>) -> T {
        match time::timeout(Duration::from_secs(60), future).await {
            Ok(done) => done,
            Err(_) => panic!("waited for too long: {what}"),
        }
    }

    async fn receive(rx: &UnixDatagram) -> Vec<u8> {
        let (got, msg) = rx.recv_from(Vec::with_capacity(8)).await;
        assert_eq!(got.unwrap().0, msg.len());
        msg
    }

    #[test]
    fn keep_their_data_and_their_order() {
        let n = common::times(2000) as u32;
        for (i, rt) in runtimes().into_iter().enumerate() {
            rt.block_on(async {
                let path = tmp(&format!("dg-wait-{i}"));
                let rx = Rc::new(UnixDatagram::bind(&path).unwrap());
                let receiver = spawn({
                    let rx = rx.clone();
                    async move {
                        for i in 0..n {
                            assert_eq!(receive(&rx).await, i.to_ne_bytes(), "{i}");
                            if i % 100 == 0 {
                                time::sleep(SHORT).await;
                            }
                        }
                    }
                });
                let tx = UnixDatagram::unbound().unwrap();
                for i in 0..n {
                    let msg = i.to_ne_bytes().to_vec();
                    if i == n / 2 {
                        tx.connect(&path).unwrap();
                    }
                    let send = async {
                        match i % 2 {
                            0 if i > n / 2 => tx.send(msg).await,
                            _ => tx.send_to(msg, &path).await,
                        }
                    };
                    assert_eq!(soon("send", send).await.0.unwrap(), 4);
                }
                soon("the receiver", receiver).await.unwrap();
                std::fs::remove_file(&path).unwrap();
            });
            assert_eq!(rt.stats().io_in_flight, 0);
        }
    }

    #[test]
    fn leave_nothing_behind_when_given_up() {
        for (i, rt) in runtimes().into_iter().enumerate() {
            rt.block_on(async {
                let path = tmp(&format!("dg-drop-{i}"));
                let rx = UnixDatagram::bind(&path).unwrap();
                let tx = UnixDatagram::unbound().unwrap();
                tx.connect(&path).unwrap();
                for _ in 0..20 {
                    let none = time::timeout(SHORT, rx.recv(Vec::with_capacity(4)));
                    assert!(none.await.is_err());
                }
                let mut fit = 0;
                while time::timeout(SHORT, tx.send(vec![1])).await.is_ok() {
                    fit += 1;
                    assert!(fit < 10_000, "there is always room");
                }
                for _ in 0..20 {
                    let full = time::timeout(SHORT, tx.send(vec![2])).await;
                    let full_too = time::timeout(SHORT, tx.send_to(vec![3], &path)).await;
                    assert!(full.is_err() && full_too.is_err());
                }
                for _ in 0..fit {
                    assert_eq!(soon("what was sent", receive(&rx)).await, [1]);
                }
                assert_eq!(soon("send", tx.send(vec![4])).await.0.unwrap(), 1);
                assert_eq!(soon("the last one", receive(&rx)).await, [4]);
                std::fs::remove_file(&path).unwrap();
            });
            assert_eq!(rt.stats().io_in_flight, 0);
        }
    }

    /// The CPU time that this thread has used.
    fn cpu() -> Duration {
        let stat = std::fs::read_to_string("/proc/thread-self/schedstat").unwrap_or_default();
        let ns = stat.split(' ').next().and_then(|ns| ns.parse().ok());
        Duration::from_nanos(ns.unwrap_or(0))
    }

    /// Datagrams of others until the receiver takes no more. Returns how many.
    fn fill(path: &Path) -> usize {
        // Each from another socket, as one that sends a lot has no room itself
        // before the receiver has none.
        let full = |_: &usize| {
            let other = std::os::unix::net::UnixDatagram::unbound().unwrap();
            other.set_nonblocking(true).unwrap();
            let sent = other.send_to(&[0], path).map_err(|e| e.kind());
            assert!(matches!(sent, Ok(1) | Err(io::ErrorKind::WouldBlock)));
            sent.is_err()
        };
        (0..100_000).find(full).expect("there is always room")
    }

    #[test]
    fn learn_of_room_that_others_had_taken() {
        for (i, rt) in runtimes().into_iter().enumerate() {
            rt.block_on(async {
                let path = tmp(&format!("dg-others-{i}"));
                let rx = UnixDatagram::bind(&path).unwrap();
                for connected in [false, true] {
                    for _ in 0..3 {
                        let filled = fill(&path);
                        let tx = UnixDatagram::unbound().unwrap();
                        let path = path.clone();
                        let sender = spawn(async move {
                            // Requests that are queued take the datagram along.
                            let (a, b) = UnixDatagram::pair().unwrap();
                            let mut queued = pin!(b.recv(Vec::with_capacity(1)));
                            let mut send = pin!(async {
                                if connected {
                                    tx.connect(&path).unwrap();
                                    return tx.send(vec![1]).await.0;
                                }
                                tx.send_to(vec![1], &path).await.0
                            });
                            let sent = poll_fn(|cx| {
                                assert!(queued.as_mut().poll(cx).is_pending());
                                send.as_mut().poll(cx)
                            });
                            let sent = sent.await;
                            a.send(vec![2]).await.0.unwrap();
                            assert_eq!(queued.await.1, [2]);
                            sent
                        });
                        // It waits without trying again and again.
                        let (used, parks) = (cpu(), kinetio::stats().parks);
                        time::sleep(Duration::from_millis(50)).await;
                        let (used, parks) = (cpu() - used, kinetio::stats().parks - parks);
                        assert!(used < Duration::from_millis(25), "{used:?}");
                        assert!(parks < 20, "{parks} times");
                        assert!(!sender.is_finished());
                        for _ in 0..filled {
                            assert_eq!(soon("the others", receive(&rx)).await, [0]);
                        }
                        let what = format!("the sender, connected: {connected}");
                        assert_eq!(soon(&what, sender).await.unwrap().unwrap(), 1);
                        assert_eq!(soon("its message", receive(&rx)).await, [1]);
                    }
                }
                std::fs::remove_file(&path).unwrap();
            });
            assert_eq!(rt.stats().io_in_flight, 0);
        }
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
