//! Many connections stream into one shared buffer pool while the reader is
//! slow and pauses: every byte must arrive, in order, on its own
//! connection.

use std::future::poll_fn;
use std::io::Write;
use std::task::Poll;
use std::time::Duration;

use kinetio::net::TcpListener;
use kinetio::Builder;

mod common;

const CONNS: usize = 16;
const TOTAL: usize = 1 << 20;

fn byte(i: usize) -> u8 {
    (i % 251) as u8
}

/// Polls the stream once: `None` if nothing is there yet.
async fn poll_once(
    rx: &mut kinetio::net::RecvStream<'_>,
) -> Option<Option<std::io::Result<kinetio::buf_ring::RingBuf>>> {
    poll_fn(|cx| match rx.poll_next(cx) {
        Poll::Pending => Poll::Ready(None),
        Poll::Ready(x) => Poll::Ready(Some(x)),
    })
    .await
}

/// Streams `TOTAL` bytes on `CONNS` connections into one core and returns
/// the number of bytes that did not match. `small` writes a few hundred
/// bytes at a time, so receives share pool buffers where the driver packs
/// them; `slow` sleeps every few chunks; `pause` also pauses the stream,
/// drains it and resumes.
fn run(kind: kinetio::DriverKind, small: bool, slow: bool, pause: bool) -> usize {
    let rt = Builder::new()
        .driver(kind)
        .buffer_ring(32, 4096)
        .build()
        .unwrap();
    rt.block_on(async move {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = l.local_addr().unwrap();
        let mut writers = Vec::new();
        for _ in 0..CONNS {
            writers.push(std::thread::spawn(move || {
                let mut s = std::net::TcpStream::connect(addr).unwrap();
                s.set_nodelay(true).unwrap();
                let mut buf = vec![0u8; 50_003];
                let mut i = 0;
                let mut step = 0usize;
                while i < TOTAL {
                    step += 1;
                    let chunk = if small {
                        100 + step * 37 % 600
                    } else {
                        buf.len()
                    };
                    let n = chunk.min(TOTAL - i);
                    for (k, b) in buf[..n].iter_mut().enumerate() {
                        *b = byte(i + k);
                    }
                    s.write_all(&buf[..n]).unwrap();
                    if small && step % 4 == 0 {
                        // Trickle, so that each receive fills only part of
                        // a buffer and other sockets' receives join it.
                        std::thread::sleep(Duration::from_micros(20));
                    }
                    i += n;
                }
            }));
        }
        let mut readers = Vec::new();
        for _ in 0..CONNS {
            let (s, _) = l.accept().await.unwrap();
            readers.push(kinetio::spawn(async move {
                let mut rx = s.recv_stream().unwrap();
                let (mut pos, mut bad, mut n) = (0usize, 0usize, 0u64);
                let mut check = |d: &[u8], pos: &mut usize| {
                    for (k, &b) in d.iter().enumerate() {
                        if b != byte(*pos + k) {
                            bad += 1;
                        }
                    }
                    *pos += d.len();
                };
                while pos < TOTAL {
                    let d = rx.next().await.expect("early eof").unwrap();
                    check(&d, &mut pos);
                    drop(d);
                    n += 1;
                    if slow && n % 7 == 0 {
                        // Start a receive and leave its result unread for a
                        // while, as a server busy writing a reply does.
                        if let Some(Some(r)) = poll_once(&mut rx).await {
                            check(&r.unwrap(), &mut pos);
                        }
                        kinetio::time::sleep(Duration::from_micros(200)).await;
                    }
                    if pause && n % 5 == 0 {
                        rx.pause();
                        assert!(rx.is_paused());
                        // What arrived before the pause is still delivered.
                        while let Some(r) = poll_once(&mut rx).await {
                            match r {
                                Some(Ok(d)) => check(&d, &mut pos),
                                Some(Err(e)) => panic!("{e}"),
                                None => break,
                            }
                        }
                        kinetio::time::sleep(Duration::from_micros(300)).await;
                        rx.resume();
                        assert!(!rx.is_paused());
                    }
                }
                assert_eq!(pos, TOTAL);
                bad
            }));
        }
        let mut bad = 0;
        for r in readers {
            bad += r.await.unwrap();
        }
        for w in writers {
            w.join().unwrap();
        }
        bad
    })
}

#[test]
fn streams_stay_intact_under_a_slow_reader() {
    for (kind, name) in common::drivers() {
        for small in [false, true] {
            for (slow, pause) in [(false, false), (true, false), (true, true)] {
                let bad = run(kind, small, slow, pause);
                assert_eq!(bad, 0, "{name} small={small} slow={slow} pause={pause}");
            }
        }
    }
}
