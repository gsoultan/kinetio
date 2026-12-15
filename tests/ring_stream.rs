//! `io::RingStream`: reads from the buffer ring, writes queued as sends.

use kinetio::io::RingStream;
use kinetio::net::{TcpListener, TcpStream};
use kinetio::{spawn, Builder, Runtime};

mod common;

/// The default runtime, and on Linux the epoll one as well.
fn runtimes() -> Vec<Runtime> {
    let mut v = vec![Builder::new().buffer_ring(64, 4096).build().unwrap()];
    if common::drivers().len() > 1 {
        v.push(
            Builder::new()
                .buffer_ring(64, 4096)
                .driver(common::fallback().0)
                .build()
                .unwrap(),
        );
    }
    v
}

/// Many connections in step, each checking that it gets its own bytes back.
#[test]
fn echo_many_connections_keeps_data_apart() {
    const CONNS: usize = 48;
    const ROUNDS: usize = 200;
    for rt in runtimes() {
        rt.block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            spawn(async move {
                loop {
                    let (s, _) = listener.accept().await.unwrap();
                    spawn(async move {
                        let mut s = RingStream::new(s).unwrap();
                        let mut buf = [0u8; 100];
                        loop {
                            let n = s.read(&mut buf).await.unwrap();
                            if n == 0 {
                                break;
                            }
                            // Write and flush as hyper does: with io_uring
                            // the flush does not wait for the send.
                            std::future::poll_fn(|cx| s.poll_write(cx, &buf[..n]))
                                .await
                                .unwrap();
                            std::future::poll_fn(|cx| s.poll_flush(cx)).await.unwrap();
                        }
                    });
                }
            });
            let mut clients = Vec::new();
            for id in 0..CONNS {
                clients.push(spawn(async move {
                    let mut c = RingStream::new(TcpStream::connect(addr).await.unwrap()).unwrap();
                    for round in 0..ROUNDS {
                        let msg: [u8; 33] = std::array::from_fn(|i| (id * 7 + round * 3 + i) as u8);
                        c.write_all(&msg).await.unwrap();
                        let mut got = [0u8; 33];
                        let mut n = 0;
                        while n < got.len() {
                            let k = c.read(&mut got[n..]).await.unwrap();
                            assert!(k > 0, "connection {id} closed early");
                            n += k;
                        }
                        assert_eq!(got, msg, "connection {id} round {round}");
                    }
                }));
            }
            for c in clients {
                c.await.unwrap();
            }
        });
    }
}

/// More than the socket takes at once: short sends are finished, and the
/// high-water mark holds the writer back.
#[test]
fn large_writes_arrive_whole() {
    const TOTAL: usize = 8 << 20;
    for rt in runtimes() {
        rt.block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let writer = spawn(async move {
                let (s, _) = listener.accept().await.unwrap();
                let mut s = RingStream::new(s).unwrap();
                let mut sent = 0usize;
                let mut chunk = vec![0u8; 100_000];
                while sent < TOTAL {
                    let n = chunk.len().min(TOTAL - sent);
                    for (i, b) in chunk[..n].iter_mut().enumerate() {
                        *b = ((sent + i) % 251) as u8;
                    }
                    std::future::poll_fn(|cx| s.poll_write(cx, &chunk[..n]))
                        .await
                        .unwrap();
                    sent += n;
                }
                std::future::poll_fn(|cx| s.poll_shutdown(cx))
                    .await
                    .unwrap();
            });
            let mut c = RingStream::new(TcpStream::connect(addr).await.unwrap()).unwrap();
            let mut got = 0usize;
            let mut buf = [0u8; 3000];
            loop {
                let n = c.read(&mut buf).await.unwrap();
                if n == 0 {
                    break;
                }
                for (i, &b) in buf[..n].iter().enumerate() {
                    assert_eq!(b, ((got + i) % 251) as u8, "at {}", got + i);
                }
                got += n;
            }
            assert_eq!(got, TOTAL);
            writer.await.unwrap();
        });
        assert_eq!(rt.stats().io_in_flight, 0);
    }
}
