//! Multishot accept, and receive into the shared buffer pool, on both
//! backends.

use std::time::Duration;

use kinetio::net::{TcpListener, TcpStream};
use kinetio::{spawn, Builder, Runtime};

mod common;

/// Runtimes with a buffer pool, on every driver that this system allows.
fn runtimes() -> Vec<(&'static str, Runtime)> {
    let (kind, name) = common::fallback();
    let mut v = vec![(
        name,
        Builder::new()
            .driver(kind)
            .buffer_ring(64, 1024)
            .build()
            .unwrap(),
    )];
    for (kind, name) in common::drivers() {
        if name == v[0].0 {
            continue;
        }
        if let Ok(rt) = Builder::new().driver(kind).buffer_ring(64, 1024).build() {
            v.push((name, rt));
        }
    }
    v
}

#[test]
fn buffer_ring_registers_on_io_uring() {
    for (name, rt) in runtimes() {
        let s = rt.stats();
        assert_eq!(s.buffer_ring, name == "io_uring", "{name}");
        eprintln!("{name}: incremental buffers {}", s.incremental_buffers);
    }
}

#[test]
fn incoming_accepts_many() {
    for (name, rt) in runtimes() {
        rt.block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let clients = spawn(async move {
                let mut v = Vec::new();
                for _ in 0..50 {
                    v.push(TcpStream::connect(addr).await.unwrap());
                }
                v
            });
            let mut incoming = listener.incoming();
            for _ in 0..50 {
                incoming.next().await.unwrap();
            }
            assert_eq!(clients.await.unwrap().len(), 50, "{name}");
            // The armed multishot accept is cancelled on drop; let the
            // kernel confirm it.
            drop(incoming);
            kinetio::time::sleep(Duration::from_millis(10)).await;
        });
        assert_eq!(rt.stats().io_in_flight, 0, "{name}: incoming dropped");
    }
}

#[test]
fn recv_stream_echo_and_eof() {
    for (name, rt) in runtimes() {
        rt.block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let server = spawn(async move {
                let (s, _) = listener.accept().await.unwrap();
                let mut rx = s.recv_stream().unwrap();
                let mut total = 0usize;
                while let Some(buf) = rx.next().await {
                    let buf = buf.unwrap();
                    total += buf.len();
                    let (r, _) = s.write_all(buf.to_vec()).await;
                    r.unwrap();
                }
                total
            });
            let c = TcpStream::connect(addr).await.unwrap();
            let mut sent = 0;
            for i in 0..200u32 {
                let msg = format!("message {i}").into_bytes();
                sent += msg.len();
                let (r, msg) = c.write_all(msg).await;
                r.unwrap();
                let mut got = Vec::with_capacity(64);
                while got.len() < msg.len() {
                    let (r, g) = c.read(got).await;
                    assert!(r.unwrap() > 0);
                    got = g;
                }
                assert_eq!(got, msg, "{name}");
            }
            drop(c);
            assert_eq!(server.await.unwrap(), sent, "{name}");
        });
        assert_eq!(rt.stats().io_in_flight, 0, "{name}");
    }
}

#[test]
fn held_buffers_apply_backpressure() {
    // A pool of 4 buffers: hold them all and the next receive waits instead
    // of failing; release them and it gets the data that waited.
    for (kind, _) in common::drivers() {
        let Ok(rt) = Builder::new().driver(kind).buffer_ring(4, 16).build() else {
            continue;
        };
        rt.block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let c = spawn(async move { TcpStream::connect(addr).await.unwrap() });
            let (s, _) = listener.accept().await.unwrap();
            let c = c.await.unwrap();
            let mut rx = s.recv_stream().unwrap();
            let mut held = Vec::new();
            while held.len() < 4 {
                let (r, _) = c.write_all(vec![7u8; 16]).await;
                r.unwrap();
                held.push(rx.next().await.unwrap().unwrap());
                kinetio::time::sleep(Duration::from_millis(1)).await;
            }
            let (r, _) = c.write_all(vec![8u8; 16]).await;
            r.unwrap();
            let waited = kinetio::time::timeout(Duration::from_millis(20), rx.next()).await;
            assert!(
                waited.is_err(),
                "{kind:?}: receive did not wait for a buffer"
            );
            held.clear();
            let mut got = Vec::new();
            while got.len() < 16 {
                got.extend_from_slice(&rx.next().await.unwrap().unwrap());
            }
            assert_eq!(got, vec![8u8; 16], "{kind:?}");
        });
    }
}

#[test]
fn dropping_streams_releases_everything() {
    for (name, rt) in runtimes() {
        rt.block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            for _ in 0..20 {
                let c = spawn(async move { TcpStream::connect(addr).await.unwrap() });
                let mut inc = listener.incoming();
                let s = inc.next().await.unwrap();
                drop(inc);
                let c = c.await.unwrap();
                let (r, _) = c.write_all(b"hello".to_vec()).await;
                r.unwrap();
                let mut rx = s.recv_stream().unwrap();
                let b = rx.next().await.unwrap().unwrap();
                assert_eq!(&b[..], b"hello");
                // Drop with data in flight and a buffer still held.
                let (r, _) = c.write_all(b"more".to_vec()).await;
                r.unwrap();
                drop(rx);
                drop(b);
            }
            kinetio::time::sleep(Duration::from_millis(10)).await;
        });
        assert_eq!(rt.stats().io_in_flight, 0, "{name}");
    }
}

#[cfg(target_os = "linux")]
#[test]
fn small_messages_share_a_buffer() {
    use kinetio::DriverKind;
    // The epoll driver packs small receives into one buffer; a pool of
    // 2 x 4 KiB then serves 100 held messages. (io_uring gives each receive
    // a whole buffer, so the check does not apply there.)
    let Ok(rt) = Builder::new()
        .driver(DriverKind::Epoll)
        .buffer_ring(2, 4096)
        .build()
    else {
        return;
    };
    if !rt.stats().incremental_buffers {
        return;
    }
    rt.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let c = spawn(async move { TcpStream::connect(addr).await.unwrap() });
        let (s, _) = listener.accept().await.unwrap();
        let c = c.await.unwrap();
        c.set_nodelay(true).unwrap();
        let mut rx = s.recv_stream().unwrap();
        let mut held = Vec::new();
        let mut bytes = Vec::new();
        for i in 0..100u8 {
            let (r, _) = c.write_all(vec![i; 10]).await;
            r.unwrap();
            let b = rx.next().await.unwrap().unwrap();
            bytes.extend_from_slice(&b);
            held.push(b);
            while bytes.len() < (i as usize + 1) * 10 {
                let b = rx.next().await.unwrap().unwrap();
                bytes.extend_from_slice(&b);
                held.push(b);
            }
        }
        let want: Vec<u8> = (0..100u8).flat_map(|i| [i; 10]).collect();
        assert_eq!(bytes, want);
        // Every held slice still reads its own bytes.
        let again: Vec<u8> = held.iter().flat_map(|b| b.iter().copied()).collect();
        assert_eq!(again, want);
    });
}

/// A receiver that waits for a pool buffer and then goes away must not take
/// the wake-up of the next free buffer with it: the receiver behind it in
/// line gets the buffer.
#[test]
fn a_receiver_that_gave_up_passes_its_buffer_on() {
    for (kind, name) in common::drivers() {
        // One buffer for three connections, each with data to read.
        let rt = Builder::new()
            .driver(kind)
            .buffer_ring(1, 64)
            .build()
            .unwrap();
        rt.block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let mut servers = Vec::new();
            let mut clients = Vec::new();
            for i in 0..3u8 {
                let c = spawn(async move { TcpStream::connect(addr).await.unwrap() });
                let (s, _) = listener.accept().await.unwrap();
                let c = c.await.unwrap();
                let (r, _) = c.write_all(vec![i; 64]).await;
                r.unwrap();
                servers.push(s);
                clients.push(c);
            }
            let third = servers.pop().unwrap();
            let second = servers.pop().unwrap();
            let first = servers.pop().unwrap();
            let held = first.recv_stream().unwrap().next().await.unwrap();
            let held = held.unwrap();
            assert_eq!(held[0], 0);

            let gives_up = spawn(async move {
                let mut rx = second.recv_stream().unwrap();
                rx.next().await.unwrap().unwrap().len()
            });
            kinetio::time::sleep(Duration::from_millis(5)).await;
            let waits = spawn(async move {
                let mut rx = third.recv_stream().unwrap();
                rx.next().await.unwrap().unwrap()[0]
            });
            kinetio::time::sleep(Duration::from_millis(5)).await;
            gives_up.abort();
            assert!(gives_up.await.is_err());

            drop(held);
            let got = kinetio::time::timeout(Duration::from_secs(2), waits).await;
            let got = got.unwrap_or_else(|_| panic!("{name}: never got the free buffer"));
            assert_eq!(got.unwrap(), 2, "{name}");
        });
    }
}

/// A receive stream belongs to the runtime it was made on, whose buffers it
/// hands out. On another runtime (which fills buffers of its own) it must
/// fail rather than return memory nobody wrote.
#[test]
fn a_receive_stream_does_not_work_on_another_runtime() {
    for (kind, name) in common::drivers() {
        let build = || {
            Builder::new()
                .driver(kind)
                .buffer_ring(4, 64)
                .build()
                .unwrap()
        };
        let (one, two) = (build(), build());
        let (server, client) = one.block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let c = spawn(async move { TcpStream::connect(addr).await.unwrap() });
            let (s, _) = listener.accept().await.unwrap();
            (s, c.await.unwrap())
        });
        let mut rx = one.block_on(async { server.recv_stream().unwrap() });
        two.block_on(async {
            let (r, _) = client.write_all(vec![7u8; 16]).await;
            r.unwrap();
            let got = kinetio::time::timeout(Duration::from_millis(200), rx.next()).await;
            match got {
                Ok(Some(Err(_))) => {}
                other => panic!("{name}: expected an error, got {other:?}"),
            }
        });
        // Back home it still works.
        one.block_on(async {
            let got = kinetio::time::timeout(Duration::from_secs(2), rx.next()).await;
            assert_eq!(&got.unwrap().unwrap().unwrap()[..], &[7u8; 16], "{name}");
        });
    }
}

/// The receiver that is woken for a free buffer may find nothing to receive.
/// Then the ones behind it can have the buffer.
#[test]
fn a_free_buffer_goes_to_whoever_has_data() {
    for (kind, name) in common::drivers() {
        let rt = Builder::new()
            .driver(kind)
            .buffer_ring(1, 64)
            .build()
            .unwrap();
        rt.block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let mut servers = Vec::new();
            let mut clients = Vec::new();
            for i in 0..4u8 {
                let c = spawn(async move { TcpStream::connect(addr).await.unwrap() });
                let (s, _) = listener.accept().await.unwrap();
                let c = c.await.unwrap();
                let (r, _) = c.write_all(vec![i; 64]).await;
                r.unwrap();
                servers.push(std::rc::Rc::new(s));
                clients.push(c);
            }
            let held = servers[0].recv_stream().unwrap().next().await.unwrap();
            let held = held.unwrap();
            let receivers: Vec<_> = servers
                .iter()
                .skip(1)
                .map(|s| {
                    let s = s.clone();
                    spawn(async move {
                        let mut rx = s.recv_stream().unwrap();
                        rx.next().await.unwrap().map(|b| b[0])
                    })
                })
                .collect();
            kinetio::time::sleep(Duration::from_millis(5)).await;
            // The first two in line lose their data to somebody else.
            for s in &servers[1..3] {
                let (r, _) = s.read(Vec::with_capacity(64)).await;
                assert_eq!(r.unwrap(), 64, "{name}");
            }
            drop(held);
            let last = receivers.into_iter().last().unwrap();
            let got = kinetio::time::timeout(Duration::from_secs(2), last).await;
            let got = got.unwrap_or_else(|_| panic!("{name}: the buffer stays unused"));
            assert_eq!(got.unwrap().unwrap(), 3, "{name}");
        });
    }
}
