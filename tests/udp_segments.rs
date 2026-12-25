//! `send_segments` and `recv_segments`: many datagrams per call.

mod common;

use std::time::Duration;

use kinetio::net::UdpSocket;
use kinetio::time::timeout;
use kinetio::{Builder, DriverKind, Runtime};

fn runtime(kind: DriverKind) -> Runtime {
    Builder::new().workers(1).driver(kind).build().unwrap()
}

fn data(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8).collect()
}

/// Receive datagrams one by one until `total` bytes have come.
async fn collect(socket: &UdpSocket, total: usize) -> (Vec<usize>, Vec<u8>) {
    let (mut sizes, mut all) = (Vec::new(), Vec::new());
    while all.len() < total {
        let recv = socket.recv_from(Vec::with_capacity(65536));
        let (r, buf) = timeout(Duration::from_secs(5), recv).await.expect("lost");
        sizes.push(r.unwrap().0);
        all.extend_from_slice(&buf);
    }
    (sizes, all)
}

#[test]
fn segments_arrive_as_separate_datagrams() {
    for (kind, name) in common::drivers() {
        runtime(kind).block_on(async {
            let a = UdpSocket::bind("127.0.0.1:0").unwrap();
            let b = UdpSocket::bind("127.0.0.1:0").unwrap();
            let to = b.local_addr().unwrap();
            // A single one, an exact fit, a short last one, more than one
            // batch by count and by size, and segments too big to batch.
            for (len, segment) in [
                (500, 1200),
                (1200, 1200),
                (3600, 1200),
                (3601, 1200),
                (100 * 100 + 7, 100),
                (70_000, 9_000),
                (80_000, 40_000),
            ] {
                // More than other systems' sockets take or queue.
                if len > 60_000 && !cfg!(target_os = "linux") {
                    continue;
                }
                let sent = data(len);
                let (r, back) = a.send_segments(sent.clone(), segment, to).await;
                r.unwrap_or_else(|e| panic!("{name}: {len} by {segment}: {e}"));
                assert_eq!(back, sent, "the buffer comes back unchanged");
                let (sizes, got) = collect(&b, len).await;
                assert!(got == sent, "{name}: {len} by {segment}: wrong data");
                let want: Vec<usize> = sent.chunks(segment).map(<[u8]>::len).collect();
                assert_eq!(sizes, want, "{name}: {len} by {segment}");
            }
        });
    }
}

#[test]
fn empty_and_invalid_sends() {
    kinetio::block_on(async {
        let a = UdpSocket::bind("127.0.0.1:0").unwrap();
        let b = UdpSocket::bind("127.0.0.1:0").unwrap();
        let to = b.local_addr().unwrap();
        let (r, buf) = a.send_segments(data(10), 0, to).await;
        assert_eq!(r.unwrap_err().kind(), std::io::ErrorKind::InvalidInput);
        assert_eq!(buf, data(10));
        // An empty buffer is one empty datagram, as with `send_to`.
        a.send_segments(Vec::new(), 1200, to).await.0.unwrap();
        let (r, _) = b.recv_segments(Vec::with_capacity(64)).await;
        let r = r.unwrap();
        assert_eq!((r.len, r.segment), (0, 1));
        assert_eq!(r.from, a.local_addr().unwrap());
    });
}

/// Without `set_gro`, and where the system has none, each receive returns
/// one datagram.
#[test]
fn receive_without_merging() {
    for (kind, name) in common::drivers() {
        runtime(kind).block_on(async {
            let a = UdpSocket::bind("127.0.0.1:0").unwrap();
            let b = UdpSocket::bind("127.0.0.1:0").unwrap();
            let sent = data(2500);
            let to = b.local_addr().unwrap();
            a.send_segments(sent.clone(), 1000, to).await.0.unwrap();
            for part in sent.chunks(1000) {
                let (r, buf) = b.recv_segments(Vec::with_capacity(65536)).await;
                let r = r.unwrap();
                assert_eq!((r.len, r.segment), (part.len(), part.len()), "{name}");
                assert_eq!(buf, part);
            }
        });
    }
}

#[cfg(target_os = "linux")]
#[test]
fn merged_datagrams_can_be_told_apart() {
    for (kind, name) in common::drivers() {
        for addr in ["127.0.0.1:0", "[::1]:0"] {
            runtime(kind).block_on(async {
                let Ok(a) = UdpSocket::bind(addr) else {
                    return; // No IPv6 here.
                };
                let b = UdpSocket::bind(addr).unwrap();
                if let Err(e) = b.set_gro(true) {
                    eprintln!("no UDP_GRO here: {e}");
                    return;
                }
                let sent = data(20 * 1200 + 77);
                let to = b.local_addr().unwrap();
                a.send_segments(sent.clone(), 1200, to).await.0.unwrap();
                let (mut sizes, mut got) = (Vec::new(), Vec::new());
                while got.len() < sent.len() {
                    let recv = b.recv_segments(Vec::with_capacity(65536));
                    let (r, buf) = timeout(Duration::from_secs(5), recv).await.expect("lost");
                    let r = r.unwrap();
                    assert_eq!(r.len, buf.len());
                    assert_eq!(r.from, a.local_addr().unwrap());
                    sizes.extend(buf.chunks(r.segment).map(<[u8]>::len));
                    got.extend_from_slice(&buf);
                }
                assert!(got == sent, "{name}: wrong data");
                let want: Vec<usize> = sent.chunks(1200).map(<[u8]>::len).collect();
                assert_eq!(sizes, want, "{name}");

                // A lone datagram after merged ones has its own size.
                a.send_to(data(300), to).await.0.unwrap();
                let (r, _) = b.recv_segments(Vec::with_capacity(65536)).await;
                let r = r.unwrap();
                assert_eq!((r.len, r.segment), (300, 300), "{name}");
            });
        }
    }
}

/// Buffers that already hold something are appended to.
#[test]
fn receive_appends() {
    kinetio::block_on(async {
        let a = UdpSocket::bind("127.0.0.1:0").unwrap();
        let b = UdpSocket::bind("127.0.0.1:0").unwrap();
        a.send_to(b"cd".to_vec(), b.local_addr().unwrap())
            .await
            .0
            .unwrap();
        let mut buf = Vec::with_capacity(64);
        buf.extend_from_slice(b"ab");
        let (r, buf) = b.recv_segments(buf).await;
        assert_eq!(r.unwrap().len, 2);
        assert_eq!(buf, b"abcd");
    });
}
