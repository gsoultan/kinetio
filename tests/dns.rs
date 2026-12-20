//! The DNS resolver against a fake server on loopback (UDP, and TCP after a
//! truncated answer).

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, UdpSocket};
use std::time::Duration;

use kinetio::net::{Mx, Resolver};

/// Build an answer for query `q` with the given answer records (rdata
/// already encoded, owner name = the question via a pointer).
fn reply(q: &[u8], records: &[(u16, Vec<u8>)], tc: bool) -> Vec<u8> {
    let mut m = q.to_vec();
    m[2] = 0x81 | if tc { 0x02 } else { 0 };
    m[3] = 0x80;
    m[6] = 0;
    m[7] = if tc { 0 } else { records.len() as u8 };
    if !tc {
        for (t, rd) in records {
            m.extend_from_slice(&[0xc0, 12]);
            m.extend_from_slice(&t.to_be_bytes());
            m.extend_from_slice(&1u16.to_be_bytes());
            m.extend_from_slice(&60u32.to_be_bytes());
            m.extend_from_slice(&(rd.len() as u16).to_be_bytes());
            m.extend_from_slice(rd);
        }
    }
    m
}

fn qtype(q: &[u8]) -> u16 {
    let mut at = 12;
    while q[at] != 0 {
        at += 1 + q[at] as usize;
    }
    u16::from_be_bytes([q[at + 1], q[at + 2]])
}

fn qname(q: &[u8]) -> String {
    let mut at = 12;
    let mut out = Vec::new();
    while q[at] != 0 {
        let n = q[at] as usize;
        out.push(String::from_utf8_lossy(&q[at + 1..at + 1 + n]).into_owned());
        at += 1 + n;
    }
    out.join(".")
}

fn records(q: &[u8]) -> Vec<(u16, Vec<u8>)> {
    match (qname(q).as_str(), qtype(q)) {
        ("mail.test", 1) => vec![(1, vec![127, 0, 0, 7])],
        ("mail.test", 28) => vec![(28, [0u8; 15].iter().copied().chain([1]).collect())],
        ("test", 15) => vec![
            (15, vec![0, 20, 2, b'm', b'x', 0xc0, 12]),
            (15, vec![0, 10, 4, b'm', b'a', b'i', b'l', 0xc0, 12]),
        ],
        ("big.test", 1) => (1..=40).map(|i| (1, vec![10, 0, 0, i])).collect(),
        _ => vec![],
    }
}

/// Serve UDP queries (answering `big.test` with TC set) and TCP retries.
fn fake_server() -> SocketAddr {
    let udp = UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr = udp.local_addr().unwrap();
    let tcp = TcpListener::bind(addr).unwrap();
    std::thread::spawn(move || {
        let mut buf = [0u8; 512];
        while let Ok((n, from)) = udp.recv_from(&mut buf) {
            let q = &buf[..n];
            let big = qname(q) == "big.test";
            let _ = udp.send_to(&reply(q, &records(q), big), from);
        }
    });
    std::thread::spawn(move || {
        for mut s in tcp.incoming().flatten() {
            let mut len = [0u8; 2];
            if s.read_exact(&mut len).is_err() {
                continue;
            }
            let mut q = vec![0u8; u16::from_be_bytes(len) as usize];
            if s.read_exact(&mut q).is_err() {
                continue;
            }
            let r = reply(&q, &records(&q), false);
            let _ = s.write_all(&(r.len() as u16).to_be_bytes());
            let _ = s.write_all(&r);
        }
    });
    addr
}

#[test]
fn resolves_hosts_mx_and_truncated_answers() {
    let server = fake_server();
    let r = Resolver::with_nameservers(vec![server]).timeout(Duration::from_secs(2));
    kinetio::block_on(async move {
        let a = r.lookup_host("mail.test", 25).await.unwrap();
        assert_eq!(
            a,
            vec!["127.0.0.7:25".parse().unwrap(), "[::1]:25".parse().unwrap()]
        );

        let mx = r.lookup_mx("test").await.unwrap();
        assert_eq!(
            mx,
            vec![
                Mx {
                    preference: 10,
                    exchange: "mail.test".into()
                },
                Mx {
                    preference: 20,
                    exchange: "mx.test".into()
                },
            ]
        );

        // No MX records: the domain is its own exchanger.
        let mx = r.lookup_mx("mail.test").await.unwrap();
        assert_eq!(
            mx,
            vec![Mx {
                preference: 0,
                exchange: "mail.test".into()
            }]
        );

        let big = r.lookup_host("big.test", 1).await.unwrap();
        assert_eq!(big.len(), 40, "TCP retry after TC");

        assert_eq!(
            r.lookup_host("none.test", 1).await.unwrap_err().kind(),
            std::io::ErrorKind::NotFound
        );
        assert_eq!(
            r.lookup_host("10.1.2.3", 9).await.unwrap(),
            vec!["10.1.2.3:9".parse().unwrap()]
        );
        assert_eq!(
            r.lookup_host("[::1]", 9).await.unwrap(),
            vec!["[::1]:9".parse().unwrap()]
        );
        assert!(r.lookup_host("bad name", 1).await.is_err());
    });
}

#[test]
fn times_out_on_a_silent_server() {
    let silent = UdpSocket::bind("127.0.0.1:0").unwrap();
    let r = Resolver::with_nameservers(vec![silent.local_addr().unwrap()])
        .timeout(Duration::from_millis(100))
        .attempts(1);
    kinetio::block_on(async move {
        let t = std::time::Instant::now();
        let e = r.lookup_mx("test").await.unwrap_err();
        assert_eq!(e.kind(), std::io::ErrorKind::TimedOut);
        assert!(t.elapsed() < Duration::from_secs(2));
    });
    drop(silent);
}
