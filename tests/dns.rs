//! The DNS resolver against a fake server on loopback (UDP, and TCP after a
//! truncated answer).

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, UdpSocket};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use kinetio::net::{Mx, Resolver, Txt};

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
        ("test", 16) => vec![(16, txt(&[b"v=spf1 mx -all"]))],
        ("_dmarc.test", 16) => vec![(16, txt(&[b"v=DMARC1; p=reject"]))],
        // A 2048-bit DKIM key: two strings, too long for a 512-byte answer.
        ("s1._domainkey.test", 16) => vec![(16, txt(&[&[b'A'; 255], &[b'B'; 150]]))],
        _ => vec![],
    }
}

fn txt(strings: &[&[u8]]) -> Vec<u8> {
    let mut rd = Vec::new();
    for s in strings {
        rd.push(s.len() as u8);
        rd.extend_from_slice(s);
    }
    rd
}

fn nxdomain(q: &[u8]) -> bool {
    qname(q).starts_with("none.")
}

/// A UDP server that answers like `fake_server` and counts the questions.
fn counting_server() -> (SocketAddr, Arc<AtomicUsize>) {
    let udp = UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr = udp.local_addr().unwrap();
    let n = Arc::new(AtomicUsize::new(0));
    let seen = n.clone();
    std::thread::spawn(move || {
        let mut buf = [0u8; 512];
        while let Ok((len, from)) = udp.recv_from(&mut buf) {
            seen.fetch_add(1, Ordering::SeqCst);
            let q = &buf[..len];
            let _ = udp.send_to(&reply(q, &records(q), false), from);
        }
    });
    (addr, n)
}

/// Serve UDP queries (answering `big.test` with TC set) and TCP retries.
fn fake_server() -> SocketAddr {
    // A UDP port whose TCP twin is free too: another process may hold it.
    let (udp, addr, tcp) = (0..100)
        .find_map(|_| {
            let udp = UdpSocket::bind("127.0.0.1:0").ok()?;
            let addr = udp.local_addr().ok()?;
            let tcp = TcpListener::bind(addr).ok()?;
            Some((udp, addr, tcp))
        })
        .expect("no port free for both UDP and TCP");
    std::thread::spawn(move || {
        let mut buf = [0u8; 512];
        while let Ok((n, from)) = udp.recv_from(&mut buf) {
            let q = &buf[..n];
            let mut r = reply(q, &records(q), q.len() + 16 + 400 > 512);
            if nxdomain(q) {
                r[3] |= 3;
            }
            let _ = udp.send_to(&r, from);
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
fn resolves_txt_records() {
    let server = fake_server();
    let r = Resolver::with_nameservers(vec![server]).timeout(Duration::from_secs(2));
    kinetio::block_on(async move {
        let spf = r.lookup_txt("test.").await.unwrap();
        assert_eq!(spf, vec![Txt::from_strings(&["v=spf1 mx -all"]).unwrap()]);
        let dmarc = r.lookup_txt("_dmarc.test").await.unwrap();
        assert_eq!(dmarc[0].to_string_lossy(), "v=DMARC1; p=reject");

        // Truncated over UDP, completed over TCP.
        let dkim = r.lookup_txt("s1._domainkey.test").await.unwrap();
        assert_eq!(dkim.len(), 1);
        assert_eq!(dkim[0].strings().count(), 2);
        assert_eq!(dkim[0].data().len(), 405);

        // Exists with no TXT records, versus does not exist.
        assert_eq!(r.lookup_txt("mail.test").await.unwrap(), vec![]);
        assert_eq!(
            r.lookup_txt("none.test").await.unwrap_err().kind(),
            std::io::ErrorKind::NotFound
        );
        assert!(r.lookup_txt("bad name").await.is_err());
    });

    let none = Resolver::with_nameservers(Vec::new());
    kinetio::block_on(async move {
        assert_eq!(
            none.lookup_txt("test").await.unwrap_err().kind(),
            std::io::ErrorKind::Unsupported
        );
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

#[test]
fn cached_answers_skip_the_network() {
    let (server, asked) = counting_server();
    let r = Resolver::with_nameservers(vec![server]).timeout(Duration::from_secs(2));
    kinetio::block_on(async move {
        for _ in 0..3 {
            assert_eq!(r.lookup_txt("_dmarc.test").await.unwrap().len(), 1);
            assert_eq!(r.lookup_mx("test").await.unwrap().len(), 2);
            assert_eq!(r.lookup_host("mail.test", 25).await.unwrap().len(), 2);
        }
        // TXT, MX, A and AAAA once each.
        assert_eq!(asked.load(Ordering::SeqCst), 4);

        // A clone shares the cache.
        let c = r.clone();
        c.lookup_txt("_dmarc.test").await.unwrap();
        assert_eq!(asked.load(Ordering::SeqCst), 4);

        // With the cache off, every lookup asks.
        let off = r.clone().max_cache_ttl(Duration::ZERO);
        off.lookup_txt("_dmarc.test").await.unwrap();
        off.lookup_txt("_dmarc.test").await.unwrap();
        assert_eq!(asked.load(Ordering::SeqCst), 6);
    });
}

/// Anyone who can send to the resolver's port can race the real answer.
/// Datagrams that do not match the question are not the server's answer and
/// must not end the wait for it.
#[test]
fn forged_answers_do_not_end_a_lookup() {
    let udp = UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr = udp.local_addr().unwrap();
    std::thread::spawn(move || {
        let mut buf = [0u8; 512];
        while let Ok((n, from)) = udp.recv_from(&mut buf) {
            let q = &buf[..n];
            let good = reply(q, &records(q), false);
            // Another ID, another question, a query instead of an answer,
            // and noise, all before the real answer.
            let mut id = good.clone();
            id[0] ^= 0x55;
            let mut question = good.clone();
            question[13] ^= 0x01;
            let mut query = good.clone();
            query[2] &= 0x7f;
            for bad in [
                &id[..],
                &question[..],
                &query[..],
                &[0u8; 40][..],
                &[1, 2][..],
            ] {
                let _ = udp.send_to(bad, from);
            }
            let _ = udp.send_to(&good, from);
        }
    });
    kinetio::block_on(async {
        let r = Resolver::with_nameservers(vec![addr])
            .attempts(1)
            .timeout(Duration::from_secs(3));
        let found = r.lookup_host("mail.test", 25).await.unwrap();
        assert!(
            found.contains(&"127.0.0.7:25".parse().unwrap()),
            "{found:?}"
        );
    });
}

/// Guessing the ID takes many tries, so many wrong answers mean someone is
/// trying. The resolver then asks over TCP, which cannot be raced that way.
#[test]
fn a_flood_of_forged_answers_makes_the_resolver_use_tcp() {
    // A UDP port whose TCP twin is free too: another process may hold it.
    let (udp, addr, tcp) = (0..100)
        .find_map(|_| {
            let udp = UdpSocket::bind("127.0.0.1:0").ok()?;
            let addr = udp.local_addr().ok()?;
            let tcp = TcpListener::bind(addr).ok()?;
            Some((udp, addr, tcp))
        })
        .expect("no port free for both UDP and TCP");
    std::thread::spawn(move || {
        let mut buf = [0u8; 512];
        while let Ok((n, from)) = udp.recv_from(&mut buf) {
            let q = &buf[..n];
            // Forged: another address, and never the right ID. Twice as many
            // as the resolver puts up with, but no more: two questions come at
            // once, and FreeBSD queues 256 packets for all of loopback, then
            // drops what the tests next to this one wait for.
            let mut forged = reply(q, &[(1, vec![6, 6, 6, 6])], false);
            for guess in 1..=32u8 {
                forged[1] = q[1] ^ guess;
                let _ = udp.send_to(&forged, from);
            }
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
    kinetio::block_on(async {
        let r = Resolver::with_nameservers(vec![addr])
            .attempts(1)
            .timeout(Duration::from_secs(3));
        let start = std::time::Instant::now();
        let found = r.lookup_host("mail.test", 25).await.unwrap();
        assert!(
            found.contains(&"127.0.0.7:25".parse().unwrap()),
            "{found:?}"
        );
        assert!(start.elapsed() < Duration::from_secs(2), "waited for UDP");
    });
}

#[test]
fn an_endless_timeout_is_allowed() {
    kinetio::block_on(async {
        let (addr, _) = counting_server();
        let r = Resolver::with_nameservers(vec![addr])
            .timeout(Duration::MAX)
            .max_cache_ttl(Duration::MAX);
        let found = r.lookup_host("mail.test", 25).await.unwrap();
        assert!(!found.is_empty());
    });
}
