//! Asynchronous DNS: host addresses (A/AAAA) and mail exchangers (MX).
//!
//! A small stub resolver that speaks the DNS wire protocol (RFC 1035) over
//! the runtime's own UDP sockets, with a TCP retry when an answer is
//! truncated. Nothing blocks a core: unlike [`std::net::ToSocketAddrs`],
//! a lookup waits on the ring like any other socket operation.
//!
//! The resolver reads its configuration the way the C library does on Unix:
//! name servers, `options timeout:`/`attempts:`, `search`/`domain` and
//! `ndots:` from `/etc/resolv.conf`, and fixed names from `/etc/hosts`.
//! Where neither exists (Windows), host lookups fall back to the system
//! resolver on the blocking pool, and MX lookups need
//! [`Resolver::with_nameservers`].
//!
//! ```no_run
//! # kinetio::block_on(async {
//! let addrs = kinetio::net::lookup_host("example.com", 25).await?;
//! let mx = kinetio::net::lookup_mx("example.com").await?;
//! # Ok::<(), std::io::Error>(())
//! # });
//! ```

use std::cell::Cell;
use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::Duration;

use super::{TcpStream, UdpSocket};

/// Largest UDP answer accepted (EDNS0 is not advertised, so servers keep to
/// 512 bytes; some send more anyway).
const UDP_MAX: usize = 1232;
/// Largest name accepted, in presentation form (RFC 1035 §2.3.4).
const NAME_MAX: usize = 253;
/// Compression pointers followed per name before giving up (loop guard).
const MAX_JUMPS: usize = 32;
/// Records read from one answer section before giving up.
const MAX_RECORDS: usize = 128;

const TYPE_A: u16 = 1;
const TYPE_CNAME: u16 = 5;
const TYPE_MX: u16 = 15;
const TYPE_AAAA: u16 = 28;
const CLASS_IN: u16 = 1;

/// One mail exchanger from an MX lookup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mx {
    /// Lower is tried first (RFC 5321 §5.1).
    pub preference: u16,
    /// Host name of the exchanger, without a trailing dot.
    pub exchange: String,
}

/// Resolver settings. Build one with [`Resolver::from_system`] or
/// [`Resolver::with_nameservers`]; the free functions use the system one.
#[derive(Debug, Clone)]
pub struct Resolver {
    nameservers: Vec<SocketAddr>,
    search: Vec<String>,
    ndots: usize,
    timeout: Duration,
    attempts: usize,
    hosts: Vec<(String, IpAddr)>,
}

impl Resolver {
    /// The system configuration: `/etc/resolv.conf` and `/etc/hosts` on
    /// Unix. With no name servers configured, host lookups use the system
    /// resolver on the blocking pool.
    pub fn from_system() -> Resolver {
        let mut r = Resolver::with_nameservers(Vec::new());
        // Absent on Windows; there the system resolver is used instead.
        if let Ok(text) = std::fs::read_to_string("/etc/resolv.conf") {
            r.apply_resolv_conf(&text);
        }
        if let Ok(text) = std::fs::read_to_string("/etc/hosts") {
            r.hosts = parse_hosts(&text);
        }
        r
    }

    /// A resolver that asks only `nameservers` (port 53 unless given),
    /// with the default timeout (5 s per try) and 2 attempts.
    pub fn with_nameservers(nameservers: Vec<SocketAddr>) -> Resolver {
        Resolver {
            nameservers,
            search: Vec::new(),
            ndots: 1,
            timeout: Duration::from_secs(5),
            attempts: 2,
            hosts: Vec::new(),
        }
    }

    /// Time to wait for one server's answer before trying the next.
    pub fn timeout(mut self, timeout: Duration) -> Resolver {
        self.timeout = timeout;
        self
    }

    /// Rounds over the server list before failing (at least 1).
    pub fn attempts(mut self, attempts: usize) -> Resolver {
        self.attempts = attempts.max(1);
        self
    }

    /// The configured name servers.
    pub fn nameservers(&self) -> &[SocketAddr] {
        &self.nameservers
    }

    fn apply_resolv_conf(&mut self, text: &str) {
        for line in text.lines() {
            let line = line.split(['#', ';']).next().unwrap_or("");
            let mut words = line.split_whitespace();
            match words.next() {
                Some("nameserver") => {
                    if let Some(ip) = words
                        .next()
                        .and_then(|w| w.split('%').next()?.parse::<IpAddr>().ok())
                    {
                        if self.nameservers.len() < 3 {
                            self.nameservers.push(SocketAddr::new(ip, 53));
                        }
                    }
                }
                Some("domain") => {
                    if let Some(d) = words.next() {
                        self.search = vec![d.trim_end_matches('.').to_owned()];
                    }
                }
                Some("search") => {
                    self.search = words
                        .take(6)
                        .map(|d| d.trim_end_matches('.').to_owned())
                        .collect();
                }
                Some("options") => {
                    for opt in words {
                        if let Some(v) = opt.strip_prefix("ndots:").and_then(|v| v.parse().ok()) {
                            self.ndots = usize::min(v, 15);
                        } else if let Some(v) =
                            opt.strip_prefix("timeout:").and_then(|v| v.parse().ok())
                        {
                            self.timeout = Duration::from_secs(u64::clamp(v, 1, 30));
                        } else if let Some(v) =
                            opt.strip_prefix("attempts:").and_then(|v| v.parse().ok())
                        {
                            self.attempts = usize::clamp(v, 1, 5);
                        }
                    }
                }
                _ => {}
            }
        }
    }

    /// Addresses for `host`, each with `port`. IPv4 first, then IPv6. An
    /// IP literal is returned as is, and `/etc/hosts` is checked before DNS.
    pub async fn lookup_host(&self, host: &str, port: u16) -> io::Result<Vec<SocketAddr>> {
        let host = host.trim_end_matches('.');
        let bare = host
            .strip_prefix('[')
            .and_then(|h| h.strip_suffix(']'))
            .unwrap_or(host);
        if let Ok(ip) = bare.parse::<IpAddr>() {
            return Ok(vec![SocketAddr::new(ip, port)]);
        }
        check_name(host)?;
        let from_hosts: Vec<SocketAddr> = self
            .hosts
            .iter()
            .filter(|(n, _)| n.eq_ignore_ascii_case(host))
            .map(|&(_, ip)| SocketAddr::new(ip, port))
            .collect();
        if !from_hosts.is_empty() {
            return Ok(from_hosts);
        }
        if self.nameservers.is_empty() {
            return system_lookup(host, port).await;
        }
        let mut last = not_found(host);
        for name in self.candidates(host) {
            let mut out = Vec::new();
            let v4 = self.query(&name, TYPE_A).await;
            if let Ok(ans) = &v4 {
                out.extend(ans.addrs.iter().map(|&ip| SocketAddr::new(ip, port)));
            }
            let v6 = self.query(&name, TYPE_AAAA).await;
            if let Ok(ans) = &v6 {
                out.extend(ans.addrs.iter().map(|&ip| SocketAddr::new(ip, port)));
            }
            if !out.is_empty() {
                return Ok(out);
            }
            last = match (v4, v6) {
                (Err(e), _) | (_, Err(e)) if e.kind() != io::ErrorKind::NotFound => e,
                _ => not_found(host),
            };
        }
        Err(last)
    }

    /// Mail exchangers for `domain`, sorted by preference. When the domain
    /// has no MX records but exists, returns the domain itself at
    /// preference 0 (the implicit MX of RFC 5321 §5.1). A "null MX"
    /// (RFC 7505: one record with exchange `.`) gives an empty list.
    pub async fn lookup_mx(&self, domain: &str) -> io::Result<Vec<Mx>> {
        let domain = domain.trim_end_matches('.');
        check_name(domain)?;
        if self.nameservers.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "no DNS name servers configured; use Resolver::with_nameservers",
            ));
        }
        let ans = self.query(domain, TYPE_MX).await?;
        let mut mx = ans.mx;
        if mx.is_empty() {
            return Ok(vec![Mx {
                preference: 0,
                exchange: domain.to_owned(),
            }]);
        }
        if mx.len() == 1 && mx.first().is_some_and(|m| m.exchange.is_empty()) {
            return Ok(Vec::new());
        }
        mx.retain(|m| !m.exchange.is_empty());
        mx.sort_by_key(|m| m.preference);
        Ok(mx)
    }

    /// Names to try for `host`: as given first when it has `ndots` dots or
    /// more, then with each search domain, then as given.
    fn candidates(&self, host: &str) -> Vec<String> {
        let dots = host.bytes().filter(|&c| c == b'.').count();
        let mut out = Vec::with_capacity(self.search.len() + 1);
        if dots >= self.ndots || self.search.is_empty() {
            out.push(host.to_owned());
        }
        for d in &self.search {
            let full = format!("{host}.{d}");
            if full.len() <= NAME_MAX {
                out.push(full);
            }
        }
        if !out.iter().any(|n| n == host) {
            out.push(host.to_owned());
        }
        out
    }

    async fn query(&self, name: &str, qtype: u16) -> io::Result<Answer> {
        let mut last = io::Error::new(io::ErrorKind::TimedOut, "DNS query timed out");
        for _ in 0..self.attempts {
            for &server in &self.nameservers {
                let id = next_id();
                let q = build_query(id, name, qtype)?;
                match self.ask_udp(server, &q).await {
                    Ok(resp) => match parse_answer(&resp, id, name, qtype) {
                        Ok(a) if a.truncated => match self.ask_tcp(server, &q).await {
                            Ok(resp) => match parse_answer(&resp, id, name, qtype) {
                                Ok(a) => return Ok(a),
                                Err(e) => last = e,
                            },
                            Err(e) => last = e,
                        },
                        Ok(a) => return Ok(a),
                        // A definite "no such name" from a server is final.
                        Err(e) if e.kind() == io::ErrorKind::NotFound => return Err(e),
                        Err(e) => last = e,
                    },
                    Err(e) => last = e,
                }
            }
        }
        Err(last)
    }

    async fn ask_udp(&self, server: SocketAddr, q: &[u8]) -> io::Result<Vec<u8>> {
        let local: SocketAddr = match server {
            SocketAddr::V4(_) => (Ipv4Addr::UNSPECIFIED, 0).into(),
            SocketAddr::V6(_) => (Ipv6Addr::UNSPECIFIED, 0).into(),
        };
        let sock = UdpSocket::bind(local)?;
        sock.connect(server)?;
        let (r, _) = sock.send(q.to_vec()).await;
        r?;
        let deadline = std::time::Instant::now() + self.timeout;
        loop {
            let left = deadline.saturating_duration_since(std::time::Instant::now());
            let buf = Vec::with_capacity(UDP_MAX);
            let (r, buf) = crate::time::timeout(left, sock.recv(buf))
                .await
                .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "DNS query timed out"))?;
            let n = r?;
            // Ignore stray datagrams that cannot be this answer; the ID and
            // question are checked by the parser.
            if n >= 12 {
                return Ok(buf);
            }
        }
    }

    async fn ask_tcp(&self, server: SocketAddr, q: &[u8]) -> io::Result<Vec<u8>> {
        let work = async {
            let stream = TcpStream::connect(server).await?;
            let len = u16::try_from(q.len()).map_err(|_| invalid("query too long"))?;
            let mut msg = Vec::with_capacity(q.len() + 2);
            msg.extend_from_slice(&len.to_be_bytes());
            msg.extend_from_slice(q);
            let (r, _) = stream.write_all(msg).await;
            r?;
            let mut buf = Vec::with_capacity(2 + 65535);
            loop {
                if let Ok(len) = u16_at(&buf, 0) {
                    let want = usize::from(len) + 2;
                    if buf.len() >= want {
                        buf.truncate(want);
                        buf.drain(..2);
                        return Ok(buf);
                    }
                }
                let (r, b) = stream.read(buf).await;
                buf = b;
                if r? == 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "DNS server closed the connection",
                    ));
                }
            }
        };
        crate::time::timeout(self.timeout, work)
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "DNS query timed out"))?
    }
}

thread_local! {
    static SYSTEM: Resolver = Resolver::from_system();
    static ID: Cell<u64> = const { Cell::new(0) };
}

/// Addresses for `host`, each with `port`, using the system configuration.
/// See [`Resolver::lookup_host`].
pub async fn lookup_host(host: &str, port: u16) -> io::Result<Vec<SocketAddr>> {
    let r = SYSTEM.with(Resolver::clone);
    r.lookup_host(host, port).await
}

/// Mail exchangers for `domain`, using the system configuration. See
/// [`Resolver::lookup_mx`].
pub async fn lookup_mx(domain: &str) -> io::Result<Vec<Mx>> {
    let r = SYSTEM.with(Resolver::clone);
    r.lookup_mx(domain).await
}

async fn system_lookup(host: &str, port: u16) -> io::Result<Vec<SocketAddr>> {
    use std::net::ToSocketAddrs;
    let host = host.to_owned();
    crate::spawn_blocking(move || {
        (host.as_str(), port)
            .to_socket_addrs()
            .map(|i| i.collect::<Vec<_>>())
    })
    .await
}

/// A query ID that is hard to guess (it is part of what protects a stub
/// resolver from spoofed answers): a per-thread random key hashed with a
/// counter.
fn next_id() -> u16 {
    ID.with(|c| {
        let n = c.get().wrapping_add(1);
        c.set(n);
        let mut h = RandomState::new().build_hasher();
        h.write_u64(n);
        h.finish() as u16
    })
}

fn invalid(msg: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, msg)
}

fn bad(msg: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg)
}

fn not_found(host: &str) -> io::Error {
    io::Error::new(io::ErrorKind::NotFound, format!("no address for {host}"))
}

fn check_name(name: &str) -> io::Result<()> {
    if name.is_empty() || name.len() > NAME_MAX {
        return Err(invalid("bad DNS name length"));
    }
    for label in name.split('.') {
        if label.is_empty() || label.len() > 63 {
            return Err(invalid("bad DNS label"));
        }
        if !label
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_')
        {
            return Err(invalid(
                "DNS name has characters outside letters, digits, '-' and '_'",
            ));
        }
    }
    Ok(())
}

fn build_query(id: u16, name: &str, qtype: u16) -> io::Result<Vec<u8>> {
    check_name(name)?;
    let mut q = Vec::with_capacity(18 + name.len());
    q.extend_from_slice(&id.to_be_bytes());
    q.extend_from_slice(&[0x01, 0x00]); // RD
    q.extend_from_slice(&[0, 1, 0, 0, 0, 0, 0, 0]); // QD=1
    for label in name.split('.') {
        q.push(label.len() as u8);
        q.extend_from_slice(label.as_bytes());
    }
    q.push(0);
    q.extend_from_slice(&qtype.to_be_bytes());
    q.extend_from_slice(&CLASS_IN.to_be_bytes());
    Ok(q)
}

#[derive(Debug, Default)]
struct Answer {
    truncated: bool,
    addrs: Vec<IpAddr>,
    mx: Vec<Mx>,
}

fn u16_at(m: &[u8], at: usize) -> io::Result<u16> {
    match (m.get(at), m.get(at + 1)) {
        (Some(&a), Some(&b)) => Ok(u16::from_be_bytes([a, b])),
        _ => Err(bad("DNS answer cut short")),
    }
}

/// Read a (possibly compressed) name at `at`. Returns it lower-cased
/// without the trailing dot, and the offset just past it in the record.
fn read_name(m: &[u8], mut at: usize) -> io::Result<(String, usize)> {
    let mut out = String::new();
    let mut end = None;
    let mut jumps = 0;
    loop {
        let len = *m.get(at).ok_or_else(|| bad("DNS name cut short"))?;
        match len & 0xc0 {
            0x00 => {
                if len == 0 {
                    return Ok((out, end.unwrap_or(at + 1)));
                }
                let label = m
                    .get(at + 1..at + 1 + usize::from(len))
                    .ok_or_else(|| bad("DNS label cut short"))?;
                if !out.is_empty() {
                    out.push('.');
                }
                for &c in label {
                    // Names here are host names; anything else is kept
                    // escaped so it can never be mistaken for a real name.
                    if c.is_ascii_alphanumeric() || c == b'-' || c == b'_' {
                        out.push(char::from(c.to_ascii_lowercase()));
                    } else {
                        out.push_str(&format!("\\{c:03}"));
                    }
                }
                if out.len() > NAME_MAX + 64 {
                    return Err(bad("DNS name too long"));
                }
                at += 1 + usize::from(len);
            }
            0xc0 => {
                let ptr = usize::from(u16_at(m, at)? & 0x3fff);
                if end.is_none() {
                    end = Some(at + 2);
                }
                jumps += 1;
                if jumps > MAX_JUMPS || ptr >= m.len() {
                    return Err(bad("DNS name compression loop"));
                }
                at = ptr;
            }
            _ => return Err(bad("DNS name uses an unknown label type")),
        }
    }
}

fn parse_answer(m: &[u8], id: u16, qname: &str, qtype: u16) -> io::Result<Answer> {
    if u16_at(m, 0)? != id {
        return Err(bad("DNS answer for another query"));
    }
    let flags = u16_at(m, 2)?;
    if flags & 0x8000 == 0 {
        return Err(bad("DNS message is not an answer"));
    }
    let mut ans = Answer {
        truncated: flags & 0x0200 != 0,
        ..Answer::default()
    };
    match flags & 0x000f {
        0 => {}
        3 => {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("no such domain: {qname}"),
            ))
        }
        2 => return Err(io::Error::other("DNS server failure")),
        5 => {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "DNS query refused",
            ))
        }
        _ => return Err(bad("DNS error answer")),
    }
    if ans.truncated {
        return Ok(ans);
    }
    if u16_at(m, 4)? != 1 {
        return Err(bad("DNS answer does not echo one question"));
    }
    let an = usize::from(u16_at(m, 6)?);
    let (qn, mut at) = read_name(m, 12)?;
    if !qn.eq_ignore_ascii_case(qname) || u16_at(m, at)? != qtype || u16_at(m, at + 2)? != CLASS_IN
    {
        return Err(bad("DNS answer is for another question"));
    }
    at += 4;
    // Follow CNAMEs inside the answer: only records for the queried name or
    // a name it aliases to count.
    let mut owner = qname.to_ascii_lowercase();
    for _ in 0..an.min(MAX_RECORDS) {
        let (name, next) = read_name(m, at)?;
        let rtype = u16_at(m, next)?;
        let class = u16_at(m, next + 2)?;
        let rdlen = usize::from(u16_at(m, next + 8)?);
        let rd_at = next + 10;
        let rdata = m
            .get(rd_at..rd_at + rdlen)
            .ok_or_else(|| bad("DNS record cut short"))?;
        at = rd_at + rdlen;
        if class != CLASS_IN || name != owner {
            continue;
        }
        match rtype {
            TYPE_CNAME => owner = read_name(m, rd_at)?.0,
            TYPE_A if qtype == TYPE_A => {
                if let Ok(b) = <[u8; 4]>::try_from(rdata) {
                    ans.addrs.push(IpAddr::from(b));
                }
            }
            TYPE_AAAA if qtype == TYPE_AAAA => {
                if let Ok(b) = <[u8; 16]>::try_from(rdata) {
                    ans.addrs.push(IpAddr::from(b));
                }
            }
            TYPE_MX if qtype == TYPE_MX && rdlen >= 3 => {
                let preference = u16_at(m, rd_at)?;
                let (exchange, _) = read_name(m, rd_at + 2)?;
                ans.mx.push(Mx {
                    preference,
                    exchange,
                });
            }
            _ => {}
        }
    }
    Ok(ans)
}

fn parse_hosts(text: &str) -> Vec<(String, IpAddr)> {
    let mut out = Vec::new();
    for line in text.lines() {
        let line = line.split('#').next().unwrap_or("");
        let mut words = line.split_whitespace();
        let Some(ip) = words
            .next()
            .and_then(|w| w.split('%').next()?.parse::<IpAddr>().ok())
        else {
            continue;
        };
        for name in words {
            if out.len() < 4096 {
                out.push((name.trim_end_matches('.').to_owned(), ip));
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn answer(
        id: u16,
        q: &str,
        qtype: u16,
        records: &[(&[u8], u16, &[u8])],
        rcode: u8,
        tc: bool,
    ) -> Vec<u8> {
        let mut m = build_query(id, q, qtype).unwrap();
        m[2] = 0x81 | if tc { 0x02 } else { 0 };
        m[3] = 0x80 | rcode;
        m[7] = records.len() as u8;
        for (name, t, rdata) in records {
            m.extend_from_slice(name);
            m.extend_from_slice(&t.to_be_bytes());
            m.extend_from_slice(&CLASS_IN.to_be_bytes());
            m.extend_from_slice(&300u32.to_be_bytes());
            m.extend_from_slice(&(rdata.len() as u16).to_be_bytes());
            m.extend_from_slice(rdata);
        }
        m
    }

    const PTR_Q: &[u8] = &[0xc0, 12];

    #[test]
    fn parses_a_aaaa_and_mx() {
        let m = answer(
            7,
            "example.com",
            TYPE_A,
            &[(PTR_Q, TYPE_A, &[1, 2, 3, 4])],
            0,
            false,
        );
        assert_eq!(
            parse_answer(&m, 7, "example.com", TYPE_A).unwrap().addrs,
            vec![IpAddr::from([1, 2, 3, 4])]
        );

        let v6 = [0x20, 1, 0xd, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1];
        let m = answer(
            8,
            "example.com",
            TYPE_AAAA,
            &[(PTR_Q, TYPE_AAAA, &v6)],
            0,
            false,
        );
        assert_eq!(
            parse_answer(&m, 8, "example.com", TYPE_AAAA).unwrap().addrs,
            vec![IpAddr::from(v6)]
        );

        // MX 10 mail.<ptr to example.com>
        let rd = [0, 10, 4, b'm', b'a', b'i', b'l', 0xc0, 12];
        let m = answer(
            9,
            "example.com",
            TYPE_MX,
            &[(PTR_Q, TYPE_MX, &rd)],
            0,
            false,
        );
        let a = parse_answer(&m, 9, "example.com", TYPE_MX).unwrap();
        assert_eq!(
            a.mx,
            vec![Mx {
                preference: 10,
                exchange: "mail.example.com".into()
            }]
        );
    }

    #[test]
    fn follows_cname_and_ignores_other_owners() {
        // example.com CNAME www.example.com; www A 5.6.7.8; other A 9.9.9.9
        let cname = [3, b'w', b'w', b'w', 0xc0, 12];
        let www = [3, b'w', b'w', b'w', 0xc0, 12];
        let other: &[u8] = &[5, b'o', b't', b'h', b'e', b'r', 0];
        let m = answer(
            1,
            "example.com",
            TYPE_A,
            &[
                (PTR_Q, TYPE_CNAME, &cname),
                (&www, TYPE_A, &[5, 6, 7, 8]),
                (other, TYPE_A, &[9, 9, 9, 9]),
            ],
            0,
            false,
        );
        assert_eq!(
            parse_answer(&m, 1, "example.com", TYPE_A).unwrap().addrs,
            vec![IpAddr::from([5, 6, 7, 8])]
        );
    }

    #[test]
    fn rejects_mismatches_and_errors() {
        let m = answer(1, "example.com", TYPE_A, &[], 0, false);
        assert!(
            parse_answer(&m, 2, "example.com", TYPE_A).is_err(),
            "wrong id"
        );
        assert!(
            parse_answer(&m, 1, "example.org", TYPE_A).is_err(),
            "wrong question"
        );
        assert!(
            parse_answer(&m, 1, "example.com", TYPE_MX).is_err(),
            "wrong type"
        );
        let nx = answer(1, "example.com", TYPE_A, &[], 3, false);
        assert_eq!(
            parse_answer(&nx, 1, "example.com", TYPE_A)
                .unwrap_err()
                .kind(),
            io::ErrorKind::NotFound
        );
        let tc = answer(1, "example.com", TYPE_A, &[], 0, true);
        assert!(
            parse_answer(&tc, 1, "example.com", TYPE_A)
                .unwrap()
                .truncated
        );
    }

    #[test]
    fn compression_loops_and_garbage_do_not_panic() {
        let mut m = answer(
            1,
            "example.com",
            TYPE_A,
            &[(&[0xc0, 0x1d], TYPE_A, &[1, 2, 3, 4])],
            0,
            false,
        );
        // Point the record name at itself.
        let at = m.len() - 16;
        m[at] = 0xc0;
        m[at + 1] = at as u8;
        let _ = parse_answer(&m, 1, "example.com", TYPE_A);
        let mut x = 0x9e37_79b9_7f4a_7c15u64;
        for len in 0..300 {
            for _ in 0..50 {
                let mut g = m.clone();
                g.resize(len.min(g.len()), 0);
                for b in g.iter_mut() {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    if x % 7 == 0 {
                        *b = x as u8;
                    }
                }
                let _ = parse_answer(&g, 1, "example.com", TYPE_A);
                let _ = parse_answer(&g, u16_at(&g, 0).unwrap_or(0), "example.com", TYPE_MX);
            }
        }
    }

    #[test]
    fn resolv_conf_and_hosts() {
        let mut r = Resolver::with_nameservers(Vec::new());
        r.apply_resolv_conf(
            "# comment\nnameserver 10.0.0.1\nnameserver fe80::1%eth0\nsearch corp.example. lab.example\noptions ndots:2 timeout:3 attempts:4\n",
        );
        assert_eq!(r.nameservers.len(), 2);
        assert_eq!(r.search, vec!["corp.example", "lab.example"]);
        assert_eq!(
            (r.ndots, r.timeout, r.attempts),
            (2, Duration::from_secs(3), 4)
        );
        assert_eq!(
            r.candidates("db"),
            vec!["db.corp.example", "db.lab.example", "db"]
        );
        assert_eq!(
            r.candidates("a.b.c"),
            vec!["a.b.c", "a.b.c.corp.example", "a.b.c.lab.example"]
        );
        let h = parse_hosts("127.0.0.1 localhost loopback # x\n::1 localhost\nbad line\n");
        assert_eq!(h.len(), 3);
    }

    #[test]
    fn names_are_checked() {
        assert!(check_name("mail.example.com").is_ok());
        assert!(check_name("").is_err());
        assert!(check_name("a..b").is_err());
        assert!(check_name("evil\0.com").is_err());
        assert!(check_name(&"a".repeat(64)).is_err());
    }
}
