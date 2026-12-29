//! Asynchronous DNS: host addresses (A/AAAA), mail exchangers (MX) and
//! text records (TXT, for SPF, DKIM and DMARC).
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
//! resolver on the blocking pool, and MX and TXT lookups need
//! [`Resolver::with_nameservers`].
//!
//! ```no_run
//! # kinetio::block_on(async {
//! let addrs = kinetio::net::lookup_host("example.com", 25).await?;
//! let mx = kinetio::net::lookup_mx("example.com").await?;
//! let dmarc = kinetio::net::lookup_txt("_dmarc.example.com").await?;
//! # Ok::<(), std::io::Error>(())
//! # });
//! ```

use std::borrow::Cow;
use std::cell::{Cell, RefCell};
use std::collections::hash_map::RandomState;
use std::collections::HashMap;
use std::hash::{BuildHasher, Hasher};
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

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
/// Datagrams that do not answer the question, before it is asked over TCP.
/// Whoever sends that many is guessing the ID of the query (RFC 5452 §9.3).
const MAX_FORGED: usize = 16;

const TYPE_A: u16 = 1;
const TYPE_CNAME: u16 = 5;
const TYPE_SOA: u16 = 6;
const TYPE_MX: u16 = 15;
const TYPE_TXT: u16 = 16;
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

/// One TXT record: the character-strings of its data, in order
/// (RFC 1035 §3.3.14). Each string is at most 255 bytes, so long values
/// such as DKIM keys arrive split over several of them.
///
/// The record is kept as its raw data in one buffer; reading it
/// ([`Txt::strings`], and [`Txt::data`] for the usual one-string record)
/// allocates nothing.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Txt {
    /// Length-prefixed strings, checked when the answer was parsed.
    raw: Vec<u8>,
}

impl Txt {
    /// A record made of `strings`, for tests and for callers that build
    /// answers. `None` when a string is longer than 255 bytes.
    pub fn from_strings<S: AsRef<[u8]>>(strings: &[S]) -> Option<Txt> {
        let mut raw = Vec::with_capacity(strings.iter().map(|s| s.as_ref().len() + 1).sum());
        for s in strings {
            let s = s.as_ref();
            raw.push(u8::try_from(s.len()).ok()?);
            raw.extend_from_slice(s);
        }
        Some(Txt { raw })
    }

    /// The strings as sent, bytes not checked for any encoding.
    pub fn strings(&self) -> TxtStrings<'_> {
        TxtStrings { rest: &self.raw }
    }

    /// The strings joined with nothing between them, the way SPF
    /// (RFC 7208 §3.3), DKIM (RFC 6376 §3.6.2.2) and DMARC read a record.
    /// Borrowed, with no allocation, when the record holds one string.
    pub fn data(&self) -> Cow<'_, [u8]> {
        let mut it = self.strings();
        match (it.next(), it.next()) {
            (None, _) => Cow::Borrowed(&[]),
            (Some(one), None) => Cow::Borrowed(one),
            _ => Cow::Owned(self.strings().flatten().copied().collect()),
        }
    }

    /// [`Txt::data`] as text, with any bytes that are not UTF-8 replaced
    /// by U+FFFD.
    pub fn to_string_lossy(&self) -> Cow<'_, str> {
        match self.data() {
            Cow::Borrowed(b) => String::from_utf8_lossy(b),
            Cow::Owned(v) => Cow::Owned(String::from_utf8_lossy(&v).into_owned()),
        }
    }
}

/// The strings of a [`Txt`] record, from [`Txt::strings`].
#[derive(Debug, Clone)]
pub struct TxtStrings<'a> {
    rest: &'a [u8],
}

impl<'a> Iterator for TxtStrings<'a> {
    type Item = &'a [u8];

    fn next(&mut self) -> Option<&'a [u8]> {
        let (&len, rest) = self.rest.split_first()?;
        let len = usize::from(len);
        // Checked at parse time; a short tail ends the iteration.
        let s = rest.get(..len)?;
        self.rest = rest.get(len..).unwrap_or_default();
        Some(s)
    }
}

/// Resolver settings. Build one with [`Resolver::from_system`] or
/// [`Resolver::with_nameservers`]; the free functions use the system one.
///
/// Answers are cached on each core for as long as their TTL says (capped
/// by [`Resolver::max_cache_ttl`]), including "no such name" and "no such
/// record" answers when the server sends the zone's SOA (RFC 2308). A
/// cached lookup sends nothing on the network. Cloning a resolver is
/// cheap and shares its cache.
#[derive(Debug, Clone)]
pub struct Resolver {
    nameservers: Arc<[SocketAddr]>,
    search: Arc<[String]>,
    ndots: usize,
    timeout: Duration,
    attempts: usize,
    hosts: Arc<[(String, IpAddr)]>,
    /// Identifies this configuration's answers in the per-core cache.
    cache_id: u64,
    max_ttl: Duration,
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
            r.hosts = parse_hosts(&text).into();
        }
        r
    }

    /// A resolver that asks only `nameservers` (port 53 unless given),
    /// with the default timeout (5 s per try) and 2 attempts.
    pub fn with_nameservers(nameservers: Vec<SocketAddr>) -> Resolver {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        Resolver {
            nameservers: nameservers.into(),
            search: Arc::new([]),
            ndots: 1,
            timeout: Duration::from_secs(5),
            attempts: 2,
            hosts: Arc::new([]),
            cache_id: NEXT.fetch_add(1, Ordering::Relaxed),
            max_ttl: Duration::from_secs(3600),
        }
    }

    /// Longest time an answer is kept in the per-core cache, whatever its
    /// TTL (default one hour). [`Duration::ZERO`] turns the cache off.
    pub fn max_cache_ttl(mut self, max: Duration) -> Resolver {
        self.max_ttl = max;
        self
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
        let mut nameservers = self.nameservers.to_vec();
        let mut search = self.search.to_vec();
        for line in text.lines() {
            let line = line.split(['#', ';']).next().unwrap_or("");
            let mut words = line.split_whitespace();
            match words.next() {
                Some("nameserver") => {
                    if let Some(ip) = words
                        .next()
                        .and_then(|w| w.split('%').next()?.parse::<IpAddr>().ok())
                    {
                        if nameservers.len() < 3 {
                            nameservers.push(SocketAddr::new(ip, 53));
                        }
                    }
                }
                Some("domain") => {
                    if let Some(d) = words.next() {
                        search = vec![d.trim_end_matches('.').to_owned()];
                    }
                }
                Some("search") => {
                    search = words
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
        self.nameservers = nameservers.into();
        self.search = search.into();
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
            // Both questions at once: one round trip, not two.
            let (v4, v6) = crate::join!(self.query(&name, TYPE_A), self.query(&name, TYPE_AAAA));
            if let Ok(ans) = &v4 {
                out.extend(ans.addrs.iter().map(|&ip| SocketAddr::new(ip, port)));
            }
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

    /// TXT records of `name`, in the order the server sent them. A name
    /// that exists but has no TXT records gives an empty list; a name that
    /// does not exist gives an error of kind [`io::ErrorKind::NotFound`]
    /// (SPF tells the two apart). The name is used as given: no search
    /// domains are tried.
    ///
    /// ```no_run
    /// # kinetio::block_on(async {
    /// let r = kinetio::net::Resolver::from_system();
    /// for rec in r.lookup_txt("example.com").await? {
    ///     let text = rec.to_string_lossy();
    ///     if text.starts_with("v=spf1 ") || text == "v=spf1" {
    ///         println!("SPF: {text}");
    ///     }
    /// }
    /// # Ok::<(), std::io::Error>(())
    /// # });
    /// ```
    pub async fn lookup_txt(&self, name: &str) -> io::Result<Vec<Txt>> {
        let name = name.trim_end_matches('.');
        check_name(name)?;
        if self.nameservers.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "no DNS name servers configured; use Resolver::with_nameservers",
            ));
        }
        Ok(self.query(name, TYPE_TXT).await?.txt)
    }

    /// Names to try for `host`: as given first when it has `ndots` dots or
    /// more, then with each search domain, then as given.
    fn candidates(&self, host: &str) -> Vec<String> {
        let dots = host.bytes().filter(|&c| c == b'.').count();
        let mut out = Vec::with_capacity(self.search.len() + 1);
        if dots >= self.ndots || self.search.is_empty() {
            out.push(host.to_owned());
        }
        for d in self.search.iter() {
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

    /// One question, answered from the per-core cache when it can be.
    async fn query(&self, name: &str, qtype: u16) -> io::Result<Answer> {
        let cache = !self.max_ttl.is_zero();
        let ans = match cache
            .then(|| cache_get(self.cache_id, qtype, name))
            .flatten()
        {
            Some(hit) => hit,
            None => {
                let ans = self.query_net(name, qtype).await?;
                if let (true, Some(ttl)) = (cache, ans.ttl) {
                    let ttl = Duration::from_secs(u64::from(ttl)).min(self.max_ttl);
                    cache_put(self.cache_id, qtype, name, ttl, &ans);
                }
                ans
            }
        };
        if ans.nxdomain {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("no such domain: {name}"),
            ));
        }
        Ok(ans)
    }

    async fn query_net(&self, name: &str, qtype: u16) -> io::Result<Answer> {
        let mut last = io::Error::new(io::ErrorKind::TimedOut, "DNS query timed out");
        for _ in 0..self.attempts {
            for &server in self.nameservers.iter() {
                let id = next_id();
                let q = build_query(id, name, qtype)?;
                let mut asked = match self.ask_udp(server, &q).await {
                    Ok(Some(resp)) => parse_answer(&resp, id, name, qtype).map(Some),
                    Ok(None) => Ok(None),
                    Err(e) => Err(e),
                };
                if matches!(&asked, Ok(a) if a.as_ref().map_or(true, |a| a.truncated)) {
                    asked = match self.ask_tcp(server, &q).await {
                        Ok(resp) => parse_answer(&resp, id, name, qtype).map(Some),
                        Err(e) => Err(e),
                    };
                }
                match asked {
                    // An answer, or a definite "no such name", is final.
                    Ok(Some(a)) => return Ok(a),
                    Ok(None) => {}
                    Err(e) => last = e,
                }
            }
        }
        Err(last)
    }

    /// Ask over UDP. `None` if so many datagrams came that are not the
    /// answer that somebody must be forging them.
    async fn ask_udp(&self, server: SocketAddr, q: &[u8]) -> io::Result<Option<Vec<u8>>> {
        let local: SocketAddr = match server {
            SocketAddr::V4(_) => (Ipv4Addr::UNSPECIFIED, 0).into(),
            SocketAddr::V6(_) => (Ipv6Addr::UNSPECIFIED, 0).into(),
        };
        let sock = UdpSocket::bind(local)?;
        sock.connect(server)?;
        let (r, _) = sock.send(q.to_vec()).await;
        r?;
        let deadline = crate::time::after(Instant::now(), self.timeout);
        let mut buf = Vec::with_capacity(UDP_MAX);
        for _ in 0..MAX_FORGED {
            buf.clear();
            let left = deadline.saturating_duration_since(Instant::now());
            let (r, b) = crate::time::timeout(left, sock.recv(buf))
                .await
                .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "DNS query timed out"))?;
            r?;
            if is_answer(&b, q) {
                return Ok(Some(b));
            }
            // Anyone can send us datagrams in the server's name. The real
            // answer may still come.
            buf = b;
        }
        Ok(None)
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
    static CACHE: RefCell<HashMap<u64, CacheEntry>> = RefCell::new(HashMap::new());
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

/// TXT records of `name`, using the system configuration. See
/// [`Resolver::lookup_txt`].
pub async fn lookup_txt(name: &str) -> io::Result<Vec<Txt>> {
    let r = SYSTEM.with(Resolver::clone);
    r.lookup_txt(name).await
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

#[derive(Debug, Default, Clone)]
struct Answer {
    truncated: bool,
    /// The server said the name does not exist (RCODE 3).
    nxdomain: bool,
    /// Seconds the answer may be cached: the smallest TTL of the records
    /// used, or for a negative answer the SOA's (RFC 2308 §5). `None`
    /// when it must not be cached.
    ttl: Option<u32>,
    addrs: Vec<IpAddr>,
    mx: Vec<Mx>,
    txt: Vec<Txt>,
}

impl Answer {
    fn is_empty(&self) -> bool {
        self.addrs.is_empty() && self.mx.is_empty() && self.txt.is_empty()
    }
}

/// Answers kept per core.
const CACHE_MAX: usize = 1024;

#[derive(Debug)]
struct CacheEntry {
    id: u64,
    qtype: u16,
    name: String,
    expires: Instant,
    answer: Answer,
}

fn cache_key(id: u64, qtype: u16, name: &str) -> u64 {
    let mut h = std::hash::DefaultHasher::new();
    h.write_u64(id);
    h.write_u16(qtype);
    for b in name.bytes() {
        h.write_u8(b.to_ascii_lowercase());
    }
    h.finish()
}

fn cache_get(id: u64, qtype: u16, name: &str) -> Option<Answer> {
    let key = cache_key(id, qtype, name);
    CACHE.with(|c| {
        let mut c = c.borrow_mut();
        let e = c.get(&key)?;
        if e.id != id || e.qtype != qtype || !e.name.eq_ignore_ascii_case(name) {
            return None;
        }
        if e.expires <= Instant::now() {
            c.remove(&key);
            return None;
        }
        Some(e.answer.clone())
    })
}

fn cache_put(id: u64, qtype: u16, name: &str, ttl: Duration, answer: &Answer) {
    if ttl.is_zero() {
        return;
    }
    let key = cache_key(id, qtype, name);
    let now = Instant::now();
    CACHE.with(|c| {
        let mut c = c.borrow_mut();
        if c.len() >= CACHE_MAX && !c.contains_key(&key) {
            c.retain(|_, e| e.expires > now);
            if c.len() >= CACHE_MAX {
                if let Some(&k) = c.keys().next() {
                    c.remove(&k);
                }
            }
        }
        c.insert(
            key,
            CacheEntry {
                id,
                qtype,
                name: name.to_owned(),
                expires: crate::time::after(now, ttl),
                answer: answer.clone(),
            },
        );
    });
}

fn u32_at(m: &[u8], at: usize) -> io::Result<u32> {
    let hi = u16_at(m, at)?;
    let lo = u16_at(m, at + 2)?;
    Ok(u32::from(hi) << 16 | u32::from(lo))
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

/// Whether the message `m` answers the query `q`: it has the same ID, and
/// repeats the question. Some servers leave that out when they refuse.
fn is_answer(m: &[u8], q: &[u8]) -> bool {
    let is_response = m.get(2).is_some_and(|flags| flags & 0x80 != 0);
    let question = q.get(12..);
    is_response
        && m.get(..2) == q.get(..2)
        && match u16_at(m, 4) {
            Ok(0) => true,
            // Letters may come back in the other case.
            Ok(_) => m
                .get(12..q.len())
                .zip(question)
                .is_some_and(|(m, q)| m.eq_ignore_ascii_case(q)),
            Err(_) => false,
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
        3 => ans.nxdomain = true,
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
        if ans.nxdomain {
            // Final either way; without the question it is not cached.
            return Ok(ans);
        }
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
    let mut min_ttl = u32::MAX;
    for _ in 0..an.min(MAX_RECORDS) {
        let (name, next) = read_name(m, at)?;
        let rtype = u16_at(m, next)?;
        let class = u16_at(m, next + 2)?;
        let ttl = u32_at(m, next + 4)?;
        let rdlen = usize::from(u16_at(m, next + 8)?);
        let rd_at = next + 10;
        let rdata = m
            .get(rd_at..rd_at + rdlen)
            .ok_or_else(|| bad("DNS record cut short"))?;
        at = rd_at + rdlen;
        if class != CLASS_IN || name != owner {
            continue;
        }
        min_ttl = min_ttl.min(ttl);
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
            TYPE_TXT if qtype == TYPE_TXT => ans.txt.push(parse_txt(rdata)?),
            _ => {}
        }
    }
    ans.ttl = if !ans.nxdomain && !ans.is_empty() {
        Some(min_ttl)
    } else if an <= MAX_RECORDS {
        // A negative answer: cached for the SOA's time, if one was sent.
        soa_ttl(m, at, usize::from(u16_at(m, 8)?)).map(|t| t.min(min_ttl))
    } else {
        None
    };
    Ok(ans)
}

/// Negative-caching time from the authority section starting at `at`
/// (`ns` records): the smaller of the SOA record's TTL and its MINIMUM
/// field (RFC 2308 §5). `None` when there is no well-formed SOA.
fn soa_ttl(m: &[u8], mut at: usize, ns: usize) -> Option<u32> {
    for _ in 0..ns.min(MAX_RECORDS) {
        let (_, next) = read_name(m, at).ok()?;
        let rtype = u16_at(m, next).ok()?;
        let ttl = u32_at(m, next + 4).ok()?;
        let rdlen = usize::from(u16_at(m, next + 8).ok()?);
        let rd_at = next + 10;
        if rtype == TYPE_SOA && u16_at(m, next + 2).ok()? == CLASS_IN {
            let (_, a) = read_name(m, rd_at).ok()?;
            let (_, b) = read_name(m, a).ok()?;
            // serial, refresh, retry, expire, then minimum.
            let minimum = u32_at(m, b + 16).ok()?;
            if b + 20 > rd_at + rdlen {
                return None;
            }
            return Some(ttl.min(minimum));
        }
        at = rd_at + rdlen;
    }
    None
}

/// Check TXT rdata (length-prefixed character-strings) and keep it.
fn parse_txt(rdata: &[u8]) -> io::Result<Txt> {
    let mut rest = rdata;
    while let Some((&len, tail)) = rest.split_first() {
        rest = tail
            .get(usize::from(len)..)
            .ok_or_else(|| bad("TXT string runs past its record"))?;
    }
    Ok(Txt {
        raw: rdata.to_vec(),
    })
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
    fn parses_txt() {
        // One record of two strings (a split DKIM key), one empty record,
        // and one record holding an empty string.
        let split: &[u8] = &[3, b'v', b'=', b'D', 4, b'K', b'I', b'M', b'1'];
        let m = answer(
            4,
            "sel._domainkey.example.com",
            TYPE_TXT,
            &[
                (PTR_Q, TYPE_TXT, split),
                (PTR_Q, TYPE_TXT, &[]),
                (PTR_Q, TYPE_TXT, &[0]),
            ],
            0,
            false,
        );
        let a = parse_answer(&m, 4, "sel._domainkey.example.com", TYPE_TXT).unwrap();
        assert_eq!(a.txt.len(), 3);
        let s: Vec<&[u8]> = a.txt[0].strings().collect();
        assert_eq!(s, [&b"v=D"[..], &b"KIM1"[..]]);
        assert_eq!(&*a.txt[0].data(), b"v=DKIM1");
        assert_eq!(a.txt[0].to_string_lossy(), "v=DKIM1");
        assert_eq!(a.txt[1].strings().count(), 0);
        assert_eq!(&*a.txt[1].data(), b"");
        assert_eq!(a.txt[2].strings().collect::<Vec<_>>(), [&b""[..]]);
        assert_eq!(a.txt[0], Txt::from_strings(&["v=D", "KIM1"]).unwrap());
        assert!(Txt::from_strings(&[[0u8; 256]]).is_none());
        // One string: borrowed, no copy.
        let one = Txt::from_strings(&["v=spf1 -all"]).unwrap();
        assert!(matches!(one.data(), Cow::Borrowed(_)));
        assert!(matches!(
            one.to_string_lossy(),
            Cow::Borrowed("v=spf1 -all")
        ));

        // Non-UTF-8 bytes are kept as sent.
        let t = parse_txt(&[2, 0xff, b'a']).unwrap();
        assert_eq!(&*t.data(), &[0xff, b'a']);
        assert_eq!(t.to_string_lossy(), "\u{fffd}a");

        // A string longer than what is left of the record is an error.
        assert!(parse_txt(&[5, b'a', b'b']).is_err());
        let bad_rd: &[u8] = &[9, b'v'];
        let m = answer(
            5,
            "example.com",
            TYPE_TXT,
            &[(PTR_Q, TYPE_TXT, bad_rd)],
            0,
            false,
        );
        assert!(parse_answer(&m, 5, "example.com", TYPE_TXT).is_err());

        // TXT records do not leak into other lookups.
        let m = answer(
            6,
            "example.com",
            TYPE_MX,
            &[(PTR_Q, TYPE_TXT, split)],
            0,
            false,
        );
        let a = parse_answer(&m, 6, "example.com", TYPE_MX).unwrap();
        assert!(a.txt.is_empty() && a.mx.is_empty());
    }

    #[test]
    fn ttls_and_negative_caching() {
        // Two A records with TTL 300 (from the helper); the smallest wins.
        let m = answer(
            3,
            "example.com",
            TYPE_A,
            &[(PTR_Q, TYPE_A, &[1, 2, 3, 4])],
            0,
            false,
        );
        assert_eq!(
            parse_answer(&m, 3, "example.com", TYPE_A).unwrap().ttl,
            Some(300)
        );

        // NXDOMAIN with an SOA in the authority section: cached for
        // min(SOA TTL 300, MINIMUM 60).
        let mut nx = answer(4, "example.com", TYPE_TXT, &[], 3, false);
        nx[9] = 1; // NSCOUNT
        let mut soa = vec![0xc0, 12];
        soa.extend_from_slice(&TYPE_SOA.to_be_bytes());
        soa.extend_from_slice(&CLASS_IN.to_be_bytes());
        soa.extend_from_slice(&300u32.to_be_bytes());
        let rd: Vec<u8> = [
            &[2, b'n', b's', 0xc0, 12][..],
            &[0xc0, 12],
            &[0; 16],
            &60u32.to_be_bytes(),
        ]
        .concat();
        soa.extend_from_slice(&(rd.len() as u16).to_be_bytes());
        soa.extend_from_slice(&rd);
        nx.extend_from_slice(&soa);
        let a = parse_answer(&nx, 4, "example.com", TYPE_TXT).unwrap();
        assert!(a.nxdomain);
        assert_eq!(a.ttl, Some(60));

        // The same SOA with its MINIMUM cut off is not trusted.
        let short = &nx[..nx.len() - 2];
        let mut short = short.to_vec();
        let rdlen_at = short.len() - (rd.len() - 2) - 2;
        short[rdlen_at + 1] -= 2;
        let a = parse_answer(&short, 4, "example.com", TYPE_TXT).unwrap();
        assert_eq!(a.ttl, None);

        // NODATA (name exists, no TXT) with the SOA: cached too.
        let mut nodata = nx.clone();
        nodata[3] &= 0xf0;
        let a = parse_answer(&nodata, 4, "example.com", TYPE_TXT).unwrap();
        assert!(!a.nxdomain && a.txt.is_empty());
        assert_eq!(a.ttl, Some(60));
    }

    #[cfg_attr(miri, ignore = "slow, and nothing in it is unsafe")]
    #[test]
    fn cache_hits_expiry_and_bound() {
        let ans = Answer {
            txt: vec![Txt::from_strings(&["v=spf1 -all"]).unwrap()],
            ..Answer::default()
        };
        cache_put(
            u64::MAX,
            TYPE_TXT,
            "Example.COM",
            Duration::from_secs(60),
            &ans,
        );
        let hit = cache_get(u64::MAX, TYPE_TXT, "example.com").unwrap();
        assert_eq!(hit.txt, ans.txt);
        assert!(cache_get(u64::MAX, TYPE_MX, "example.com").is_none());
        assert!(cache_get(u64::MAX - 1, TYPE_TXT, "example.com").is_none());

        cache_put(
            u64::MAX,
            TYPE_TXT,
            "gone.example",
            Duration::from_nanos(1),
            &ans,
        );
        std::thread::sleep(Duration::from_millis(2));
        assert!(cache_get(u64::MAX, TYPE_TXT, "gone.example").is_none());

        for i in 0..CACHE_MAX * 2 {
            cache_put(
                7,
                TYPE_A,
                &format!("h{i}.example"),
                Duration::from_secs(60),
                &ans,
            );
        }
        assert!(CACHE.with(|c| c.borrow().len()) <= CACHE_MAX);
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
        let a = parse_answer(&nx, 1, "example.com", TYPE_A).unwrap();
        assert!(a.nxdomain);
        assert_eq!(a.ttl, None, "no SOA, not cached");
        let tc = answer(1, "example.com", TYPE_A, &[], 0, true);
        assert!(
            parse_answer(&tc, 1, "example.com", TYPE_A)
                .unwrap()
                .truncated
        );
    }

    #[cfg_attr(miri, ignore = "slow, and nothing in it is unsafe")]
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
                let _ = parse_answer(&g, u16_at(&g, 0).unwrap_or(0), "example.com", TYPE_TXT);
                let _ = parse_txt(&g);
                let _ = soa_ttl(&g, 12, 3);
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
        assert_eq!(*r.search, ["corp.example", "lab.example"]);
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
