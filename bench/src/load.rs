//! `load`: many connections against a server running in its own process.
//!
//! The server is this binary re-run as `serve <runtime> <workers>`, so its
//! CPU time and memory can be read from `/proc/<pid>` without the load
//! generator mixed in. The load generator is runtime-neutral: plain
//! non-blocking sockets on raw epoll, a few threads pinned away from the
//! server's cores, each driving a share of the connections in a closed loop
//! (send 64 bytes, wait for the echo, check it, repeat).
//!
//! With `RATE=<n>` the clients send `n` requests per second in all instead,
//! at random times that do not depend on the replies, each on the connection
//! that has been free the longest. Its latency then counts from the time the
//! request was due, even if no connection was free then.
//!
//! With `AWAKE=1` the client threads never sleep, so the server's `send` does
//! not have to wake them. That is closer to clients on another machine, for
//! which the server's CPU does not pay either.
//!
//! Reported per runtime: requests/s, latency, server CPU per request,
//! server memory (RSS) per connection and peak RSS, how busy the clients'
//! cores were, and every error the clients saw (failed connects, resets, EOFs,
//! corrupted echoes). Where the clients are close to 100% busy, they set the
//! limit and not the server: such a row says how fast the load generator is.
//! With `RATE` or `AWAKE` they never sleep, so there it says nothing.
//!
//! "Slowest tenth" is how many requests the tenth of the connections with the
//! fewest got answered, as a share of what it would be if all got as many. A
//! server that serves some connections over and over and lets others wait finds
//! more in its caches and gets more done; this shows at whose expense.

use std::collections::VecDeque;
use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::fd::AsRawFd;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use kinetio::sys::{self, epoll_event};

use super::{multi_server, others, reuseport_listener, Mrt, MSG};

fn parse_rt(name: &str) -> Mrt {
    match name {
        "kinetio" => Mrt::Kinetio(kinetio::DriverKind::IoUring),
        "kinetio-epoll" => Mrt::Kinetio(kinetio::DriverKind::Epoll),
        "kinetio-ring" => Mrt::KinetioPool(kinetio::DriverKind::IoUring),
        "kinetio-epoll-pool" => Mrt::KinetioPool(kinetio::DriverKind::Epoll),
        "tokio" => Mrt::TokioMt,
        "monoio" => Mrt::MonoioPerCore,
        other => panic!("unknown runtime {other}"),
    }
}

/// Child process: serve until stdin closes. Prints the address once ready.
pub fn serve(rt: &str, workers: usize) {
    if let Some(kind) = rt.strip_prefix("hyper-") {
        return super::http::serve(kind, workers);
    }
    let other = others::name(rt).map(|_| rt.to_string());
    let first = reuseport_listener("127.0.0.1:0".parse().unwrap());
    let addr = first.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let ready = Arc::new(std::sync::Barrier::new(workers + 1));
    let (s2, r2) = (stop.clone(), ready.clone());
    let server = match other {
        Some(rt) => {
            others::serve(&rt, workers, addr, first, r2);
            None
        }
        None => {
            let rt = parse_rt(rt);
            Some(std::thread::spawn(move || {
                multi_server(rt, workers, addr, first, r2, s2)
            }))
        }
    };
    ready.wait();
    println!("{addr}");
    std::io::stdout().flush().unwrap();
    let mut sink = Vec::new();
    let _ = std::io::stdin().read_to_end(&mut sink);
    stop.store(true, Ordering::SeqCst);
    // The others run until the process ends.
    if let Some(server) = server {
        server.join().unwrap();
    }
}

pub(crate) struct Proc {
    child: Child,
    pub(crate) addr: SocketAddr,
}

impl Proc {
    /// Start the server `spec`: the name of a runtime, then any number of
    /// `,VARIABLE=value` for its environment, then `@/path/to/kinetio-bench` if
    /// another build than this one is to serve.
    pub(crate) fn start(spec: &str, workers: usize) -> Proc {
        let (spec, exe) = match spec.split_once('@') {
            Some((spec, exe)) => (spec, exe.into()),
            None => (spec, std::env::current_exe().unwrap()),
        };
        let mut parts = spec.split(',');
        let rt = parts.next().unwrap();
        let mut child = Command::new(exe)
            .envs(parts.filter_map(|p| p.split_once('=')))
            .args(["serve", rt, &workers.to_string()])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut line = String::new();
        BufReader::new(child.stdout.as_mut().unwrap())
            .read_line(&mut line)
            .unwrap();
        Proc {
            addr: line.trim().parse().unwrap(),
            child,
        }
    }

    fn status_kb(&self, key: &str) -> u64 {
        let s = std::fs::read_to_string(format!("/proc/{}/status", self.child.id())).unwrap();
        s.lines()
            .find(|l| l.starts_with(key))
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|v| v.parse().ok())
            .unwrap_or(0)
    }

    /// User and kernel (system) CPU of the whole server process.
    fn cpu_split(&self) -> (Duration, Duration) {
        let s = std::fs::read_to_string(format!("/proc/{}/stat", self.child.id())).unwrap();
        // Fields after the parenthesised command name; utime and stime are
        // fields 14 and 15 overall.
        let rest = &s[s.rfind(')').unwrap() + 2..];
        let f: Vec<&str> = rest.split_whitespace().collect();
        // USER_HZ is 100 on Linux.
        let t = |i: usize| Duration::from_millis(f[i].parse::<u64>().unwrap() * 10);
        (t(11), t(12))
    }

    /// CPU time of the whole server process so far, to the nanosecond.
    pub(crate) fn cpu_time(&self) -> Duration {
        let threads = std::fs::read_dir(format!("/proc/{}/task", self.child.id())).unwrap();
        let used = threads.filter_map(|t| {
            let s = std::fs::read_to_string(t.ok()?.path().join("schedstat")).ok()?;
            s.split_whitespace().next()?.parse::<u64>().ok()
        });
        Duration::from_nanos(used.sum())
    }

    pub(crate) fn stop(mut self) {
        drop(self.child.stdin.take());
        let _ = self.child.wait();
    }
}

/// What the load generator sends and how it knows a reply is complete.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Proto {
    /// `MSG` bytes, echoed back.
    Echo,
    /// A keep-alive `GET /`; the reply ends with the body `Hello, World!`.
    Http,
}

pub(crate) const HTTP_REQ: &[u8] = b"GET / HTTP/1.1\r\nHost: bench\r\n\r\n";
pub(crate) const HTTP_BODY: &[u8] = b"Hello, World!";
const REPLY_MAX: usize = 512;

#[derive(Default)]
struct ClientStats {
    requests: u64,
    pub(crate) errors: u64,
    lat: Vec<Duration>,
    /// CPU time used while measuring.
    cpu: Duration,
    /// Requests by connection.
    by_conn: Vec<u64>,
}

struct Conn {
    s: TcpStream,
    got: usize,
    requests: u64,
    sent_at: Instant,
    buf: [u8; REPLY_MAX],
    dead: bool,
}

/// When a client thread's next request is due: at random, `gap` apart on
/// average.
pub(crate) struct Schedule {
    due: Instant,
    gap: f64,
    seed: u64,
}

impl Schedule {
    pub(crate) fn new(gap: f64, seed: u64) -> Schedule {
        Schedule {
            due: Instant::now(),
            gap,
            // Seeds that differ little must not start alike.
            seed: (seed | 1 << 63).wrapping_mul(0x9e37_79b9_7f4a_7c15),
        }
    }

    pub(crate) fn is_due(&self) -> bool {
        self.due <= Instant::now()
    }

    pub(crate) fn next(&mut self) -> Instant {
        let due = self.due;
        self.seed ^= self.seed << 13;
        self.seed ^= self.seed >> 7;
        self.seed ^= self.seed << 17;
        // Between 0 (left out) and 1.
        let x = ((self.seed >> 12) + 1) as f64 / (1u64 << 52) as f64;
        self.due += Duration::from_secs_f64(-x.ln() * self.gap);
        due
    }
}

/// One load-generator thread: drives `conns` until `done`, in a closed loop
/// or at `rate` requests per second.
#[allow(clippy::too_many_arguments)]
fn client(
    addr: SocketAddr,
    conns: usize,
    cpu: Option<usize>,
    connected: Arc<std::sync::Barrier>,
    measuring: Arc<AtomicBool>,
    done: Arc<AtomicBool>,
    proto: Proto,
    rate: Option<f64>,
) -> ClientStats {
    if let Some(c) = cpu {
        let _ = sys::pin_to_cpu(c);
    }
    let mut st = ClientStats {
        lat: Vec::with_capacity(1 << 20),
        ..Default::default()
    };
    let ep = sys::epoll_create().unwrap();
    let mut by_fd: Vec<u32> = Vec::new();
    let mut cs: Vec<Conn> = Vec::with_capacity(conns);
    for _ in 0..conns {
        match TcpStream::connect(addr) {
            Ok(s) => {
                s.set_nodelay(true).unwrap();
                s.set_nonblocking(true).unwrap();
                let fd = s.as_raw_fd();
                if by_fd.len() <= fd as usize {
                    by_fd.resize(fd as usize + 1, u32::MAX);
                }
                by_fd[fd as usize] = cs.len() as u32;
                sys::epoll_ctl(ep, sys::EPOLL_CTL_ADD, fd, sys::EPOLLIN).unwrap();
                cs.push(Conn {
                    s,
                    got: 0,
                    requests: 0,
                    sent_at: Instant::now(),
                    buf: [0; REPLY_MAX],
                    dead: false,
                });
            }
            Err(_) => st.errors += 1,
        }
    }
    connected.wait();
    let echo: [u8; MSG] = std::array::from_fn(|i| i as u8);
    let msg: &[u8] = match proto {
        Proto::Echo => &echo,
        Proto::Http => HTTP_REQ,
    };
    // Whether the reply in `buf` is complete, and whether it is correct.
    let complete = |buf: &[u8]| -> Option<bool> {
        match proto {
            Proto::Echo => (buf.len() == MSG).then(|| buf == echo),
            Proto::Http => buf
                .ends_with(HTTP_BODY)
                .then(|| buf.starts_with(b"HTTP/1.1 200 OK")),
        }
    };
    let send = |c: &mut Conn, st: &mut ClientStats| {
        c.got = 0;
        c.sent_at = Instant::now();
        let mut off = 0;
        while off < msg.len() {
            match c.s.write(&msg[off..]) {
                Ok(n) => off += n,
                Err(e) if e.kind() == ErrorKind::WouldBlock => std::hint::spin_loop(),
                Err(_) => {
                    st.errors += 1;
                    c.dead = true;
                    return;
                }
            }
        }
    };
    let mut free = VecDeque::new();
    let mut schedule = rate.map(|r| Schedule::new(1.0 / r, (ep as u64) << 32 ^ conns as u64));
    for (i, c) in cs.iter_mut().enumerate() {
        match schedule {
            Some(_) => free.push_back(i),
            None => send(c, &mut st),
        }
    }
    let mut events = vec![epoll_event::default(); 512];
    let mut pwait2 = true;
    // At a fixed rate the thread never sleeps either, to be on time.
    let awake = rate.is_some() || std::env::var_os("AWAKE").is_some();
    let nap = Duration::from_millis(if awake { 0 } else { 10 });
    let cpu_time = || sys::cpu_time(sys::RUSAGE_THREAD);
    let mut measured_from = None;
    while !done.load(Ordering::Relaxed) {
        if measuring.load(Ordering::Relaxed) != measured_from.is_some() {
            match measured_from.take() {
                Some(from) => st.cpu = cpu_time() - from,
                None => measured_from = Some(cpu_time()),
            }
        }
        if let Some(schedule) = &mut schedule {
            while schedule.is_due() {
                let Some(i) = free.pop_front() else {
                    break;
                };
                if !cs[i].dead {
                    send(&mut cs[i], &mut st);
                    cs[i].sent_at = schedule.next();
                }
            }
        }
        let n = sys::epoll_wait(ep, &mut events, Some(nap), &mut pwait2).unwrap_or(0);
        for ev in &events[..n] {
            let fd = ev.data as usize;
            let c = &mut cs[by_fd[fd] as usize];
            if c.dead {
                continue;
            }
            loop {
                match c.s.read(&mut c.buf[c.got..]) {
                    Ok(0) => {
                        st.errors += 1;
                        c.dead = true;
                        let _ = sys::epoll_ctl(ep, sys::EPOLL_CTL_DEL, fd as i32, 0);
                        break;
                    }
                    Ok(k) => {
                        c.got += k;
                        if let Some(ok) = complete(&c.buf[..c.got]) {
                            if !ok {
                                st.errors += 1;
                            }
                            if measuring.load(Ordering::Relaxed) {
                                st.requests += 1;
                                c.requests += 1;
                                st.lat.push(c.sent_at.elapsed());
                            }
                            if rate.is_some() {
                                free.push_back(by_fd[fd] as usize);
                                break;
                            }
                            send(c, &mut st);
                            if c.dead {
                                break;
                            }
                        } else if c.got == REPLY_MAX {
                            st.errors += 1;
                            c.dead = true;
                            break;
                        }
                    }
                    Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                    Err(_) => {
                        st.errors += 1;
                        c.dead = true;
                        let _ = sys::epoll_ctl(ep, sys::EPOLL_CTL_DEL, fd as i32, 0);
                        break;
                    }
                }
            }
        }
    }
    if let Some(from) = measured_from {
        st.cpu = cpu_time() - from;
    }
    sys::close(ep);
    st.by_conn = cs.iter().map(|c| c.requests).collect();
    st
}

/// What the tenth of the connections with the fewest requests got, as a share
/// of an equal part.
fn slowest_tenth(mut by_conn: Vec<u64>) -> f64 {
    by_conn.sort_unstable();
    let n = by_conn.len().div_ceil(10);
    let mean = |c: &[u64]| c.iter().sum::<u64>() as f64 / c.len().max(1) as f64;
    mean(&by_conn[..n]) / mean(&by_conn).max(1e-9)
}

pub(crate) struct LoadResult {
    pub(crate) rps: f64,
    pub(crate) p50: Duration,
    pub(crate) p99: Duration,
    pub(crate) cpu_per_req: Duration,
    /// Share of the server's CPU spent in the kernel, 0..1.
    pub(crate) kernel_share: f64,
    pub(crate) rss_per_conn_kb: f64,
    pub(crate) peak_rss_mb: f64,
    /// Share of their cores' time that the clients used, 0..1.
    pub(crate) clients_busy: f64,
    /// See [`slowest_tenth`].
    pub(crate) slowest_tenth: f64,
    pub(crate) errors: u64,
}

pub(crate) fn run_one(
    rt: &str,
    workers: usize,
    conns: usize,
    dur: Duration,
    proto: Proto,
) -> LoadResult {
    let server = Proc::start(rt, workers);
    std::thread::sleep(Duration::from_millis(100));
    let rss_idle = server.status_kb("VmRSS:");

    let ncpu = sys::allowed_cpus();
    let client_cpus: Vec<usize> = ncpu.iter().copied().skip(workers).collect();
    let threads = client_cpus.len().clamp(1, conns.max(1));
    let rate: Option<f64> = std::env::var("RATE").ok().map(|r| r.parse().unwrap());
    let rate = rate.map(|r| r / threads as f64);
    let connected = Arc::new(std::sync::Barrier::new(threads + 1));
    let measuring = Arc::new(AtomicBool::new(false));
    let done = Arc::new(AtomicBool::new(false));
    let handles: Vec<_> = (0..threads)
        .map(|t| {
            let share = conns / threads + usize::from(t < conns % threads);
            let cpu = client_cpus.get(t).copied();
            let (c, m, d) = (connected.clone(), measuring.clone(), done.clone());
            let addr = server.addr;
            std::thread::spawn(move || client(addr, share, cpu, c, m, d, proto, rate))
        })
        .collect();
    connected.wait();
    // Let every connection exchange a few messages before measuring.
    std::thread::sleep(Duration::from_millis(500));
    let rss_loaded = server.status_kb("VmRSS:");
    let (u0, k0) = server.cpu_split();
    measuring.store(true, Ordering::SeqCst);
    let t0 = Instant::now();
    std::thread::sleep(dur);
    measuring.store(false, Ordering::SeqCst);
    let elapsed = t0.elapsed();
    let (u1, k1) = server.cpu_split();
    let (user, kern) = (u1 - u0, k1 - k0);
    let cpu = user + kern;
    let peak = server.status_kb("VmHWM:");
    done.store(true, Ordering::SeqCst);
    let (mut requests, mut errors, mut lat) = (0u64, 0u64, Vec::new());
    let mut clients_cpu = Duration::ZERO;
    let mut by_conn = Vec::new();
    for h in handles {
        let st = h.join().unwrap();
        requests += st.requests;
        errors += st.errors;
        clients_cpu += st.cpu;
        lat.extend(st.lat);
        by_conn.extend(st.by_conn);
    }
    server.stop();
    lat.sort_unstable();
    let pct = |p: f64| {
        lat.get(((lat.len() as f64 * p) as usize).min(lat.len().saturating_sub(1)))
            .copied()
            .unwrap_or_default()
    };
    LoadResult {
        rps: requests as f64 / elapsed.as_secs_f64(),
        p50: pct(0.5),
        p99: pct(0.99),
        cpu_per_req: cpu / requests.max(1) as u32,
        kernel_share: kern.as_secs_f64() / cpu.as_secs_f64().max(1e-9),
        rss_per_conn_kb: rss_loaded.saturating_sub(rss_idle) as f64 / conns as f64,
        peak_rss_mb: peak as f64 / 1024.0,
        clients_busy: clients_cpu.as_secs_f64() / elapsed.as_secs_f64() / threads as f64,
        slowest_tenth: slowest_tenth(by_conn),
        errors,
    }
}

pub fn bench_load(quick: bool) {
    let dur = Duration::from_secs(if quick { 3 } else { 10 });
    let ncpu = sys::allowed_cpus().len();
    let workers: usize = std::env::var("WORKERS")
        .ok()
        .and_then(|w| w.parse().ok())
        .unwrap_or((ncpu / 2).max(1));
    let conns_list: Vec<usize> = match std::env::var("CONNS") {
        Ok(c) => c.split(',').map(|c| c.parse().unwrap()).collect(),
        Err(_) => vec![100, 1000, 5000],
    };
    let only = std::env::var("ONLY").ok();
    for conns in conns_list {
        println!(
            "\n## Load: {conns} connections, {MSG}-byte echo, server process on {workers} core(s), load generator on {}\n",
            ncpu.saturating_sub(workers).max(1)
        );
        println!("| runtime | requests/s | p50 | p99 | server CPU/request | server RSS/connection | server peak RSS | clients busy | slowest tenth | errors |");
        println!("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|");
        for rt in [
            "kinetio",
            "kinetio-ring",
            "kinetio-epoll",
            "kinetio-epoll-pool",
            "tokio",
            "monoio",
        ]
        .into_iter()
        .chain(others::ALL)
        {
            if only.as_deref().is_some_and(|o| o != rt) {
                continue;
            }
            let r = run_one(rt, workers, conns, dur, Proto::Echo);
            println!(
                "| {} | {:.0} | {:.0} µs | {:.0} µs | {:.2} µs | {:.1} KiB | {:.1} MiB | {:.0}% | {:.0}% | {} |",
                others::name(rt).unwrap_or_else(|| parse_rt(rt).name()),
                r.rps,
                r.p50.as_secs_f64() * 1e6,
                r.p99.as_secs_f64() * 1e6,
                r.cpu_per_req.as_secs_f64() * 1e6,
                r.rss_per_conn_kb,
                r.peak_rss_mb,
                r.clients_busy * 100.0,
                r.slowest_tenth * 100.0,
                r.errors,
            );
        }
    }
}

/// `idle`: open `conns` connections, make one echo round trip on each, then
/// leave them idle and report the server's memory per connection.
pub fn bench_idle() {
    let conns_list: Vec<usize> = match std::env::var("CONNS") {
        Ok(c) => c.split(',').map(|c| c.parse().unwrap()).collect(),
        Err(_) => vec![10000],
    };
    let only = std::env::var("ONLY").ok();
    for conns in conns_list {
        println!("\n## Idle connections: {conns}, after one 64-byte echo each, server on 1 core\n");
        println!("| runtime | server RSS/connection | server RSS total | errors |");
        println!("|---|---:|---:|---:|");
        for rt in [
            "kinetio",
            "kinetio-ring",
            "kinetio-epoll-pool",
            "tokio",
            "monoio",
        ] {
            if only.as_deref().is_some_and(|o| o != rt) {
                continue;
            }
            let server = Proc::start(rt, 1);
            std::thread::sleep(Duration::from_millis(200));
            let rss0 = server.status_kb("VmRSS:");
            let mut errors = 0u64;
            let mut streams = Vec::with_capacity(conns);
            let msg = [5u8; MSG];
            for _ in 0..conns {
                let ok = (|| -> std::io::Result<TcpStream> {
                    let mut s = TcpStream::connect(server.addr)?;
                    s.write_all(&msg)?;
                    let mut back = [0u8; MSG];
                    s.read_exact(&mut back)?;
                    if back != msg {
                        return Err(ErrorKind::InvalidData.into());
                    }
                    Ok(s)
                })();
                match ok {
                    Ok(s) => streams.push(s),
                    Err(_) => errors += 1,
                }
            }
            std::thread::sleep(Duration::from_millis(500));
            let rss = server.status_kb("VmRSS:");
            println!(
                "| {} | {:.2} KiB | {:.1} MiB | {} |",
                parse_rt(rt).name(),
                rss.saturating_sub(rss0) as f64 / conns as f64,
                rss as f64 / 1024.0,
                errors
            );
            drop(streams);
            server.stop();
        }
    }
}
