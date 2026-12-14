//! `load`: many connections against a server running in its own process.
//!
//! The server is this binary re-run as `serve <runtime> <workers>`, so its
//! CPU time and memory can be read from `/proc/<pid>` without the load
//! generator mixed in. The load generator is runtime-neutral: plain
//! non-blocking sockets on raw epoll, a few threads pinned away from the
//! server's cores, each driving a share of the connections in a closed loop
//! (send 64 bytes, wait for the echo, check it, repeat).
//!
//! Reported per runtime: requests/s, latency, server CPU per request,
//! server memory (RSS) per connection and peak RSS, and every error the
//! clients saw (failed connects, resets, EOFs, corrupted echoes).

use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::fd::AsRawFd;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use kinetio::sys::{self, epoll_event};

use super::{multi_server, reuseport_listener, Mrt, MSG};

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
    let rt = parse_rt(rt);
    let first = reuseport_listener("127.0.0.1:0".parse().unwrap());
    let addr = first.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let ready = Arc::new(std::sync::Barrier::new(workers + 1));
    let (s2, r2) = (stop.clone(), ready.clone());
    let server = std::thread::spawn(move || multi_server(rt, workers, addr, first, r2, s2));
    ready.wait();
    println!("{addr}");
    std::io::stdout().flush().unwrap();
    let mut sink = Vec::new();
    let _ = std::io::stdin().read_to_end(&mut sink);
    stop.store(true, Ordering::SeqCst);
    server.join().unwrap();
}

struct Proc {
    child: Child,
    addr: SocketAddr,
}

impl Proc {
    fn start(rt: &str, workers: usize) -> Proc {
        let mut child = Command::new(std::env::current_exe().unwrap())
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

    /// User + system CPU of the whole server process.
    fn cpu(&self) -> Duration {
        let s = std::fs::read_to_string(format!("/proc/{}/stat", self.child.id())).unwrap();
        // Fields after the parenthesised command name; utime and stime are
        // fields 14 and 15 overall.
        let rest = &s[s.rfind(')').unwrap() + 2..];
        let f: Vec<&str> = rest.split_whitespace().collect();
        let ticks: u64 = f[11].parse::<u64>().unwrap() + f[12].parse::<u64>().unwrap();
        Duration::from_millis(ticks * 10) // USER_HZ is 100 on Linux.
    }

    fn stop(mut self) {
        drop(self.child.stdin.take());
        let _ = self.child.wait();
    }
}

#[derive(Default)]
struct ClientStats {
    requests: u64,
    errors: u64,
    lat: Vec<Duration>,
}

struct Conn {
    s: TcpStream,
    got: usize,
    sent_at: Instant,
    buf: [u8; MSG],
    dead: bool,
}

/// One load-generator thread: drives `conns` in a closed loop until `done`.
fn client(
    addr: SocketAddr,
    conns: usize,
    cpu: Option<usize>,
    connected: Arc<std::sync::Barrier>,
    measuring: Arc<AtomicBool>,
    done: Arc<AtomicBool>,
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
                    sent_at: Instant::now(),
                    buf: [0; MSG],
                    dead: false,
                });
            }
            Err(_) => st.errors += 1,
        }
    }
    connected.wait();
    let msg: [u8; MSG] = std::array::from_fn(|i| i as u8);
    let send = |c: &mut Conn, st: &mut ClientStats| {
        c.got = 0;
        c.sent_at = Instant::now();
        let mut off = 0;
        while off < MSG {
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
    for c in cs.iter_mut() {
        send(c, &mut st);
    }
    let mut events = vec![epoll_event::default(); 512];
    let mut pwait2 = true;
    while !done.load(Ordering::Relaxed) {
        let n = sys::epoll_wait(
            ep,
            &mut events,
            Some(Duration::from_millis(10)),
            &mut pwait2,
        )
        .unwrap_or(0);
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
                        if c.got == MSG {
                            if c.buf != msg {
                                st.errors += 1;
                            }
                            if measuring.load(Ordering::Relaxed) {
                                st.requests += 1;
                                st.lat.push(c.sent_at.elapsed());
                            }
                            send(c, &mut st);
                            if c.dead {
                                break;
                            }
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
    sys::close(ep);
    st
}

struct LoadResult {
    rps: f64,
    p50: Duration,
    p99: Duration,
    cpu_per_req: Duration,
    rss_per_conn_kb: f64,
    peak_rss_mb: f64,
    errors: u64,
}

fn run_one(rt: &str, workers: usize, conns: usize, dur: Duration) -> LoadResult {
    let server = Proc::start(rt, workers);
    std::thread::sleep(Duration::from_millis(100));
    let rss_idle = server.status_kb("VmRSS:");

    let ncpu = sys::allowed_cpus();
    let client_cpus: Vec<usize> = ncpu.iter().copied().skip(workers).collect();
    let threads = client_cpus.len().max(1);
    let connected = Arc::new(std::sync::Barrier::new(threads + 1));
    let measuring = Arc::new(AtomicBool::new(false));
    let done = Arc::new(AtomicBool::new(false));
    let handles: Vec<_> = (0..threads)
        .map(|t| {
            let share = conns / threads + usize::from(t < conns % threads);
            let cpu = client_cpus.get(t).copied();
            let (c, m, d) = (connected.clone(), measuring.clone(), done.clone());
            let addr = server.addr;
            std::thread::spawn(move || client(addr, share, cpu, c, m, d))
        })
        .collect();
    connected.wait();
    // Let every connection exchange a few messages before measuring.
    std::thread::sleep(Duration::from_millis(500));
    let rss_loaded = server.status_kb("VmRSS:");
    let cpu0 = server.cpu();
    measuring.store(true, Ordering::SeqCst);
    let t0 = Instant::now();
    std::thread::sleep(dur);
    measuring.store(false, Ordering::SeqCst);
    let elapsed = t0.elapsed();
    let cpu = server.cpu() - cpu0;
    let peak = server.status_kb("VmHWM:");
    done.store(true, Ordering::SeqCst);
    let (mut requests, mut errors, mut lat) = (0u64, 0u64, Vec::new());
    for h in handles {
        let st = h.join().unwrap();
        requests += st.requests;
        errors += st.errors;
        lat.extend(st.lat);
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
        rss_per_conn_kb: rss_loaded.saturating_sub(rss_idle) as f64 / conns as f64,
        peak_rss_mb: peak as f64 / 1024.0,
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
        println!("| runtime | requests/s | p50 | p99 | server CPU/request | server RSS/connection | server peak RSS | errors |");
        println!("|---|---:|---:|---:|---:|---:|---:|---:|");
        for rt in [
            "kinetio",
            "kinetio-ring",
            "kinetio-epoll",
            "kinetio-epoll-pool",
            "tokio",
            "monoio",
        ] {
            if only.as_deref().is_some_and(|o| o != rt) {
                continue;
            }
            let r = run_one(rt, workers, conns, dur);
            println!(
                "| {} | {:.0} | {:.0} µs | {:.0} µs | {:.2} µs | {:.1} KiB | {:.1} MiB | {} |",
                parse_rt(rt).name(),
                r.rps,
                r.p50.as_secs_f64() * 1e6,
                r.p99.as_secs_f64() * 1e6,
                r.cpu_per_req.as_secs_f64() * 1e6,
                r.rss_per_conn_kb,
                r.peak_rss_mb,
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
