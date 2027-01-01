//! `turns`: compare servers that run at the same time, on the same cores, and
//! get load in turn, in slices of a few milliseconds.
//!
//! On a shared machine the speed changes by more than what most changes to a
//! runtime gain, and for longer than one run takes. Here such a phase hits all
//! servers alike. Each round gives every server one slice, and only the ratios
//! within a round count. The same build given twice comes out within 2%, which
//! is how much two of its processes differ.
//!
//! `kinetio-bench turns kinetio tokio,SOME_VAR=1 kinetio@/path/to/other/build`
//!
//! The first server is what the others are compared with. Environment:
//! `WORKERS` (server cores, 1), `CONNS` (100), `SLICE` (ms, 50), `SECS` (60, for
//! all together), `RATE` (requests per second; without it, every connection
//! sends its next request as soon as it has the reply).

use std::collections::VecDeque;
use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::fd::AsRawFd;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

use kinetio::sys::{self, epoll_event};

use super::load::{Proc, Schedule};
use super::MSG;

fn var(key: &str, default: f64) -> f64 {
    std::env::var(key).map_or(default, |v| v.parse().unwrap())
}

/// One client thread's connections to one server.
struct Side {
    epoll: i32,
    conns: Vec<(TcpStream, usize)>,
}

const ECHO: [u8; MSG] = {
    let mut m = [0; MSG];
    let mut i = 0;
    while i < MSG {
        m[i] = i as u8;
        i += 1;
    }
    m
};

impl Side {
    fn connect(addr: SocketAddr, conns: usize, by_fd: &mut Vec<usize>) -> Side {
        let epoll = sys::epoll_create().unwrap();
        let conns = (0..conns)
            .map(|i| {
                let s = TcpStream::connect(addr).unwrap();
                s.set_nodelay(true).unwrap();
                s.set_nonblocking(true).unwrap();
                let fd = s.as_raw_fd();
                sys::epoll_ctl(epoll, sys::EPOLL_CTL_ADD, fd, sys::EPOLLIN).unwrap();
                by_fd.resize(by_fd.len().max(fd as usize + 1), 0);
                by_fd[fd as usize] = i;
                (s, 0)
            })
            .collect();
        Side { epoll, conns }
    }

    fn send(&mut self, i: usize) {
        self.conns[i].0.write_all(&ECHO).unwrap();
    }

    /// Whether connection `i` now has its reply.
    fn replied(&mut self, i: usize) -> bool {
        let (s, got) = &mut self.conns[i];
        let mut buf = [0; MSG];
        match s.read(&mut buf) {
            Ok(0) => panic!("the server closed a connection"),
            Ok(n) => {
                assert_eq!(buf[..n], ECHO[*got..*got + n]);
                *got = (*got + n) % MSG;
                *got == 0
            }
            Err(e) if e.kind() == ErrorKind::WouldBlock => false,
            Err(e) => panic!("{e}"),
        }
    }

    /// Requests for `slice`, then wait for what is still open. Returns how many
    /// were answered.
    fn run(&mut self, slice: Duration, gap: Option<f64>, seed: u64, by_fd: &[usize]) -> u64 {
        let from = Instant::now();
        let mut schedule = gap.map(|gap| Schedule::new(gap, seed));
        let mut free: VecDeque<usize> = (0..self.conns.len()).collect();
        let (mut open, mut answered) = (0, 0);
        let mut events = [epoll_event::default(); 512];
        let mut pwait2 = true;
        loop {
            let more = from.elapsed() < slice;
            while more && schedule.as_ref().is_none_or(Schedule::is_due) {
                let Some(i) = free.pop_front() else { break };
                if let Some(s) = &mut schedule {
                    s.next();
                }
                self.send(i);
                open += 1;
            }
            if open == 0 && !more {
                return answered;
            }
            // The clients never sleep, so the server need not wake them.
            let now = Some(Duration::ZERO);
            let n = sys::epoll_wait(self.epoll, &mut events, now, &mut pwait2).unwrap_or(0);
            for ev in &events[..n] {
                let i = by_fd[ev.data as usize];
                if !self.replied(i) {
                    continue;
                }
                answered += 1;
                if more && schedule.is_none() {
                    self.send(i);
                } else {
                    open -= 1;
                    free.push_back(i);
                }
            }
        }
    }
}

/// The median, and the range it is in with a probability of 95%.
fn median(mut v: Vec<f64>) -> (f64, f64, f64) {
    v.sort_by(f64::total_cmp);
    let (half, d) = (v.len() as f64 / 2.0, 0.98 * (v.len() as f64).sqrt());
    let at = |i: f64| v[(i.max(0.0) as usize).min(v.len() - 1)];
    (at(half), at(half - d), at(half + d))
}

pub fn bench_turns(specs: &[String]) {
    let (workers, conns) = (var("WORKERS", 1.0) as usize, var("CONNS", 100.0) as usize);
    let slice = Duration::from_secs_f64(var("SLICE", 50.0) / 1e3);
    let rate = std::env::var("RATE").map(|r| r.parse::<f64>().unwrap());
    let servers: Vec<Proc> = specs.iter().map(|s| Proc::start(s, workers)).collect();
    let clients = sys::allowed_cpus().len() - workers;
    let rounds = (var("SECS", 60.0) / slice.as_secs_f64() / servers.len() as f64) as usize;

    let gate = Arc::new(Barrier::new(clients + 1));
    // Whose turn it is. Past the last one, it is over.
    let turn = Arc::new(AtomicUsize::new(0));
    let answered = Arc::new(AtomicU64::new(0));
    let threads: Vec<_> = (0..clients)
        .map(|t| {
            let (gate, turn, answered) = (gate.clone(), turn.clone(), answered.clone());
            let addrs: Vec<SocketAddr> = servers.iter().map(|s| s.addr).collect();
            let share = conns / clients + usize::from(t < conns % clients);
            let gap = rate.as_ref().ok().map(|r| clients as f64 / r);
            std::thread::spawn(move || {
                sys::pin_to_cpu(workers + t).unwrap();
                let mut by_fd = Vec::new();
                let mut sides: Vec<Side> = addrs
                    .iter()
                    .map(|a| Side::connect(*a, share, &mut by_fd))
                    .collect();
                for seed in 1.. {
                    gate.wait();
                    let Some(side) = sides.get_mut(turn.load(SeqCst)) else {
                        break;
                    };
                    let n = side.run(slice, gap, seed << 8 | t as u64, &by_fd);
                    answered.fetch_add(n, SeqCst);
                    gate.wait();
                }
            })
        })
        .collect();

    let n = servers.len();
    let mut rps = vec![Vec::with_capacity(rounds); n];
    let mut cpu = vec![Vec::with_capacity(rounds); n];
    // The first rounds only warm up.
    for round in 0..rounds + 5 {
        for i in 0..n {
            // Each goes first, last and in between equally often.
            let i = if round % 2 == 0 { i } else { n - 1 - i };
            let i = (i + round / 2) % n;
            turn.store(i, SeqCst);
            answered.store(0, SeqCst);
            let (from, used) = (Instant::now(), servers[i].cpu_time());
            gate.wait();
            gate.wait();
            let (took, used) = (from.elapsed(), servers[i].cpu_time() - used);
            let answered = answered.load(SeqCst).max(1) as f64;
            if round >= 5 {
                rps[i].push(answered / took.as_secs_f64());
                cpu[i].push(used.as_secs_f64() * 1e6 / answered);
            }
        }
    }
    turn.store(usize::MAX, SeqCst);
    gate.wait();
    for t in threads {
        t.join().unwrap();
    }
    for s in servers {
        s.stop();
    }

    let rate = rate.map_or(String::new(), |r| format!(", {r} requests/s"));
    println!("\n## In turn: {conns} connections, {workers} server core(s){rate}, {rounds} rounds of {slice:?} each\n");
    println!(
        "| server | requests/s | against the first | server CPU/request | against the first |"
    );
    println!("|---|---:|---:|---:|---:|");
    for (i, spec) in specs.iter().enumerate() {
        let ratio = |all: &[Vec<f64>]| {
            let (m, low, high) = median(all[i].iter().zip(&all[0]).map(|(a, b)| a / b).collect());
            format!("{m:.3} ({low:.3} to {high:.3})")
        };
        let (r, c) = (median(rps[i].clone()).0, median(cpu[i].clone()).0);
        let (by_rps, by_cpu) = (ratio(&rps), ratio(&cpu));
        let name = match spec.rsplit_once('/') {
            Some((_, build)) => format!("{} ({build})", spec.split('@').next().unwrap()),
            None => spec.clone(),
        };
        println!("| {name} | {r:.0} | {by_rps} | {c:.2} µs | {by_cpu} |");
    }
}
