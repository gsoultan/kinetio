//! UDP echo on one port shared by several cores.
//!
//! Every server core owns a socket on the same port, except "tokio (one
//! shared socket)", the usual Tokio setup, where all worker tasks receive
//! from one socket. Sockets are either plain `SO_REUSEPORT` (the kernel
//! hashes each sender to a socket) or a `kinetio::net::UdpGroup` (each
//! datagram goes to the socket of the CPU that received it). Monoio is run
//! with both kinds, so the steering and the runtime can be told apart.
//!
//! Blocking client threads each own a socket and send a 64-byte datagram,
//! then wait for the echo (a lost one is resent after 50 ms and counted).
//!
//! Two layouts, because on loopback a datagram is received on the CPU that
//! sent it:
//!
//! * `split`: the server on the first half of the CPUs, clients on the
//!   other half. No datagram arrives on a server CPU, so steering falls back
//!   to the hash: this isolates the runtimes.
//! * `shared`: the server on every CPU and the clients spread over the same
//!   CPUs, like a NIC with one receive queue per CPU (RSS). Steering keeps
//!   each datagram on the CPU that received it.
//!
//! `cargo run --release -- udpmulti [--quick]`; `TASKS=n` sets the receive
//! loops per socket (default 1), `CLIENTS=n` the client threads (default 64),
//! `LAYOUT=split` or `shared` picks one layout, and `ONLY=text` the servers
//! with that in their name.

use std::net::{SocketAddr, UdpSocket as StdUdp};
use std::os::fd::{FromRawFd, IntoRawFd};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use kinetio::sys::{cpu_time, pin_to_cpu, RUSAGE_THREAD};

const MSG: usize = 64;

#[derive(Clone, Copy, PartialEq)]
enum Sockets {
    /// One `SO_REUSEPORT` socket per core, picked by hash.
    Hash,
    /// One socket per core in a `UdpGroup`, picked by receiving CPU.
    Steered,
    /// One socket for all cores.
    Shared,
}

#[derive(Clone, Copy)]
enum Server {
    Kinetio(kinetio::DriverKind, Sockets),
    Tokio(Sockets),
    Monoio(Sockets),
}

impl Server {
    fn name(self) -> String {
        let socks = |s| match s {
            Sockets::Hash => "SO_REUSEPORT per core",
            Sockets::Steered => "UdpGroup, steered by CPU",
            Sockets::Shared => "one shared socket",
        };
        match self {
            Server::Kinetio(kinetio::DriverKind::Epoll, s) => {
                format!("kinetio epoll ({})", socks(s))
            }
            Server::Kinetio(_, s) => format!("kinetio io_uring ({})", socks(s)),
            Server::Tokio(s) => format!("tokio multi_thread ({})", socks(s)),
            Server::Monoio(s) => format!("monoio ({})", socks(s)),
        }
    }

    fn sockets(self) -> Sockets {
        match self {
            Server::Kinetio(_, s) | Server::Tokio(s) | Server::Monoio(s) => s,
        }
    }
}

fn to_std(s: kinetio::net::UdpSocket) -> StdUdp {
    // SAFETY: `into_raw_fd` hands over sole ownership of an open UDP socket.
    unsafe { StdUdp::from_raw_fd(s.into_raw_fd()) }
}

/// The server's sockets, all bound before any client sends.
fn make_sockets(kind: Sockets, cpus: &[usize]) -> (SocketAddr, Vec<StdUdp>) {
    let any: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let socks: Vec<StdUdp> = match kind {
        Sockets::Shared => vec![StdUdp::bind(any).unwrap()],
        Sockets::Hash => {
            let first = kinetio::net::UdpSocket::bind_reuseport(any).unwrap();
            let addr = first.local_addr().unwrap();
            let mut v = vec![to_std(first)];
            for _ in 1..cpus.len() {
                v.push(to_std(
                    kinetio::net::UdpSocket::bind_reuseport(addr).unwrap(),
                ));
            }
            v
        }
        Sockets::Steered => {
            let g = kinetio::net::UdpGroup::bind(any, cpus).unwrap();
            (0..g.len()).map(|i| to_std(g.take(i).unwrap())).collect()
        }
    };
    for s in &socks {
        s.set_nonblocking(true).unwrap();
    }
    (socks[0].local_addr().unwrap(), socks)
}

fn tasks_per_socket() -> usize {
    std::env::var("TASKS")
        .ok()
        .and_then(|t| t.parse().ok())
        .unwrap_or(1)
        .max(1)
}

/// Serve on `cpus` until `stop`; returns the server threads' CPU time.
fn serve(rt: Server, cpus: Vec<usize>, socks: Vec<StdUdp>, stop: Arc<AtomicBool>) -> Duration {
    let tasks = tasks_per_socket();
    match rt {
        Server::Kinetio(kind, _) => {
            let socks: Mutex<Vec<Option<StdUdp>>> =
                Mutex::new(socks.into_iter().map(Some).collect());
            let times = kinetio::Builder::new()
                .driver(kind)
                .cpus(cpus)
                .run(|core| {
                    let sock = socks.lock().unwrap()[core].take().unwrap();
                    let stop = stop.clone();
                    async move {
                        let c0 = cpu_time(RUSAGE_THREAD);
                        let sock = std::rc::Rc::new(kinetio::net::UdpSocket::from(sock));
                        for _ in 0..tasks {
                            let sock = sock.clone();
                            kinetio::spawn(async move {
                                let mut buf = Vec::with_capacity(2048);
                                loop {
                                    buf.clear();
                                    let (r, b) = sock.recv_from(buf).await;
                                    let Ok((_, peer)) = r else { break };
                                    let (_, b) = sock.send_to(b, peer).await;
                                    buf = b;
                                }
                            });
                        }
                        while !stop.load(Ordering::Relaxed) {
                            kinetio::time::sleep(Duration::from_millis(20)).await;
                        }
                        cpu_time(RUSAGE_THREAD) - c0
                    }
                })
                .unwrap();
            times.into_iter().sum()
        }
        Server::Tokio(_) => {
            let workers = cpus.len();
            let total = Arc::new(Mutex::new(Duration::ZERO));
            let t2 = total.clone();
            let next = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let pin = cpus.clone();
            let r = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(workers)
                .enable_all()
                .on_thread_start(move || {
                    let i = next.fetch_add(1, Ordering::Relaxed);
                    let _ = pin_to_cpu(pin[i % pin.len()]);
                })
                .on_thread_stop(move || {
                    *t2.lock().unwrap() += cpu_time(RUSAGE_THREAD);
                })
                .build()
                .unwrap();
            r.block_on(async move {
                let socks: Vec<Arc<tokio::net::UdpSocket>> = socks
                    .into_iter()
                    .map(|s| Arc::new(tokio::net::UdpSocket::from_std(s).unwrap()))
                    .collect();
                // As many receive loops as the per-core runtimes have in all.
                let loops = workers * tasks;
                let mut handles = Vec::new();
                for i in 0..loops {
                    let sock = socks[i % socks.len()].clone();
                    handles.push(tokio::spawn(async move {
                        let mut buf = [0u8; 2048];
                        while let Ok((n, peer)) = sock.recv_from(&mut buf).await {
                            let _ = sock.send_to(&buf[..n], peer).await;
                        }
                    }));
                }
                while !stop.load(Ordering::Relaxed) {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                for h in handles {
                    h.abort();
                }
            });
            r.shutdown_timeout(Duration::from_secs(2));
            let t = *total.lock().unwrap();
            t
        }
        Server::Monoio(_) => {
            let threads: Vec<_> = socks
                .into_iter()
                .zip(cpus)
                .map(|(sock, cpu)| {
                    let stop = stop.clone();
                    std::thread::spawn(move || {
                        let _ = pin_to_cpu(cpu);
                        let c0 = cpu_time(RUSAGE_THREAD);
                        let mut r = monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
                            .enable_timer()
                            .build()
                            .unwrap();
                        r.block_on(async move {
                            let sock = std::rc::Rc::new(
                                monoio::net::udp::UdpSocket::from_std(sock).unwrap(),
                            );
                            for _ in 0..tasks {
                                let sock = sock.clone();
                                monoio::spawn(async move {
                                    let mut buf = Vec::with_capacity(2048);
                                    loop {
                                        buf.clear();
                                        let (r, b) = sock.recv_from(buf).await;
                                        let Ok((_, peer)) = r else { break };
                                        let (_, b) = sock.send_to(b, peer).await;
                                        buf = b;
                                    }
                                });
                            }
                            while !stop.load(Ordering::Relaxed) {
                                monoio::time::sleep(Duration::from_millis(20)).await;
                            }
                        });
                        cpu_time(RUSAGE_THREAD) - c0
                    })
                })
                .collect();
            threads.into_iter().map(|t| t.join().unwrap()).sum()
        }
    }
}

struct Result {
    rps: f64,
    p50: Duration,
    p99: Duration,
    cpu_per_req: Duration,
    resent: u64,
}

fn run_one(
    rt: Server,
    server_cpus: &[usize],
    client_cpus: &[usize],
    clients: usize,
    dur: Duration,
) -> Result {
    let sock_cpus: Vec<usize> = if rt.sockets() == Sockets::Shared {
        vec![server_cpus[0]]
    } else {
        server_cpus.to_vec()
    };
    let (addr, socks) = make_sockets(rt.sockets(), &sock_cpus);
    let stop = Arc::new(AtomicBool::new(false));
    let (s2, cpus) = (stop.clone(), server_cpus.to_vec());
    let server = std::thread::spawn(move || serve(rt, cpus, socks, s2));

    let measuring = Arc::new(AtomicBool::new(false));
    let done = Arc::new(AtomicBool::new(false));
    let resent = Arc::new(AtomicU64::new(0));
    let threads: Vec<_> = (0..clients)
        .map(|i| {
            let (measuring, done, resent) = (measuring.clone(), done.clone(), resent.clone());
            let cpu = client_cpus[i % client_cpus.len()];
            std::thread::spawn(move || {
                let _ = pin_to_cpu(cpu);
                let s = StdUdp::bind("127.0.0.1:0").unwrap();
                s.connect(addr).unwrap();
                s.set_read_timeout(Some(Duration::from_millis(50))).unwrap();
                let mut msg = [7u8; MSG];
                let mut back = [0u8; 2048];
                let mut lat = Vec::with_capacity(1 << 20);
                let (mut count, mut total, mut seq) = (0u64, 0u64, 0u32);
                while !done.load(Ordering::Relaxed) {
                    seq = seq.wrapping_add(1);
                    msg[..4].copy_from_slice(&seq.to_le_bytes());
                    let t = Instant::now();
                    s.send(&msg).unwrap();
                    loop {
                        match s.recv(&mut back) {
                            Ok(n) if n == MSG && back[..4] == msg[..4] => break,
                            Ok(_) => {} // a late echo of a resent request
                            Err(_) => {
                                if done.load(Ordering::Relaxed) {
                                    break;
                                }
                                resent.fetch_add(1, Ordering::Relaxed);
                                s.send(&msg).unwrap();
                            }
                        }
                    }
                    total += 1;
                    if measuring.load(Ordering::Relaxed) {
                        lat.push(t.elapsed());
                        count += 1;
                    }
                }
                (count, total, lat)
            })
        })
        .collect();
    std::thread::sleep(Duration::from_millis(300));
    resent.store(0, Ordering::SeqCst);
    measuring.store(true, Ordering::SeqCst);
    let t0 = Instant::now();
    std::thread::sleep(dur);
    measuring.store(false, Ordering::SeqCst);
    let elapsed = t0.elapsed();
    let resent_n = resent.load(Ordering::SeqCst);
    done.store(true, Ordering::SeqCst);
    let (mut requests, mut total, mut lats) = (0u64, 0u64, Vec::new());
    for t in threads {
        let (n, all, l) = t.join().unwrap();
        requests += n;
        total += all;
        lats.extend(l);
    }
    stop.store(true, Ordering::SeqCst);
    let cpu = server.join().unwrap();
    lats.sort_unstable();
    let pct = |p: f64| {
        lats.get(((lats.len() as f64 * p) as usize).min(lats.len().saturating_sub(1)))
            .copied()
            .unwrap_or_default()
    };
    Result {
        rps: requests as f64 / elapsed.as_secs_f64(),
        p50: pct(0.5),
        p99: pct(0.99),
        cpu_per_req: cpu / total.max(1) as u32,
        resent: resent_n,
    }
}

pub(crate) fn bench_udp_multi(quick: bool) {
    let dur = Duration::from_secs(if quick { 2 } else { 5 });
    let cpus = kinetio::sys::allowed_cpus();
    let clients: usize = std::env::var("CLIENTS")
        .ok()
        .and_then(|c| c.parse().ok())
        .unwrap_or(64);
    let only = std::env::var("LAYOUT").ok();
    let wanted = std::env::var("ONLY").unwrap_or_default();
    let half = (cpus.len() / 2).max(1);
    let layouts: Vec<(&str, Vec<usize>, Vec<usize>)> = vec![
        ("split", cpus[..half].to_vec(), cpus[half..].to_vec()),
        ("shared", cpus.clone(), cpus.clone()),
    ];
    let servers = [
        Server::Kinetio(kinetio::DriverKind::IoUring, Sockets::Steered),
        Server::Kinetio(kinetio::DriverKind::IoUring, Sockets::Hash),
        Server::Kinetio(kinetio::DriverKind::Epoll, Sockets::Steered),
        Server::Kinetio(kinetio::DriverKind::Epoll, Sockets::Hash),
        Server::Monoio(Sockets::Steered),
        Server::Monoio(Sockets::Hash),
        Server::Tokio(Sockets::Hash),
        Server::Tokio(Sockets::Shared),
    ];
    for (layout, server_cpus, client_cpus) in layouts {
        if only.as_deref().is_some_and(|o| o != layout) || client_cpus.is_empty() {
            continue;
        }
        println!(
            "\n## UDP echo on one shared port ({layout}): {MSG}-byte datagrams, {clients} clients, server on CPUs {server_cpus:?}, clients on {client_cpus:?}, {} receive loop(s) per socket\n",
            tasks_per_socket()
        );
        println!("| server | requests/s | p50 | p99 | server CPU/request | resent |");
        println!("|---|---:|---:|---:|---:|---:|");
        for rt in servers {
            if !rt.name().contains(&wanted) {
                continue;
            }
            let r = run_one(rt, &server_cpus, &client_cpus, clients, dur);
            println!(
                "| {} | {:.0} | {:.1} µs | {:.1} µs | {:.2} µs | {} |",
                rt.name(),
                r.rps,
                r.p50.as_nanos() as f64 / 1000.0,
                r.p99.as_nanos() as f64 / 1000.0,
                r.cpu_per_req.as_nanos() as f64 / 1000.0,
                r.resent,
            );
        }
    }
}
