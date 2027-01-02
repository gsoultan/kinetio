//! kinetio vs Tokio vs Monoio.
//!
//! The single-core benchmarks run every runtime on one pinned CPU, so the
//! numbers compare the cost of the runtime itself; `multi` then compares
//! them spread over several cores.
//!
//! * `spawn`: spawn a batch of tiny tasks and await them all.
//! * `yield`: one task yields to the scheduler over and over.
//! * `timer`: many short sleeps in flight at once.
//! * `echo`: TCP echo server; a fixed pool of blocking client threads (the
//!   same for every runtime) sends 64-byte requests and waits for the reply.
//!   Reports requests/second, latency, and the server thread's CPU time and
//!   heap allocations per request.
//!
//! * `multi`: the echo server on several cores at once: kinetio with one
//!   pinned core per worker (`Builder::run`), Tokio's multi-thread runtime,
//!   and one Monoio runtime per pinned thread. Half the CPUs serve, the
//!   other half run the clients (`WORKERS=n` overrides).
//!
//! * `load`: many connections (100, 1000, 5000) against the server in its
//!   own process, with a runtime-neutral epoll load generator. Adds server
//!   memory per connection and an error count (see `load.rs`).
//!
//! * `turns RUNTIME..`: servers that get load in turn, in slices of a few
//!   milliseconds, to tell apart what differs by a few percent (see `turns.rs`).
//!
//! * `tcpmulti`: one TCP port on several cores, connections spread by hash
//!   or steered by CPU with `TcpGroup` (see `tcpmulti.rs`).
//!
//! * `udpseg`: UDP datagrams one per call against many per call
//!   (see `udpseg.rs`).
//!
//! Usage: `cargo run --release -- [spawn|yield|timer|echo|multi|load|tcpmulti|udpseg|all] [--quick]`

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::io::{Read, Write};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use kinetio::sys::{cpu_time, pin_to_cpu, RUSAGE_THREAD};

mod bulk;
mod chan;
mod grpc;
mod http;
mod iofeat;
mod load;
mod others;
mod tcpmulti;
mod turns;
mod udpmulti;
mod udpseg;
mod uneven;

// ---------------------------------------------------------------------------
// Allocation counting (per thread)
// ---------------------------------------------------------------------------

struct Counting;
thread_local! { static ALLOCS: Cell<u64> = const { Cell::new(0) }; }

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        let _ = ALLOCS.try_with(|c| c.set(c.get() + 1));
        System.alloc(l)
    }
    unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
        let _ = ALLOCS.try_with(|c| c.set(c.get() + 1));
        System.alloc_zeroed(l)
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        let _ = ALLOCS.try_with(|c| c.set(c.get() + 1));
        System.realloc(p, l, n)
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        System.dealloc(p, l)
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

pub(crate) fn allocs() -> u64 {
    ALLOCS.with(|c| c.get())
}

// ---------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------

#[derive(Clone, Copy)]
pub(crate) enum Rt {
    Kinetio,
    KinetioEpoll,
    Tokio,
    Monoio,
}

pub(crate) const ALL: [Rt; 4] = [Rt::Kinetio, Rt::KinetioEpoll, Rt::Tokio, Rt::Monoio];

pub(crate) fn kinetio_rt(rt: Rt) -> kinetio::Runtime {
    let kind = match rt {
        Rt::KinetioEpoll => kinetio::DriverKind::Epoll,
        _ => kinetio::DriverKind::IoUring,
    };
    kinetio::Builder::new().driver(kind).build().unwrap()
}

impl Rt {
    fn name(self) -> &'static str {
        match self {
            Rt::Kinetio => "kinetio (io_uring)",
            Rt::KinetioEpoll => "kinetio (epoll)",
            Rt::Tokio => "tokio (current_thread)",
            Rt::Monoio => "monoio (io_uring)",
        }
    }

    /// Run `f` on a fresh single-threaded runtime of this kind, on a thread
    /// pinned to `cpu`.
    fn run<T: Send + 'static>(self, cpu: usize, f: impl FnOnce(Rt) -> T + Send + 'static) -> T {
        std::thread::spawn(move || {
            let _ = pin_to_cpu(cpu);
            f(self)
        })
        .join()
        .unwrap()
    }
}

pub(crate) struct Measured {
    pub(crate) wall: Duration,
    pub(crate) cpu: Duration,
    pub(crate) allocs: u64,
}

macro_rules! block_on {
    ($rt:expr, $body:expr) => {
        match $rt {
            Rt::Kinetio | Rt::KinetioEpoll => $crate::kinetio_rt($rt).block_on($body),
            Rt::Tokio => tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on($body),
            Rt::Monoio => monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
                .enable_timer()
                .build()
                .unwrap()
                .block_on($body),
        }
    };
}
pub(crate) use block_on;

pub(crate) fn print_header(title: &str, unit: &str) {
    println!("\n## {title}\n");
    println!("| runtime | time/{unit} | CPU/{unit} | allocs/{unit} |");
    println!("|---|---:|---:|---:|");
}

pub(crate) fn print_row(rt: Rt, m: &Measured, ops: u64) {
    println!(
        "| {} | {:.1} ns | {:.1} ns | {:.2} |",
        rt.name(),
        m.wall.as_nanos() as f64 / ops as f64,
        m.cpu.as_nanos() as f64 / ops as f64,
        m.allocs as f64 / ops as f64
    );
}

// ---------------------------------------------------------------------------
// spawn
// ---------------------------------------------------------------------------

fn bench_spawn(quick: bool) {
    let rounds: u64 = if quick { 200 } else { 2000 };
    const BATCH: usize = 1000;
    print_header(
        &format!(
            "spawn + join ({} tasks, batches of {BATCH})",
            rounds * BATCH as u64
        ),
        "task",
    );
    for rt in ALL {
        let m = rt.run(0, move |rt| {
            let mut out = None;
            macro_rules! body {
                ($spawn:path) => {
                    async {
                        let mut hs = Vec::with_capacity(BATCH);
                        // Warm up.
                        for i in 0..BATCH {
                            hs.push($spawn(async move { i }));
                        }
                        for h in hs.drain(..) {
                            let _ = std::hint::black_box(h.await);
                        }
                        let a0 = allocs();
                        let c0 = cpu_time(RUSAGE_THREAD);
                        let t0 = Instant::now();
                        for _ in 0..rounds {
                            for i in 0..BATCH {
                                hs.push($spawn(async move { i }));
                            }
                            for h in hs.drain(..) {
                                let _ = std::hint::black_box(h.await);
                            }
                        }
                        out = Some(Measured {
                            wall: t0.elapsed(),
                            cpu: cpu_time(RUSAGE_THREAD) - c0,
                            allocs: allocs() - a0,
                        });
                    }
                };
            }
            match rt {
                Rt::Kinetio | Rt::KinetioEpoll => kinetio_rt(rt).block_on(body!(kinetio::spawn)),
                Rt::Tokio => tokio::runtime::Builder::new_current_thread()
                    .build()
                    .unwrap()
                    .block_on(body!(tokio::task::spawn)),
                Rt::Monoio => monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
                    .build()
                    .unwrap()
                    .block_on(body!(monoio::spawn)),
            }
            out.unwrap()
        });
        print_row(rt, &m, rounds * BATCH as u64);
    }
}

// ---------------------------------------------------------------------------
// yield
// ---------------------------------------------------------------------------

fn bench_yield(quick: bool) {
    let n: u64 = if quick { 200_000 } else { 2_000_000 };
    print_header(&format!("yield_now ({n} yields)"), "yield");
    for rt in ALL {
        let m = rt.run(0, move |rt| {
            let mut out = None;
            macro_rules! body {
                ($yield:path) => {
                    async {
                        for _ in 0..1000 {
                            $yield().await;
                        }
                        let a0 = allocs();
                        let c0 = cpu_time(RUSAGE_THREAD);
                        let t0 = Instant::now();
                        for _ in 0..n {
                            $yield().await;
                        }
                        out = Some(Measured {
                            wall: t0.elapsed(),
                            cpu: cpu_time(RUSAGE_THREAD) - c0,
                            allocs: allocs() - a0,
                        });
                    }
                };
            }
            // The yield is done inside a spawned task, the common case.
            match rt {
                Rt::Kinetio | Rt::KinetioEpoll => {
                    let r = kinetio_rt(rt);
                    r.block_on(async {
                        kinetio::spawn(async move {
                            body!(kinetio::yield_now).await;
                            out
                        })
                        .await
                        .unwrap()
                    })
                }
                Rt::Tokio => tokio::runtime::Builder::new_current_thread()
                    .build()
                    .unwrap()
                    .block_on(async {
                        tokio::task::spawn(async move {
                            body!(tokio::task::yield_now).await;
                            out
                        })
                        .await
                        .unwrap()
                    }),
                Rt::Monoio => monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
                    .build()
                    .unwrap()
                    .block_on(async {
                        monoio::spawn(async move {
                            body!(monoio_yield).await;
                            out
                        })
                        .await
                    }),
            }
            .unwrap()
        });
        print_row(rt, &m, n);
    }
}

async fn monoio_yield() {
    struct Y(bool);
    impl std::future::Future for Y {
        type Output = ();
        fn poll(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<()> {
            if self.0 {
                return std::task::Poll::Ready(());
            }
            self.0 = true;
            cx.waker().wake_by_ref();
            std::task::Poll::Pending
        }
    }
    Y(false).await
}

// ---------------------------------------------------------------------------
// timers
// ---------------------------------------------------------------------------

fn bench_timer(quick: bool) {
    let tasks: usize = if quick { 1000 } else { 10_000 };
    let rounds = 10u64;
    print_header(
        &format!("timers ({tasks} concurrent 1 ms sleeps, {rounds} rounds)"),
        "sleep",
    );
    for rt in ALL {
        let m = rt.run(0, move |rt| {
            macro_rules! body {
                ($spawn:path, $sleep:path) => {
                    async move {
                        let mut hs = Vec::with_capacity(tasks);
                        let round = |hs: &mut Vec<_>| {
                            for _ in 0..tasks {
                                hs.push($spawn(async { $sleep(Duration::from_millis(1)).await }));
                            }
                        };
                        round(&mut hs);
                        for h in hs.drain(..) {
                            let _ = h.await;
                        }
                        let a0 = allocs();
                        let c0 = cpu_time(RUSAGE_THREAD);
                        let t0 = Instant::now();
                        for _ in 0..rounds {
                            round(&mut hs);
                            for h in hs.drain(..) {
                                let _ = h.await;
                            }
                        }
                        Measured {
                            wall: t0.elapsed(),
                            cpu: cpu_time(RUSAGE_THREAD) - c0,
                            allocs: allocs() - a0,
                        }
                    }
                };
            }
            match rt {
                Rt::Kinetio | Rt::KinetioEpoll => {
                    block_on!(rt, body!(kinetio::spawn, kinetio::time::sleep))
                }
                Rt::Tokio => block_on!(rt, body!(tokio::task::spawn, tokio::time::sleep)),
                Rt::Monoio => block_on!(rt, body!(monoio::spawn, monoio::time::sleep)),
            }
        });
        // Wall time is dominated by the 1 ms sleeps; CPU is what matters.
        print_row(rt, &m, rounds * tasks as u64);
    }
}

/// UDP round trips over loopback inside one runtime: a task echoes each
/// datagram back, the main task sends and waits for the echo.
fn bench_udp(quick: bool) {
    let n: u64 = if quick { 20_000 } else { 200_000 };
    print_header(
        &format!("UDP echo round trips, 64-byte datagrams ({n}, one core)"),
        "round trip",
    );
    for rt in ALL {
        let m = rt.run(0, move |rt| match rt {
            Rt::Kinetio | Rt::KinetioEpoll => block_on!(rt, async move {
                use kinetio::net::UdpSocket;
                let a = UdpSocket::bind("127.0.0.1:0").unwrap();
                let b = UdpSocket::bind("127.0.0.1:0").unwrap();
                let b_addr = b.local_addr().unwrap();
                kinetio::spawn(async move {
                    let mut buf = Vec::with_capacity(2048);
                    loop {
                        buf.clear();
                        let (r, bb) = b.recv_from(buf).await;
                        let Ok((_, from)) = r else { break };
                        let (r, bb) = b.send_to(bb, from).await;
                        if r.is_err() {
                            break;
                        }
                        buf = bb;
                    }
                });
                let mut buf = vec![7u8; 64];
                let mut back = Vec::with_capacity(2048);
                let mut measured = None;
                for (k, measure) in [(n / 10, false), (n, true)] {
                    let a0 = allocs();
                    let c0 = cpu_time(RUSAGE_THREAD);
                    let t0 = Instant::now();
                    for _ in 0..k {
                        let (r, b1) = a.send_to(buf, b_addr).await;
                        r.unwrap();
                        buf = b1;
                        back.clear();
                        let (r, b2) = a.recv_from(back).await;
                        assert_eq!(r.unwrap().0, 64);
                        back = b2;
                    }
                    if measure {
                        measured = Some(Measured {
                            wall: t0.elapsed(),
                            cpu: cpu_time(RUSAGE_THREAD) - c0,
                            allocs: allocs() - a0,
                        });
                    }
                }
                measured.unwrap()
            }),
            Rt::Tokio => block_on!(rt, async move {
                use tokio::net::UdpSocket;
                let a = UdpSocket::bind("127.0.0.1:0").await.unwrap();
                let b = UdpSocket::bind("127.0.0.1:0").await.unwrap();
                let b_addr = b.local_addr().unwrap();
                tokio::spawn(async move {
                    let mut buf = [0u8; 2048];
                    while let Ok((n, from)) = b.recv_from(&mut buf).await {
                        if b.send_to(&buf[..n], from).await.is_err() {
                            break;
                        }
                    }
                });
                let msg = [7u8; 64];
                let mut back = [0u8; 2048];
                let mut measured = None;
                for (k, measure) in [(n / 10, false), (n, true)] {
                    let a0 = allocs();
                    let c0 = cpu_time(RUSAGE_THREAD);
                    let t0 = Instant::now();
                    for _ in 0..k {
                        a.send_to(&msg, b_addr).await.unwrap();
                        assert_eq!(a.recv_from(&mut back).await.unwrap().0, 64);
                    }
                    if measure {
                        measured = Some(Measured {
                            wall: t0.elapsed(),
                            cpu: cpu_time(RUSAGE_THREAD) - c0,
                            allocs: allocs() - a0,
                        });
                    }
                }
                measured.unwrap()
            }),
            Rt::Monoio => block_on!(rt, async move {
                use monoio::net::udp::UdpSocket;
                let a = UdpSocket::bind("127.0.0.1:0").unwrap();
                let b = UdpSocket::bind("127.0.0.1:0").unwrap();
                let b_addr = b.local_addr().unwrap();
                monoio::spawn(async move {
                    let mut buf = Vec::with_capacity(2048);
                    loop {
                        buf.clear();
                        let (r, bb) = b.recv_from(buf).await;
                        let Ok((_, from)) = r else { break };
                        let (r, bb) = b.send_to(bb, from).await;
                        if r.is_err() {
                            break;
                        }
                        buf = bb;
                    }
                });
                let mut buf = vec![7u8; 64];
                let mut back = Vec::with_capacity(2048);
                let mut measured = None;
                for (k, measure) in [(n / 10, false), (n, true)] {
                    let a0 = allocs();
                    let c0 = cpu_time(RUSAGE_THREAD);
                    let t0 = Instant::now();
                    for _ in 0..k {
                        let (r, b1) = a.send_to(buf, b_addr).await;
                        r.unwrap();
                        buf = b1;
                        back.clear();
                        let (r, b2) = a.recv_from(back).await;
                        assert_eq!(r.unwrap().0, 64);
                        back = b2;
                    }
                    if measure {
                        measured = Some(Measured {
                            wall: t0.elapsed(),
                            cpu: cpu_time(RUSAGE_THREAD) - c0,
                            allocs: allocs() - a0,
                        });
                    }
                }
                measured.unwrap()
            }),
        });
        print_row(rt, &m, n);
    }
}

/// Timeouts that never fire: arm a long timeout around work that finishes
/// first, then cancel it. This is what a server does on every request.
fn bench_timeout_churn(quick: bool) {
    let n: u64 = if quick { 200_000 } else { 2_000_000 };
    print_header(
        &format!("timeout churn ({n} 30 s timeouts armed and cancelled, 10k live)"),
        "timeout",
    );
    for rt in ALL {
        let m = rt.run(0, move |rt| {
            macro_rules! body {
                ($spawn:path, $sleep:path, $timeout:path, $yield:path) => {
                    async move {
                        // 10k long sleeps stay armed the whole time, so the
                        // timer structure is not trivially small.
                        let mut live = Vec::with_capacity(10_000);
                        for _ in 0..10_000 {
                            live.push($spawn(async { $sleep(Duration::from_secs(60)).await }));
                        }
                        $yield().await;
                        let run = |k: u64| async move {
                            for _ in 0..k {
                                let _ = $timeout(Duration::from_secs(30), $yield()).await;
                            }
                        };
                        run(n / 10).await;
                        let a0 = allocs();
                        let c0 = cpu_time(RUSAGE_THREAD);
                        let t0 = Instant::now();
                        run(n).await;
                        let m = Measured {
                            wall: t0.elapsed(),
                            cpu: cpu_time(RUSAGE_THREAD) - c0,
                            allocs: allocs() - a0,
                        };
                        for h in live {
                            h.abort_handle_compat();
                        }
                        m
                    }
                };
            }
            match rt {
                Rt::Kinetio | Rt::KinetioEpoll => block_on!(
                    rt,
                    body!(
                        kinetio::spawn,
                        kinetio::time::sleep,
                        kinetio::time::timeout,
                        kinetio::yield_now
                    )
                ),
                Rt::Tokio => block_on!(
                    rt,
                    body!(
                        tokio::task::spawn,
                        tokio::time::sleep,
                        tokio::time::timeout,
                        tokio::task::yield_now
                    )
                ),
                Rt::Monoio => block_on!(
                    rt,
                    body!(
                        monoio::spawn,
                        monoio::time::sleep,
                        monoio::time::timeout,
                        monoio_yield
                    )
                ),
            }
        });
        print_row(rt, &m, n);
    }
}

/// Lets the churn benchmark drop its long sleeps the same way everywhere.
trait AbortCompat {
    fn abort_handle_compat(self);
}

impl<T> AbortCompat for kinetio::JoinHandle<T> {
    fn abort_handle_compat(self) {
        self.abort();
    }
}

impl<T> AbortCompat for tokio::task::JoinHandle<T> {
    fn abort_handle_compat(self) {
        self.abort();
    }
}

impl<T> AbortCompat for monoio::task::JoinHandle<T> {
    fn abort_handle_compat(self) {
        drop(self);
    }
}

// ---------------------------------------------------------------------------
// TCP echo
// ---------------------------------------------------------------------------

pub(crate) const MSG: usize = 64;
/// Shape of each core's shared pool for the `KinetioPool` servers:
/// `POOL=count:size`, 256 buffers of 16 KiB (4 MiB) by default.
pub(crate) fn pool_shape() -> (usize, usize) {
    std::env::var("POOL")
        .ok()
        .and_then(|p| {
            let (c, s) = p.split_once(':')?;
            Some((c.parse().ok()?, s.parse().ok()?))
        })
        .unwrap_or((256, 16384))
}

struct EchoResult {
    requests: u64,
    /// Every request the server handled, warmup included.
    total_requests: u64,
    elapsed: Duration,
    server_cpu: Duration,
    server_allocs: u64,
    p50: Duration,
    p99: Duration,
}

fn echo_server(rt: Rt, listener: std::net::TcpListener, stop: Arc<AtomicBool>) -> (Duration, u64) {
    listener.set_nonblocking(true).unwrap();
    let c0 = cpu_time(RUSAGE_THREAD);
    let a0 = allocs();
    match rt {
        Rt::Kinetio | Rt::KinetioEpoll => {
            let r = kinetio_rt(rt);
            r.block_on(async move {
                let l = kinetio::net::TcpListener::from(listener);
                let accept = kinetio::spawn(async move {
                    loop {
                        let Ok((s, _)) = l.accept().await else { break };
                        s.set_nodelay(true).unwrap();
                        kinetio::spawn(async move {
                            let mut buf = Vec::with_capacity(4096);
                            loop {
                                buf.clear();
                                let (r, b) = s.read(buf).await;
                                match r {
                                    Ok(0) | Err(_) => break,
                                    Ok(_) => {}
                                }
                                let (r, b) = s.write_all(b).await;
                                if r.is_err() {
                                    break;
                                }
                                buf = b;
                            }
                        });
                    }
                });
                while !stop.load(Ordering::Relaxed) {
                    kinetio::time::sleep(Duration::from_millis(20)).await;
                }
                accept.abort();
            });
        }
        Rt::Tokio => {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let r = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            r.block_on(async move {
                let l = tokio::net::TcpListener::from_std(listener).unwrap();
                let accept = tokio::spawn(async move {
                    loop {
                        let Ok((mut s, _)) = l.accept().await else {
                            break;
                        };
                        s.set_nodelay(true).unwrap();
                        tokio::spawn(async move {
                            let mut buf = vec![0u8; 4096];
                            loop {
                                let n = match s.read(&mut buf).await {
                                    Ok(0) | Err(_) => break,
                                    Ok(n) => n,
                                };
                                if s.write_all(&buf[..n]).await.is_err() {
                                    break;
                                }
                            }
                        });
                    }
                });
                while !stop.load(Ordering::Relaxed) {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                accept.abort();
            });
        }
        Rt::Monoio => {
            use monoio::io::{AsyncReadRent, AsyncWriteRentExt};
            let mut r = monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
                .enable_timer()
                .build()
                .unwrap();
            r.block_on(async move {
                let l = monoio::net::TcpListener::from_std(listener).unwrap();
                monoio::spawn(async move {
                    loop {
                        let Ok((mut s, _)) = l.accept().await else {
                            break;
                        };
                        s.set_nodelay(true).unwrap();
                        monoio::spawn(async move {
                            let mut buf = Vec::with_capacity(4096);
                            loop {
                                buf.clear();
                                let (r, b) = s.read(buf).await;
                                match r {
                                    Ok(0) | Err(_) => break,
                                    Ok(_) => {}
                                }
                                let (r, b) = s.write_all(b).await;
                                if r.is_err() {
                                    break;
                                }
                                buf = b;
                            }
                        });
                    }
                });
                while !stop.load(Ordering::Relaxed) {
                    monoio::time::sleep(Duration::from_millis(20)).await;
                }
            });
        }
    }
    (cpu_time(RUSAGE_THREAD) - c0, allocs() - a0)
}

fn bench_echo_one(rt: Rt, conns: usize, dur: Duration) -> EchoResult {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let s2 = stop.clone();
    let server = std::thread::Builder::new()
        .name("server".into())
        .spawn(move || {
            let _ = pin_to_cpu(0);
            echo_server(rt, listener, s2)
        })
        .unwrap();
    std::thread::sleep(Duration::from_millis(100));

    let measuring = Arc::new(AtomicBool::new(false));
    let done = Arc::new(AtomicBool::new(false));
    let clients: Vec<_> = (0..conns)
        .map(|_| {
            let measuring = measuring.clone();
            let done = done.clone();
            std::thread::spawn(move || {
                let mut s = std::net::TcpStream::connect(addr).unwrap();
                s.set_nodelay(true).unwrap();
                let msg = [7u8; MSG];
                let mut back = [0u8; MSG];
                let mut lat = Vec::with_capacity(1 << 20);
                let mut count = 0u64;
                let mut total = 0u64;
                while !done.load(Ordering::Relaxed) {
                    let t = Instant::now();
                    s.write_all(&msg).unwrap();
                    s.read_exact(&mut back).unwrap();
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

    // Warm up, then measure the server over `dur`.
    std::thread::sleep(Duration::from_millis(300));
    measuring.store(true, Ordering::SeqCst);
    let t0 = Instant::now();
    std::thread::sleep(dur);
    measuring.store(false, Ordering::SeqCst);
    let elapsed = t0.elapsed();
    done.store(true, Ordering::SeqCst);
    let mut requests = 0;
    let mut total_requests = 0;
    let mut lats = Vec::new();
    for c in clients {
        let (n, t, l) = c.join().unwrap();
        requests += n;
        total_requests += t;
        lats.extend(l);
    }
    stop.store(true, Ordering::SeqCst);
    let (server_cpu, server_allocs) = server.join().unwrap();
    lats.sort_unstable();
    let pct = |p: f64| {
        lats.get(((lats.len() as f64 * p) as usize).min(lats.len().saturating_sub(1)))
            .copied()
            .unwrap_or_default()
    };
    EchoResult {
        requests,
        total_requests,
        elapsed,
        server_cpu,
        server_allocs,
        p50: pct(0.50),
        p99: pct(0.99),
    }
}

fn bench_echo(quick: bool) {
    let dur = Duration::from_secs(if quick { 2 } else { 5 });
    let conns_list: Vec<usize> = match std::env::var("CONNS") {
        Ok(c) => vec![c.parse().unwrap()],
        Err(_) => vec![1, 32],
    };
    for conns in conns_list {
        println!(
            "\n## TCP echo, {MSG}-byte messages, {conns} connection(s), server on 1 pinned core\n"
        );
        println!(
            "| runtime | requests/s | p50 | p99 | server CPU/request | server allocs/request |"
        );
        println!("|---|---:|---:|---:|---:|---:|");
        let only = std::env::var("ONLY").ok();
        for rt in ALL {
            if only.as_deref().is_some_and(|o| !rt.name().starts_with(o)) {
                continue;
            }
            let r = bench_echo_one(rt, conns, dur);
            let rps = r.requests as f64 / r.elapsed.as_secs_f64();
            // The server thread's CPU (user + kernel, which includes the
            // loopback TCP stack) over every request it handled.
            let total = r.total_requests.max(1) as f64;
            println!(
                "| {} | {:.0} | {:.1} µs | {:.1} µs | {:.2} µs | {:.4} |",
                rt.name(),
                rps,
                r.p50.as_nanos() as f64 / 1000.0,
                r.p99.as_nanos() as f64 / 1000.0,
                r.server_cpu.as_nanos() as f64 / 1000.0 / total,
                r.server_allocs as f64 / total,
            );
        }
    }
}

// ---------------------------------------------------------------------------
// multi-core echo
// ---------------------------------------------------------------------------

#[derive(Clone, Copy)]
pub(crate) enum Mrt {
    /// kinetio `Builder::run`: one pinned core each, SO_REUSEPORT listener per core.
    Kinetio(kinetio::DriverKind),
    /// The same, receiving into a shared buffer pool (`recv_stream`) and
    /// echoing the received buffer back without a copy.
    KinetioPool(kinetio::DriverKind),
    /// Tokio's work-stealing multi-thread runtime, one shared listener.
    TokioMt,
    /// One Monoio runtime per pinned thread, SO_REUSEPORT listener per thread.
    MonoioPerCore,
}

impl Mrt {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Mrt::Kinetio(kinetio::DriverKind::Epoll) => "kinetio (epoll, per core)",
            Mrt::Kinetio(_) => "kinetio (io_uring, per core)",
            Mrt::KinetioPool(kinetio::DriverKind::Epoll) => "kinetio (epoll, shared buffers)",
            Mrt::KinetioPool(_) => "kinetio (io_uring, buffer ring)",
            Mrt::TokioMt => "tokio (multi_thread)",
            Mrt::MonoioPerCore => "monoio (io_uring, per core)",
        }
    }
}

/// A listening socket with SO_REUSEPORT, as a std listener.
pub(crate) fn reuseport_listener(addr: SocketAddr) -> std::net::TcpListener {
    use std::os::fd::{FromRawFd, IntoRawFd};
    let l = kinetio::net::TcpListener::bind_reuseport(addr).unwrap();
    unsafe { std::net::TcpListener::from_raw_fd(l.into_raw_fd()) }
}

/// Run the echo server on `workers` cores until `stop`; returns the total
/// CPU time of the server threads.
pub(crate) fn multi_server(
    rt: Mrt,
    workers: usize,
    addr: SocketAddr,
    first: std::net::TcpListener,
    ready: Arc<std::sync::Barrier>,
    stop: Arc<AtomicBool>,
) -> Duration {
    match rt {
        Mrt::Kinetio(kind) => {
            let first = std::sync::Mutex::new(Some(first));
            let cpus = kinetio::Builder::new()
                .driver(kind)
                .workers(workers)
                .run(|_core| {
                    let std_l = first
                        .lock()
                        .unwrap()
                        .take()
                        .unwrap_or_else(|| reuseport_listener(addr));
                    let stop = stop.clone();
                    let ready = ready.clone();
                    async move {
                        let c0 = cpu_time(RUSAGE_THREAD);
                        let l = kinetio::net::TcpListener::from(std_l);
                        let accept = kinetio::spawn(async move {
                            loop {
                                let Ok((s, _)) = l.accept().await else { break };
                                s.set_nodelay(true).unwrap();
                                kinetio::spawn(async move {
                                    let mut buf = Vec::with_capacity(4096);
                                    loop {
                                        buf.clear();
                                        let (r, b) = s.read(buf).await;
                                        match r {
                                            Ok(0) | Err(_) => break,
                                            Ok(_) => {}
                                        }
                                        let (r, b) = s.write_all(b).await;
                                        if r.is_err() {
                                            break;
                                        }
                                        buf = b;
                                    }
                                });
                            }
                        });
                        kinetio::spawn_blocking(move || {
                            ready.wait();
                        })
                        .await;
                        while !stop.load(Ordering::Relaxed) {
                            kinetio::time::sleep(Duration::from_millis(20)).await;
                        }
                        accept.abort();
                        cpu_time(RUSAGE_THREAD) - c0
                    }
                })
                .unwrap();
            cpus.into_iter().sum()
        }
        Mrt::KinetioPool(kind) => {
            let first = std::sync::Mutex::new(Some(first));
            let cpus = kinetio::Builder::new()
                .driver(kind)
                .workers(workers)
                .buffer_ring(pool_shape().0, pool_shape().1)
                .run(|_core| {
                    let std_l = first
                        .lock()
                        .unwrap()
                        .take()
                        .unwrap_or_else(|| reuseport_listener(addr));
                    let stop = stop.clone();
                    let ready = ready.clone();
                    async move {
                        let c0 = cpu_time(RUSAGE_THREAD);
                        let l = kinetio::net::TcpListener::from(std_l);
                        let accept = kinetio::spawn(async move {
                            let mut incoming = l.incoming();
                            loop {
                                let Ok(s) = incoming.next().await else { break };
                                s.set_nodelay(true).unwrap();
                                kinetio::spawn(async move {
                                    let Ok(mut rx) = s.recv_stream() else { return };
                                    while let Some(Ok(buf)) = rx.next().await {
                                        let (r, _) = s.write_all(buf).await;
                                        if r.is_err() {
                                            break;
                                        }
                                    }
                                });
                            }
                        });
                        kinetio::spawn_blocking(move || {
                            ready.wait();
                        })
                        .await;
                        while !stop.load(Ordering::Relaxed) {
                            kinetio::time::sleep(Duration::from_millis(20)).await;
                        }
                        accept.abort();
                        cpu_time(RUSAGE_THREAD) - c0
                    }
                })
                .unwrap();
            cpus.into_iter().sum()
        }
        Mrt::TokioMt => {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let total = Arc::new(std::sync::Mutex::new(Duration::ZERO));
            let t2 = total.clone();
            let next_cpu = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let r = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(workers)
                .enable_all()
                .on_thread_start(move || {
                    // Pin workers like the other runtimes so clients keep their cores.
                    let i = next_cpu.fetch_add(1, Ordering::Relaxed);
                    let _ = pin_to_cpu(i % workers);
                })
                .on_thread_stop(move || {
                    *t2.lock().unwrap() += cpu_time(RUSAGE_THREAD);
                })
                .build()
                .unwrap();
            first.set_nonblocking(true).unwrap();
            r.block_on(async move {
                let l = tokio::net::TcpListener::from_std(first).unwrap();
                let accept = tokio::spawn(async move {
                    loop {
                        let Ok((mut s, _)) = l.accept().await else {
                            break;
                        };
                        s.set_nodelay(true).unwrap();
                        tokio::spawn(async move {
                            let mut buf = vec![0u8; 4096];
                            loop {
                                let n = match s.read(&mut buf).await {
                                    Ok(0) | Err(_) => break,
                                    Ok(n) => n,
                                };
                                if s.write_all(&buf[..n]).await.is_err() {
                                    break;
                                }
                            }
                        });
                    }
                });
                // The barrier counts one party per server core.
                let waits: Vec<_> = (0..workers)
                    .map(|_| {
                        let ready = ready.clone();
                        tokio::task::spawn_blocking(move || {
                            ready.wait();
                        })
                    })
                    .collect();
                for w in waits {
                    w.await.unwrap();
                }
                while !stop.load(Ordering::Relaxed) {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                accept.abort();
            });
            r.shutdown_timeout(Duration::from_secs(2));
            let t = *total.lock().unwrap();
            t
        }
        Mrt::MonoioPerCore => {
            let mut first = Some(first);
            let threads: Vec<_> = (0..workers)
                .map(|core| {
                    let std_l = first.take().unwrap_or_else(|| reuseport_listener(addr));
                    let stop = stop.clone();
                    let ready = ready.clone();
                    std::thread::spawn(move || {
                        use monoio::io::{AsyncReadRent, AsyncWriteRentExt};
                        let _ = pin_to_cpu(core);
                        let c0 = cpu_time(RUSAGE_THREAD);
                        let mut r = monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
                            .enable_timer()
                            .build()
                            .unwrap();
                        r.block_on(async move {
                            std_l.set_nonblocking(true).unwrap();
                            let l = monoio::net::TcpListener::from_std(std_l).unwrap();
                            monoio::spawn(async move {
                                loop {
                                    let Ok((mut s, _)) = l.accept().await else {
                                        break;
                                    };
                                    s.set_nodelay(true).unwrap();
                                    monoio::spawn(async move {
                                        let mut buf = Vec::with_capacity(4096);
                                        loop {
                                            buf.clear();
                                            let (r, b) = s.read(buf).await;
                                            match r {
                                                Ok(0) | Err(_) => break,
                                                Ok(_) => {}
                                            }
                                            let (r, b) = s.write_all(b).await;
                                            if r.is_err() {
                                                break;
                                            }
                                            buf = b;
                                        }
                                    });
                                }
                            });
                            // A blocking wait would stall this core's accepts:
                            // poll the barrier's flag instead.
                            let ready2 = ready.clone();
                            let waited = Arc::new(AtomicBool::new(false));
                            let w2 = waited.clone();
                            std::thread::spawn(move || {
                                ready2.wait();
                                w2.store(true, Ordering::SeqCst);
                            });
                            while !waited.load(Ordering::Relaxed) {
                                monoio::time::sleep(Duration::from_millis(1)).await;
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

fn bench_multi_one(rt: Mrt, workers: usize, conns: usize, dur: Duration) -> EchoResult {
    let first = reuseport_listener("127.0.0.1:0".parse().unwrap());
    let addr = first.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    // Every server core (plus this thread) must be listening before clients
    // connect, or SO_REUSEPORT would send them all to the first listener.
    let ready = Arc::new(std::sync::Barrier::new(workers + 1));
    let (s2, r2) = (stop.clone(), ready.clone());
    let server = std::thread::spawn(move || multi_server(rt, workers, addr, first, r2, s2));
    ready.wait();
    std::thread::sleep(Duration::from_millis(50));

    let cpus = kinetio::sys::allowed_cpus();
    let client_cpus: Vec<usize> = cpus.iter().copied().skip(workers).collect();
    let measuring = Arc::new(AtomicBool::new(false));
    let done = Arc::new(AtomicBool::new(false));
    let clients: Vec<_> = (0..conns)
        .map(|i| {
            let measuring = measuring.clone();
            let done = done.clone();
            let cpu = client_cpus.get(i % client_cpus.len().max(1)).copied();
            std::thread::spawn(move || {
                if let Some(cpu) = cpu {
                    let _ = pin_to_cpu(cpu);
                }
                let mut s = std::net::TcpStream::connect(addr).unwrap();
                s.set_nodelay(true).unwrap();
                let msg = [7u8; MSG];
                let mut back = [0u8; MSG];
                let mut lat = Vec::with_capacity(1 << 20);
                let (mut count, mut total) = (0u64, 0u64);
                while !done.load(Ordering::Relaxed) {
                    let t = Instant::now();
                    s.write_all(&msg).unwrap();
                    s.read_exact(&mut back).unwrap();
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
    measuring.store(true, Ordering::SeqCst);
    let t0 = Instant::now();
    std::thread::sleep(dur);
    measuring.store(false, Ordering::SeqCst);
    let elapsed = t0.elapsed();
    done.store(true, Ordering::SeqCst);
    let (mut requests, mut total_requests, mut lats) = (0, 0, Vec::new());
    for c in clients {
        let (n, t, l) = c.join().unwrap();
        requests += n;
        total_requests += t;
        lats.extend(l);
    }
    stop.store(true, Ordering::SeqCst);
    let server_cpu = server.join().unwrap();
    lats.sort_unstable();
    let pct = |p: f64| {
        lats.get(((lats.len() as f64 * p) as usize).min(lats.len().saturating_sub(1)))
            .copied()
            .unwrap_or_default()
    };
    EchoResult {
        requests,
        total_requests,
        elapsed,
        server_cpu,
        server_allocs: 0,
        p50: pct(0.50),
        p99: pct(0.99),
    }
}

fn bench_multi(quick: bool) {
    let dur = Duration::from_secs(if quick { 2 } else { 5 });
    let ncpu = kinetio::sys::allowed_cpus().len();
    // Half the CPUs serve, the other half run the load generator.
    let workers = std::env::var("WORKERS")
        .ok()
        .and_then(|w| w.parse().ok())
        .unwrap_or((ncpu / 2).max(1));
    let conns = 64;
    println!(
        "\n## TCP echo across cores: {MSG}-byte messages, {conns} connections, server on {workers} pinned core(s), clients on the other {}\n",
        ncpu.saturating_sub(workers)
    );
    println!("| runtime | requests/s | p50 | p99 | server CPU/request |");
    println!("|---|---:|---:|---:|---:|");
    for rt in [
        Mrt::Kinetio(kinetio::DriverKind::IoUring),
        Mrt::Kinetio(kinetio::DriverKind::Epoll),
        Mrt::TokioMt,
        Mrt::MonoioPerCore,
    ] {
        let r = bench_multi_one(rt, workers, conns, dur);
        let rps = r.requests as f64 / r.elapsed.as_secs_f64();
        println!(
            "| {} | {:.0} | {:.1} µs | {:.1} µs | {:.2} µs |",
            rt.name(),
            rps,
            r.p50.as_nanos() as f64 / 1000.0,
            r.p99.as_nanos() as f64 / 1000.0,
            r.server_cpu.as_nanos() as f64 / 1000.0 / r.total_requests.max(1) as f64,
        );
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.first().map(String::as_str) == Some("serve") {
        load::serve(&args[1], args[2].parse().unwrap());
        return;
    }
    if args.first().map(String::as_str) == Some("turns") {
        turns::bench_turns(&args[1..]);
        return;
    }
    let quick = args.iter().any(|a| a == "--quick");
    let which = args
        .iter()
        .find(|a| !a.starts_with("--"))
        .map(String::as_str)
        .unwrap_or("all");
    println!(
        "# kinetio benchmarks\n\nCPUs available: {}.",
        kinetio::sys::allowed_cpus().len()
    );
    if matches!(which, "spawn" | "all") {
        bench_spawn(quick);
    }
    if matches!(which, "yield" | "all") {
        bench_yield(quick);
    }
    if matches!(which, "timer" | "all") {
        bench_timer(quick);
        bench_timeout_churn(quick);
    }
    if matches!(which, "echo" | "all") {
        bench_echo(quick);
    }
    if matches!(which, "multi" | "all") {
        bench_multi(quick);
    }
    if matches!(which, "load" | "all") {
        load::bench_load(quick);
    }
    if matches!(which, "idle" | "all") {
        load::bench_idle();
    }
    if matches!(which, "http" | "all") {
        http::bench_http(quick);
    }
    if matches!(which, "udp" | "all") {
        bench_udp(quick);
    }
    if matches!(which, "udpmulti" | "all") {
        udpmulti::bench_udp_multi(quick);
    }
    if matches!(which, "udpseg" | "all") {
        udpseg::bench_udp_segments(quick);
    }
    if matches!(which, "tcpmulti" | "all") {
        tcpmulti::bench_tcp_multi(quick);
    }
    if matches!(which, "chan" | "all") {
        chan::bench_chan(quick);
    }
    if matches!(which, "bulk" | "all") {
        bulk::bench_bulk(quick);
    }
    if matches!(which, "iofeat" | "all") {
        iofeat::bench_iofeat(quick);
    }
    if matches!(which, "grpc" | "all") {
        grpc::bench_grpc(quick);
    }
    if matches!(which, "uneven" | "all") {
        uneven::bench_uneven(quick);
    }
}
