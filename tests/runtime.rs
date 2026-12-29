mod common;

use std::cell::Cell;
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::times;
use kinetio::net::{TcpListener, TcpStream};
use kinetio::time::{sleep, sleep_until, timeout};
use kinetio::{spawn, Builder, Runtime};

#[test]
fn block_on_value() {
    assert_eq!(kinetio::block_on(async { 1 + 2 }), 3);
}

#[test]
fn spawn_and_join() {
    const N: usize = times(1_000);
    let rt = Runtime::new().unwrap();
    let out = rt.block_on(async {
        let hs: Vec<_> = (0..N).map(|i| spawn(async move { i * 2 })).collect();
        let mut sum = 0;
        for h in hs {
            sum += h.await.unwrap();
        }
        sum
    });
    assert_eq!(out, N * (N - 1));
}

#[test]
fn non_send_tasks() {
    let rt = Runtime::new().unwrap();
    let counter = Rc::new(Cell::new(0));
    rt.block_on(async {
        let mut hs = Vec::new();
        for _ in 0..100 {
            let c = counter.clone();
            hs.push(spawn(async move {
                kinetio::yield_now().await;
                c.set(c.get() + 1);
            }));
        }
        for h in hs {
            h.await.unwrap();
        }
    });
    assert_eq!(counter.get(), 100);
}

#[test]
fn detached_tasks_run() {
    let rt = Runtime::new().unwrap();
    let counter = Rc::new(Cell::new(0));
    rt.block_on(async {
        for _ in 0..10 {
            let c = counter.clone();
            drop(spawn(async move { c.set(c.get() + 1) }));
        }
        sleep(Duration::from_millis(5)).await;
    });
    assert_eq!(counter.get(), 10);
}

#[test]
fn panic_is_caught() {
    let rt = Runtime::new().unwrap();
    let err = rt.block_on(async { spawn(async { panic!("boom") }).await.unwrap_err() });
    assert!(err.is_panic());
}

#[test]
fn abort_task() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let h = spawn(async {
            sleep(Duration::from_secs(60)).await;
            1
        });
        kinetio::yield_now().await;
        h.abort();
        assert!(h.await.unwrap_err().is_cancelled());
    });
}

#[test]
fn shutdown_cancels_pending_tasks() {
    struct DropFlag(Rc<Cell<bool>>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.set(true);
        }
    }
    let dropped = Rc::new(Cell::new(false));
    {
        let rt = Runtime::new().unwrap();
        let flag = DropFlag(dropped.clone());
        rt.block_on(async {
            spawn(async move {
                let _f = flag;
                sleep(Duration::from_secs(60)).await;
            });
            kinetio::yield_now().await;
        });
        assert!(!dropped.get());
    }
    assert!(dropped.get());
}

#[test]
fn sleep_waits() {
    let rt = Runtime::new().unwrap();
    let start = Instant::now();
    rt.block_on(sleep(Duration::from_millis(30)));
    let el = start.elapsed();
    assert!(el >= Duration::from_millis(30), "{el:?}");
    assert!(el < Duration::from_millis(500), "{el:?}");
}

#[test]
fn many_timers_fire_in_order() {
    let rt = Runtime::new().unwrap();
    let order = Rc::new(std::cell::RefCell::new(Vec::new()));
    rt.block_on(async {
        let mut hs = Vec::new();
        let start = Instant::now();
        for i in (0..20u64).rev() {
            let o = order.clone();
            hs.push(spawn(async move {
                sleep_until(start + Duration::from_millis(i * 3)).await;
                o.borrow_mut().push(i);
            }));
        }
        for h in hs {
            h.await.unwrap();
        }
    });
    let v = order.borrow().clone();
    assert_eq!(v, (0..20).collect::<Vec<_>>());
}

#[test]
fn timeout_elapses() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let r = timeout(Duration::from_millis(10), sleep(Duration::from_secs(10))).await;
        assert!(r.is_err());
        let r = timeout(Duration::from_secs(10), async { 5 }).await;
        assert_eq!(r, Ok(5));
    });
}

#[test]
fn interval_ticks() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let start = Instant::now();
        let mut iv = kinetio::time::interval(Duration::from_millis(5));
        for _ in 0..4 {
            iv.tick().await;
        }
        assert!(start.elapsed() >= Duration::from_millis(20));
    });
}

#[test]
fn idle_runtime_sleeps_without_spinning() {
    let rt = Runtime::new().unwrap();
    let cpu0 = kinetio::sys::cpu_time(kinetio::sys::RUSAGE_THREAD);
    rt.block_on(sleep(Duration::from_millis(200)));
    let used = kinetio::sys::cpu_time(kinetio::sys::RUSAGE_THREAD) - cpu0;
    // A busy-polling loop would burn ~200ms of CPU here.
    assert!(
        used < Duration::from_millis(20),
        "idle runtime used {used:?} of CPU"
    );
    assert!(rt.stats().parks <= 3, "parked {} times", rt.stats().parks);
}

#[test]
fn spawn_blocking_runs_off_core() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let core_thread = std::thread::current().id();
        let (v, tid) = kinetio::spawn_blocking(|| {
            std::thread::sleep(Duration::from_millis(20));
            (42, std::thread::current().id())
        })
        .await;
        assert_eq!(v, 42);
        assert_ne!(tid, core_thread);
    });
}

#[test]
fn spawn_blocking_does_not_stall_core() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let (finished, is_finished) = std::sync::mpsc::channel();
        spawn(async move {
            for _ in 0..10 {
                sleep(Duration::from_millis(1)).await;
            }
            finished.send(()).unwrap();
        });
        // Blocks its thread until the core has done all that.
        let r = kinetio::spawn_blocking(move || is_finished.recv_timeout(Duration::from_secs(30)));
        assert!(r.await.is_ok(), "the core waited for the closure");
    });
}

#[test]
fn tcp_echo() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = spawn(async move {
            let (stream, peer) = listener.accept().await.unwrap();
            assert_eq!(peer.ip(), addr.ip());
            let mut buf = Vec::with_capacity(1024);
            loop {
                let (r, b) = stream.read(buf).await;
                if r.unwrap() == 0 {
                    break;
                }
                let (r, b) = stream.write_all(b).await;
                r.unwrap();
                buf = b;
                buf.clear();
            }
        });
        let client = TcpStream::connect(addr).await.unwrap();
        client.set_nodelay(true).unwrap();
        for i in 0..times(100) {
            let msg = format!("hello {i}").into_bytes();
            let (r, msg) = client.write_all(msg).await;
            r.unwrap();
            let mut got = Vec::with_capacity(64);
            while got.len() < msg.len() {
                let (r, g) = client.read(got).await;
                assert!(r.unwrap() > 0);
                got = g;
            }
            assert_eq!(got, msg);
        }
        drop(client);
        server.await.unwrap();
    });
}

#[test]
fn tcp_connect_refused() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = l.local_addr().unwrap();
        drop(l);
        let err = TcpStream::connect(addr).await.err().unwrap();
        assert_eq!(err.kind(), std::io::ErrorKind::ConnectionRefused);
    });
}

#[test]
fn cancelled_accept_is_safe() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let r = timeout(Duration::from_millis(10), listener.accept()).await;
        assert!(r.is_err());
        // The listener still works after a cancelled accept.
        let addr = listener.local_addr().unwrap();
        let c = spawn(async move { TcpStream::connect(addr).await.unwrap() });
        let (_s, _) = listener.accept().await.unwrap();
        c.await.unwrap();
    });
}

#[test]
fn cancelled_read_keeps_buffer_alive() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let c = spawn(async move { TcpStream::connect(addr).await.unwrap() });
        let (s, _) = listener.accept().await.unwrap();
        let client = c.await.unwrap();
        for _ in 0..50 {
            let r = timeout(
                Duration::from_millis(1),
                s.read(vec![0u8; 0].into_iter().collect::<Vec<u8>>()),
            )
            .await;
            assert!(r.is_err());
        }
        let (r, _) = client.write_all(b"x".to_vec()).await;
        r.unwrap();
        let (r, b) = s.read(Vec::with_capacity(8)).await;
        assert_eq!(r.unwrap(), 1);
        assert_eq!(b, b"x");
    });
    assert_eq!(rt.stats().io_in_flight, 0);
}

#[test]
fn fixed_buffers_echo() {
    let rt = Builder::new().fixed_buffers(16, 4096).build().unwrap();
    rt.block_on(async {
        let Some(mut out) = kinetio::buf::FixedBuf::get() else {
            eprintln!("fixed buffers unavailable here; skipping");
            return;
        };
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let c = spawn(async move { TcpStream::connect(addr).await.unwrap() });
        let (s, _) = listener.accept().await.unwrap();
        let client = c.await.unwrap();
        out.copy_from(b"registered");
        let (r, _out) = client.write_all(out).await;
        r.unwrap();
        let inb = kinetio::buf::FixedBuf::get().unwrap();
        let (r, inb) = s.read(inb).await;
        assert_eq!(r.unwrap(), 10);
        assert_eq!(&inb[..], b"registered");
    });
}

/// How many CPUs the calling thread may run on.
#[cfg(target_os = "linux")]
fn thread_cpus() -> usize {
    std::thread::available_parallelism().unwrap().get()
}

/// How many CPUs the calling thread may run on. The standard library asks
/// about the whole process here, which pinning a thread doesn't change.
#[cfg(target_os = "freebsd")]
fn thread_cpus() -> usize {
    use std::ffi::c_int;
    extern "C" {
        fn cpuset_getaffinity(
            level: c_int,
            which: c_int,
            id: i64,
            size: usize,
            mask: *mut u64,
        ) -> c_int;
    }
    const CPU_LEVEL_WHICH: c_int = 3;
    const CPU_WHICH_TID: c_int = 1;
    let mut mask = [0u64; 16];
    let size = std::mem::size_of_val(&mask);
    // SAFETY: `mask` is a live local array of `size` bytes; id -1 is the
    // calling thread.
    let got =
        unsafe { cpuset_getaffinity(CPU_LEVEL_WHICH, CPU_WHICH_TID, -1, size, mask.as_mut_ptr()) };
    assert_eq!(got, 0, "{}", std::io::Error::last_os_error());
    mask.iter().map(|w| w.count_ones() as usize).sum()
}

/// Blocking work must not share the CPU of the core it was handed over by.
#[cfg(any(target_os = "linux", target_os = "freebsd"))]
#[test]
fn blocking_threads_are_not_pinned() {
    let all = thread_cpus();
    let seen = Builder::new()
        .workers(1)
        .run(|_| async move { (thread_cpus(), kinetio::spawn_blocking(thread_cpus).await) })
        .unwrap();
    assert_eq!(seen, [(1, all)]);
}

#[test]
fn multi_core_run_and_spawn_on() {
    let n = 4;
    let hits = Arc::new(AtomicUsize::new(0));
    let results = Builder::new()
        .workers(n)
        .pin_cores(false)
        .run(|core| {
            let hits = hits.clone();
            async move {
                assert_eq!(kinetio::current_core(), core);
                assert_eq!(kinetio::num_cores(), n);
                let target = (core + 1) % n;
                let remote_hits = hits.clone();
                let h = kinetio::spawn_on(target, move || async move {
                    let hits = remote_hits;
                    sleep(Duration::from_millis(1)).await;
                    hits.fetch_add(1, Ordering::SeqCst);
                    kinetio::current_core()
                });
                let on = h.await.unwrap();
                // A core that returns shuts down and cancels its tasks, so
                // wait until every core's remote task has run.
                while hits.load(Ordering::SeqCst) < n {
                    sleep(Duration::from_millis(1)).await;
                }
                on
            }
        })
        .unwrap();
    assert_eq!(results, vec![1, 2, 3, 0]);
    assert_eq!(hits.load(Ordering::SeqCst), n);
}

#[test]
fn cross_thread_wake_unparks_core() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let start = Instant::now();
        // The core goes to sleep with no timers; only the eventfd can wake it.
        kinetio::spawn_blocking(|| std::thread::sleep(Duration::from_millis(30))).await;
        assert!(start.elapsed() < Duration::from_secs(2));
    });
}

#[cfg(windows)]
#[test]
fn reuseport_is_unsupported_on_windows() {
    let err = TcpListener::bind_reuseport("127.0.0.1:0").unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::Unsupported);
}

#[cfg(unix)]
#[cfg_attr(miri, ignore = "Miri has no SO_REUSEPORT")]
#[test]
fn reuseport_listeners_per_core() {
    let n = 2;
    let port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    };
    let total = Arc::new(AtomicUsize::new(0));
    let t2 = total.clone();
    let clients = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(100));
        for _ in 0..20 {
            let mut s = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
            use std::io::{Read, Write};
            s.write_all(b"ping").unwrap();
            let mut b = [0u8; 4];
            s.read_exact(&mut b).unwrap();
            assert_eq!(&b, b"ping");
        }
    });
    Builder::new()
        .workers(n)
        .pin_cores(false)
        .run(|_| {
            let total = t2.clone();
            async move {
                let l = TcpListener::bind_reuseport(("127.0.0.1", port)).unwrap();
                loop {
                    let r = timeout(Duration::from_millis(400), l.accept()).await;
                    let Ok(Ok((s, _))) = r else { break };
                    total.fetch_add(1, Ordering::SeqCst);
                    spawn(async move {
                        let (r, b) = s.read(Vec::with_capacity(4)).await;
                        r.unwrap();
                        let (r, _) = s.write_all(b).await;
                        r.unwrap();
                    });
                }
            }
        })
        .unwrap();
    clients.join().unwrap();
    assert_eq!(total.load(Ordering::SeqCst), 20);
}

#[test]
fn join_handle_outlives_runtime() {
    let rt = Runtime::new().unwrap();
    let h = rt.spawn(std::future::pending::<()>());
    rt.block_on(kinetio::yield_now());
    drop(rt);
    // The task was cancelled at shutdown; its handle can still be dropped.
    assert!(h.is_finished());
    drop(h);
}

#[test]
fn spawn_on_core_whose_future_finished() {
    // Core 1's future returns at once, but the core stays up until core 0
    // is done too, so work sent to it later still runs there.
    let out = Builder::new()
        .workers(2)
        .pin_cores(false)
        .run(|core| async move {
            if core == 1 {
                return None;
            }
            sleep(Duration::from_millis(50)).await;
            let h = kinetio::spawn_on(1, || async { kinetio::current_core() });
            Some(h.await.map_err(|e| e.is_cancelled()))
        })
        .unwrap();
    assert_eq!(out[0], Some(Ok(1)));
}

#[test]
fn spin_setting_keeps_cross_core_wakeups_working() {
    // Values bounce between two cores through channels, with polling
    // before sleep off and with a long limit: every wake-up must arrive.
    use kinetio::sync::mpsc;
    const LAST: usize = times(2_000);
    for spin in [Duration::ZERO, Duration::from_millis(1)] {
        let (to_1, from_0) = mpsc::channel(1);
        let (to_0, from_1) = mpsc::channel(1);
        let ends = [
            std::sync::Mutex::new(Some((to_1, from_1))),
            std::sync::Mutex::new(Some((to_0, from_0))),
        ];
        let out = kinetio::Builder::new()
            .workers(2)
            .spin(spin)
            .run(|core| {
                let (tx, mut rx) = ends[core].lock().unwrap().take().unwrap();
                async move {
                    let mut last = 0;
                    if core == 0 {
                        tx.send(1).await.unwrap();
                    }
                    while let Some(v) = rx.recv().await {
                        last = v;
                        if v >= LAST {
                            break;
                        }
                        // Sleep now and then so the other core parks.
                        if v % (LAST / 20) == 0 {
                            kinetio::time::sleep(Duration::from_millis(1)).await;
                        }
                        if tx.send(v + 1).await.is_err() {
                            break;
                        }
                    }
                    last
                }
            })
            .unwrap();
        assert!(out.iter().any(|&v| v >= LAST), "spin {spin:?}: {out:?}");
    }
}

/// A wake-up from another thread can come while the core starts to handle
/// the one before. The future then sees what is new, or is polled again.
#[test]
fn a_wake_up_of_the_main_future_is_never_lost() {
    use std::sync::atomic::AtomicU64;
    const ROUNDS: u64 = times(200_000) as u64;
    let (value, seen) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
    let (send, wakers) = std::sync::mpsc::channel::<std::task::Waker>();
    let other = std::thread::spawn({
        let (value, seen) = (value.clone(), seen.clone());
        move || {
            let waker = wakers.recv().unwrap();
            for round in 1..=ROUNDS {
                value.store(2 * round - 1, Ordering::Relaxed);
                waker.wake_by_ref();
                value.store(2 * round, Ordering::Relaxed);
                waker.wake_by_ref();
                let start = Instant::now();
                while seen.load(Ordering::Relaxed) != 2 * round {
                    if start.elapsed() > Duration::from_secs(2) {
                        // Let the core go on, so that the test can end.
                        value.store(2 * ROUNDS, Ordering::Relaxed);
                        waker.wake();
                        return Err(round);
                    }
                    std::hint::spin_loop();
                }
            }
            Ok(())
        }
    });
    let mut send = Some(send);
    kinetio::block_on(std::future::poll_fn(|cx| {
        if let Some(send) = send.take() {
            send.send(cx.waker().clone()).unwrap();
        }
        let v = value.load(Ordering::Relaxed);
        seen.store(v, Ordering::Relaxed);
        match v {
            v if v == 2 * ROUNDS => std::task::Poll::Ready(()),
            _ => std::task::Poll::Pending,
        }
    }));
    assert_eq!(other.join().unwrap(), Ok(()), "lost in that round");
}
