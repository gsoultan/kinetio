//! Proves the hot paths do not allocate once warmed up.
//!
//! A counting global allocator tallies allocations made by the test thread
//! (the runtime's core). Each scenario runs once to warm caches, then again
//! while counting; the second run must allocate nothing.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::time::Duration;

use kinetio::net::{TcpListener, TcpStream};
use kinetio::{spawn, Runtime};

struct Counting;

thread_local! {
    static ALLOCS: Cell<u64> = const { Cell::new(0) };
}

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

fn allocs() -> u64 {
    ALLOCS.with(|c| c.get())
}

/// Run `scenario` twice inside one runtime; return allocations in the second run.
fn measure<F, Fut>(rt: &Runtime, scenario: F) -> u64
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    rt.block_on(async {
        scenario().await;
        let before = allocs();
        scenario().await;
        allocs() - before
    })
}

#[test]
fn spawn_and_join_does_not_allocate() {
    let rt = Runtime::new().unwrap();
    let n = measure(&rt, || async {
        for i in 0..10_000u64 {
            let h = spawn(async move { i + 1 });
            assert_eq!(h.await.unwrap(), i + 1);
        }
    });
    assert_eq!(n, 0, "spawn/join allocated {n} times");
}

#[test]
fn udp_segments_do_not_allocate() {
    let rt = Runtime::new().unwrap();
    let a = kinetio::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let b = kinetio::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let _ = b.set_gro(true);
    let to = b.local_addr().unwrap();
    let bufs = Cell::new((vec![1u8; 12_000], Vec::with_capacity(65536)));
    let n = measure(&rt, || async {
        for _ in 0..100 {
            let (out, mut inp) = bufs.take();
            let (r, out) = a.send_segments(out, 1200, to).await;
            r.unwrap();
            let mut got = 0;
            while got < out.len() {
                inp.clear();
                let r;
                (r, inp) = b.recv_segments(inp).await;
                got += r.unwrap().len;
            }
            bufs.set((out, inp));
        }
    });
    assert_eq!(n, 0, "segmented UDP allocated {n} times");
}

#[test]
fn many_concurrent_tasks_do_not_allocate() {
    let rt = Runtime::new().unwrap();
    let n = measure(&rt, || async {
        // Fixed-size array of handles so the test itself does not allocate.
        let mut handles: [Option<kinetio::JoinHandle<u32>>; 256] = std::array::from_fn(|_| None);
        for round in 0..20u32 {
            for (i, h) in handles.iter_mut().enumerate() {
                *h = Some(spawn(async move {
                    kinetio::yield_now().await;
                    round + i as u32
                }));
            }
            for h in handles.iter_mut() {
                h.take().unwrap().await.unwrap();
            }
        }
    });
    assert_eq!(n, 0, "concurrent spawn allocated {n} times");
}

#[test]
fn wakers_and_yield_do_not_allocate() {
    let rt = Runtime::new().unwrap();
    let n = measure(&rt, || async {
        for _ in 0..10_000 {
            kinetio::yield_now().await;
        }
    });
    assert_eq!(n, 0, "yield allocated {n} times");
}

#[test]
fn timers_do_not_allocate() {
    let rt = Runtime::new().unwrap();
    let n = measure(&rt, || async {
        for _ in 0..200 {
            kinetio::time::sleep(Duration::from_micros(50)).await;
        }
        // Cancelled timers too.
        for _ in 0..200 {
            let r = kinetio::time::timeout(Duration::from_secs(5), async { 1 }).await;
            assert_eq!(r, Ok(1));
        }
    });
    assert_eq!(n, 0, "timers allocated {n} times");
}

#[test]
fn tcp_round_trips_do_not_allocate() {
    let rt = Runtime::new().unwrap();
    let (server, client) = rt.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let c = spawn(async move { TcpStream::connect(addr).await.unwrap() });
        let (s, _) = listener.accept().await.unwrap();
        (s, c.await.unwrap())
    });
    client.set_nodelay(true).unwrap();
    let server = std::rc::Rc::new(server);
    let client = std::rc::Rc::new(client);
    let bufs = std::cell::RefCell::new(Some((
        Vec::with_capacity(64),
        Vec::with_capacity(64),
        Vec::with_capacity(64),
    )));
    let n = measure(&rt, || {
        let server = server.clone();
        let client = client.clone();
        let (mut sbuf, mut out, mut inb) = bufs.borrow_mut().take().unwrap();
        let bufs = &bufs;
        async move {
            let echo = spawn(async move {
                for _ in 0..1000 {
                    sbuf.clear();
                    let (r, b) = server.read(sbuf).await;
                    assert!(r.unwrap() > 0);
                    let (r, b) = server.write_all(b).await;
                    r.unwrap();
                    sbuf = b;
                }
                sbuf
            });
            for i in 0..1000u32 {
                out.clear();
                out.extend_from_slice(&i.to_le_bytes());
                let (r, o) = client.write_all(out).await;
                r.unwrap();
                out = o;
                inb.clear();
                while inb.len() < 4 {
                    let (r, b) = client.read(inb).await;
                    assert!(r.unwrap() > 0);
                    inb = b;
                }
                assert_eq!(&inb[..], &i.to_le_bytes());
            }
            let sbuf = echo.await.unwrap();
            *bufs.borrow_mut() = Some((sbuf, out, inb));
        }
    });
    assert_eq!(n, 0, "TCP echo allocated {n} times");
}

/// The receive path a server uses: one multishot receive into the core's
/// buffer pool for the life of the connection, and a reply with
/// `write_all` per request. Arming the stream may allocate once per slot;
/// the requests after that must not.
#[test]
fn recv_stream_round_trips_do_not_allocate() {
    const WARM: u32 = 200;
    const COUNTED: u32 = 1000;
    let rt = kinetio::Builder::new()
        .buffer_ring(64, 4096)
        .build()
        .unwrap();
    let n = rt.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let c = spawn(async move { TcpStream::connect(addr).await.unwrap() });
        let (server, _) = listener.accept().await.unwrap();
        let client = c.await.unwrap();
        client.set_nodelay(true).unwrap();
        server.set_nodelay(true).unwrap();
        let echo = spawn(async move {
            let mut rx = server.recv_stream().unwrap();
            let mut sbuf = Vec::with_capacity(64);
            let mut got = 0;
            while got < 4 * (WARM + COUNTED) as usize {
                let data = rx.next().await.unwrap().unwrap();
                got += data.len();
                sbuf.clear();
                sbuf.extend_from_slice(&data);
                drop(data);
                let (r, b) = server.write_all(sbuf).await;
                r.unwrap();
                sbuf = b;
            }
        });
        let mut out = Vec::with_capacity(64);
        let mut inb = Vec::with_capacity(64);
        let mut before = 0;
        for i in 0..WARM + COUNTED {
            if i == WARM {
                before = allocs();
            }
            out.clear();
            out.extend_from_slice(&i.to_le_bytes());
            let (r, o) = client.write_all(out).await;
            r.unwrap();
            out = o;
            inb.clear();
            while inb.len() < 4 {
                let (r, b) = client.read(inb).await;
                assert!(r.unwrap() > 0);
                inb = b;
            }
            assert_eq!(&inb[..], &i.to_le_bytes());
        }
        let n = allocs() - before;
        echo.await.unwrap();
        n
    });
    assert_eq!(n, 0, "receive-stream echo allocated {n} times");
}

#[test]
fn counter_sees_allocations() {
    let before = allocs();
    let b = std::hint::black_box(Box::new(7u64));
    drop(b);
    assert!(allocs() > before, "the counting allocator is not counting");
}

#[test]
// Only this task ever borrows the receiver.
#[allow(clippy::await_holding_refcell_ref)]
fn channels_do_not_allocate_per_message() {
    let rt = Runtime::new().unwrap();
    // The mpsc ring is allocated once, outside the counted runs.
    let (tx, rx) = kinetio::sync::mpsc::channel::<u64>(64);
    let rx = std::rc::Rc::new(std::cell::RefCell::new(rx));
    let n = measure(&rt, || {
        let tx = tx.clone();
        let rx = rx.clone();
        async move {
            let producer = spawn(async move {
                for i in 0..10_000u64 {
                    tx.send(i).await.unwrap();
                }
            });
            let mut rx = rx.borrow_mut();
            for i in 0..10_000u64 {
                assert_eq!(rx.recv().await, Some(i));
            }
            producer.await.unwrap();
            for i in 0..1_000u64 {
                let (otx, orx) = kinetio::sync::oneshot::channel();
                spawn(async move {
                    let _ = otx.send(i);
                });
                assert_eq!(orx.await, Ok(i));
            }
        }
    });
    assert_eq!(n, 0, "channels allocated {n} times");
}

/// Reads given up on: the buffer moves into the operation's slot until the
/// kernel lets go of it. The read's own `Vec` is the only allocation.
#[test]
fn abandoned_reads_allocate_only_their_buffer() {
    const N: u64 = 1000;
    let rt = Runtime::new().unwrap();
    let (server, _client) = rt.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let c = spawn(async move { TcpStream::connect(addr).await.unwrap() });
        let (s, _) = listener.accept().await.unwrap();
        (std::rc::Rc::new(s), c.await.unwrap())
    });
    let n = measure(&rt, || {
        let server = server.clone();
        async move {
            for _ in 0..N {
                let read = kinetio::time::timeout(
                    Duration::from_micros(1),
                    server.read(Vec::with_capacity(64)),
                );
                assert!(read.await.is_err());
            }
        }
    });
    assert_eq!(n, N, "abandoned reads allocated {n} times");
}

/// Have enough threads in the pool for all tests that use it. It belongs to
/// the whole process, so a test's call can find every thread taken by the
/// calls of another test. It then starts one, and that allocates.
fn staff_the_pool() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    const THREADS: usize = 16;
    // Whoever comes second waits until the first is done.
    ONCE.call_once(|| {
        let all_running = std::sync::Arc::new(std::sync::Barrier::new(THREADS));
        let calls: Vec<_> = (0..THREADS)
            .map(|_| {
                let b = all_running.clone();
                kinetio::spawn_blocking(move || b.wait().is_leader())
            })
            .collect();
        Runtime::new().unwrap().block_on(async {
            for c in calls {
                c.await;
            }
        });
    });
}

#[test]
fn spawn_blocking_does_not_allocate() {
    staff_the_pool();
    let rt = Runtime::new().unwrap();
    let n = measure(&rt, || async {
        for i in 0..1000u64 {
            assert_eq!(kinetio::spawn_blocking(move || i + 1).await, i + 1);
        }
    });
    assert_eq!(n, 0, "spawn_blocking allocated {n} times");
}

#[test]
fn waiting_on_local_sync_does_not_allocate() {
    use kinetio::sync::{Notify, Semaphore};
    let rt = Runtime::new().unwrap();
    let (sem, notify) = (Semaphore::new(1), Notify::new());
    let n = measure(&rt, || {
        let (sem, notify) = (sem.clone(), notify.clone());
        async move {
            for i in 0..1000 {
                let held = sem.acquire().await.unwrap();
                let (s, n) = (sem.clone(), notify.clone());
                let waiter = spawn(async move {
                    drop(s.acquire().await.unwrap());
                    n.notified().await;
                });
                kinetio::yield_now().await;
                drop(held);
                kinetio::yield_now().await;
                if i % 2 == 0 {
                    notify.notify_waiters();
                } else {
                    notify.notify_one();
                }
                waiter.await.unwrap();
            }
        }
    });
    assert_eq!(n, 0, "waiting allocated {n} times");
}

/// Tasks that watch a long-lived token and finish without it: the token
/// must let go of each one, or its memory is never used again.
#[test]
fn watching_a_token_does_not_allocate() {
    use kinetio::sync::CancellationToken;
    let rt = Runtime::new().unwrap();
    let shutdown = CancellationToken::new();
    let n = measure(&rt, || {
        let shutdown = shutdown.clone();
        async move {
            for _ in 0..1000 {
                let token = shutdown.clone();
                let connection = spawn(async move {
                    kinetio::select! {
                        _ = token.cancelled() => false,
                        _ = kinetio::yield_now() => true,
                    }
                });
                assert!(connection.await.unwrap());
            }
        }
    });
    assert_eq!(n, 0, "watching a token allocated {n} times");
}

/// A group of helpers for each request: the set, its tasks and what tells it
/// which one finished all come from recycled memory.
#[test]
fn a_join_set_does_not_allocate() {
    let rt = Runtime::new().unwrap();
    let n = measure(&rt, || async {
        for _ in 0..1000 {
            let mut set = kinetio::JoinSet::new();
            for i in 0..8 {
                set.spawn(async move { i });
            }
            let mut sum = 0;
            while let Some(r) = set.join_next().await {
                sum += r.unwrap();
            }
            assert_eq!(sum, 28);
        }
    });
    assert_eq!(n, 0, "join sets allocated {n} times");
}

/// Storing a file the safe way: a temporary file, flushed and renamed. Off
/// Linux, and with epoll, the pool does it.
#[cfg(unix)]
#[test]
fn replacing_a_file_does_not_allocate() {
    use kinetio::fs::{self, File};
    staff_the_pool();
    let dir = std::env::temp_dir().join(format!("kinetio-alloc-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let (temp, path) = (dir.join("temp"), dir.join("file"));
    let rt = Runtime::new().unwrap();
    let buf = Cell::new(vec![7u8; 4096]);
    let n = measure(&rt, || async {
        for _ in 0..20 {
            let file = File::create(&temp).await.unwrap();
            let (r, back) = file.write_all_at(buf.take(), 0).await;
            r.unwrap();
            buf.set(back);
            file.sync_data().await.unwrap();
            drop(file);
            fs::rename(&temp, &path).await.unwrap();
            fs::sync_dir(&dir).await.unwrap();
            // Elsewhere this hands a copy of the path to the pool.
            #[cfg(target_os = "linux")]
            assert_eq!(fs::metadata(&path).await.unwrap().len(), 4096);
            fs::remove_file(&path).await.unwrap();
        }
    });
    assert_eq!(n, 0, "replacing a file allocated {n} times");
    let _ = std::fs::remove_dir_all(dir);
}

/// Waiting for a file to change, over and over.
#[cfg(target_os = "linux")]
#[test]
fn watching_a_file_does_not_allocate() {
    use kinetio::fs::{Changes, Watcher};
    use std::io::Write;
    let path = std::env::temp_dir().join(format!("kinetio-alloc-watch-{}", std::process::id()));
    let mut file = std::fs::File::create(&path).unwrap();
    let rt = Runtime::new().unwrap();
    let watcher = Cell::new(rt.block_on(async {
        let mut w = Watcher::new().unwrap();
        w.add(&path, Changes::MODIFIED).unwrap();
        Some(w)
    }));
    let file = std::cell::RefCell::new(&mut file);
    let n = measure(&rt, || async {
        let mut w = watcher.take().unwrap();
        for _ in 0..100 {
            // The wait first, so that it goes through the driver.
            let wait = async { w.next().await.unwrap().what() };
            let write = async {
                kinetio::yield_now().await;
                file.borrow_mut().write_all(b"x").unwrap();
            };
            let (what, ()) = kinetio::future::join(wait, write).await;
            assert_eq!(what, Changes::MODIFIED);
        }
        watcher.set(Some(w));
    });
    assert_eq!(n, 0, "100 changes allocated {n} times");
    rt.block_on(async { drop(watcher.take()) });
    let _ = std::fs::remove_file(path);
}
