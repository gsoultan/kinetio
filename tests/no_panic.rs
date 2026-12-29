//! Misuse and failure paths: none of them may panic.

mod common;

use std::future::Future;
use std::pin::pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, RawWaker, RawWakerVTable, Waker};
use std::time::Duration;

use kinetio::net::{TcpListener, TcpStream};
use kinetio::{Builder, JoinError, Runtime};

fn noop_waker() -> Waker {
    fn clone(_: *const ()) -> RawWaker {
        RawWaker::new(std::ptr::null(), &VTABLE)
    }
    fn noop(_: *const ()) {}
    static VTABLE: RawWakerVTable = RawWakerVTable::new(clone, noop, noop, noop);
    // SAFETY: the vtable's functions ignore the data pointer.
    unsafe { Waker::from_raw(RawWaker::new(std::ptr::null(), &VTABLE)) }
}

/// Poll `fut` once on this thread, outside any runtime.
fn poll_once<F: Future>(fut: F) -> Poll<F::Output> {
    let waker = noop_waker();
    let mut cx = Context::from_waker(&waker);
    pin!(fut).poll(&mut cx)
}

#[test]
fn spawn_outside_a_runtime_is_rejected() {
    let h = kinetio::spawn(async { 1 });
    assert!(h.is_finished());
    // The handle can be awaited anywhere, even on a runtime made later.
    let r = kinetio::block_on(h);
    assert!(matches!(r, Err(JoinError::Rejected(_))), "{r:?}");

    let h = kinetio::spawn_on(0, || async { 1 });
    assert!(matches!(
        poll_once(h),
        Poll::Ready(Err(JoinError::Rejected(_)))
    ));
    let h = kinetio::spawn_balanced(|| async { 1 });
    assert!(matches!(
        poll_once(h),
        Poll::Ready(Err(JoinError::Rejected(_)))
    ));
}

#[test]
fn spawn_on_a_missing_core_is_rejected() {
    let r = kinetio::block_on(async { kinetio::spawn_on(7, || async { 1 }).await });
    assert!(matches!(r, Err(JoinError::Rejected(_))), "{r:?}");
}

#[test]
fn queries_outside_a_runtime_have_defaults() {
    assert_eq!(kinetio::current_core(), 0);
    assert_eq!(kinetio::num_cores(), 0);
    let s = kinetio::stats();
    assert_eq!(s.driver, "none");
    assert_eq!(s.io_errors, 0);
}

#[test]
fn io_outside_a_runtime_fails_with_an_error() {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = l.local_addr().unwrap();
    match poll_once(TcpStream::connect(addr)) {
        Poll::Ready(Err(e)) => assert!(e.to_string().contains("kinetio runtime"), "{e}"),
        other => panic!("expected an error, got {:?}", other.map(|r| r.map(|_| ()))),
    }
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    assert!(matches!(poll_once(listener.accept()), Poll::Ready(Err(_))));
    let stream = TcpStream::from(std::net::TcpStream::connect(addr).unwrap());
    assert!(stream.recv_stream().is_err());
    let (res, buf) = match poll_once(stream.read(Vec::with_capacity(8))) {
        Poll::Ready(r) => r,
        Poll::Pending => panic!("read outside a runtime must not wait"),
    };
    assert!(res.is_err());
    assert_eq!(buf.capacity(), 8, "the buffer comes back");
}

#[test]
fn sleep_outside_a_runtime_does_not_panic() {
    let r = poll_once(kinetio::time::sleep(Duration::from_millis(1)));
    assert!(r.is_pending());
}

#[test]
fn nested_block_on_is_an_error() {
    let rt = Runtime::new().unwrap();
    let r = rt.block_on(async {
        let inner = kinetio::try_block_on(async { 1 });
        let other = Runtime::new().unwrap();
        let nested_other = other.try_block_on(async { 2 });
        (inner.is_err(), nested_other.is_err())
    });
    assert_eq!(r, (true, true));
    // The same runtime from inside itself.
    let r = rt.block_on(async { rt.try_block_on(async { 3 }).is_err() });
    assert!(r);
    // And the runtime still works afterwards.
    assert_eq!(rt.try_block_on(async { 4 }).unwrap(), 4);
}

#[test]
fn finished_futures_polled_again_stay_pending() {
    kinetio::block_on(async {
        let mut h = kinetio::spawn(async { 5 });
        assert_eq!((&mut h).await.unwrap(), 5);
        let waker = noop_waker();
        let mut cx = Context::from_waker(&waker);
        assert!(std::pin::Pin::new(&mut h).poll(&mut cx).is_pending());

        let mut b = kinetio::spawn_blocking(|| 6);
        assert_eq!((&mut b).await, 6);
        assert!(std::pin::Pin::new(&mut b).poll(&mut cx).is_pending());
    });
}

#[test]
fn io_error_hook_and_stats_are_wired() {
    for (kind, _) in common::drivers() {
        let calls = Arc::new(AtomicUsize::new(0));
        let c = calls.clone();
        let rt = Builder::new()
            .driver(kind)
            .on_io_error(move |_, _| {
                c.fetch_add(1, Ordering::Relaxed);
            })
            .build()
            .unwrap();
        // A healthy runtime reports no errors.
        let s = rt.block_on(async {
            kinetio::time::sleep(Duration::from_millis(1)).await;
            kinetio::stats()
        });
        assert_eq!(s.io_errors, 0);
        assert_eq!(s.last_io_error, None);
        assert_eq!(calls.load(Ordering::Relaxed), 0);
    }
}

#[test]
fn endless_durations_do_not_overflow() {
    use kinetio::time::{interval, sleep, timeout};
    kinetio::block_on(async {
        // The usual way to say "no timeout".
        assert_eq!(timeout(Duration::MAX, async { 1 }).await, Ok(1));
        let waited = timeout(Duration::from_millis(5), sleep(Duration::MAX)).await;
        assert!(waited.is_err());
        let mut never = interval(Duration::MAX);
        let waited = timeout(Duration::from_millis(5), never.tick()).await;
        assert!(waited.is_err());
    });
}

#[test]
fn an_interval_of_zero_ticks_without_starving_others() {
    use kinetio::time::interval;
    kinetio::block_on(async {
        let ran = std::rc::Rc::new(std::cell::Cell::new(false));
        let other = ran.clone();
        kinetio::spawn(async move { other.set(true) });
        let mut ticks = interval(Duration::ZERO);
        for _ in 0..3 {
            ticks.tick().await;
        }
        assert!(ran.get());
    });
}

#[test]
fn a_channel_without_room_gets_the_smallest_ring() {
    let (tx, mut rx) = kinetio::sync::mpsc::channel(0);
    tx.try_send(1).unwrap();
    assert_eq!(rx.try_recv(), Ok(Some(1)));
}

#[test]
fn impossible_buffer_pools_are_errors() {
    for (count, size) in [(0, 4096), (16, 0), (usize::MAX, 4096), (1 << 40, 1 << 40)] {
        for (kind, name) in common::drivers() {
            let fixed = Builder::new()
                .driver(kind)
                .fixed_buffers(count, size)
                .require_fixed_buffers(true)
                .build();
            assert!(fixed.is_err(), "{name}: {count} fixed buffers of {size}");
            let ring = Builder::new().driver(kind).buffer_ring(count, size).build();
            assert!(ring.is_err(), "{name}: {count} ring buffers of {size}");
        }
    }
}

/// Panics when dropped, unless a panic is already under way.
struct Bomb;

impl Drop for Bomb {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            panic!("bomb");
        }
    }
}

/// An `async` block drops its variables inside its last poll. Other futures
/// keep them until the task lets go of the future, and a panic there must
/// not take the core down either.
#[test]
fn a_destructor_that_panics_stays_in_its_task() {
    let out = std::panic::catch_unwind(|| {
        kinetio::block_on(async {
            let (bomb, second) = (Bomb, Bomb);
            let finished = kinetio::spawn(std::future::poll_fn(move |_| {
                let _held = &bomb;
                Poll::Ready(1)
            }));
            assert_eq!(finished.await.unwrap(), 1);
            let panicked = kinetio::spawn(std::future::poll_fn(move |_| -> Poll<()> {
                let _held = &second;
                panic!("poll");
            }));
            assert!(panicked.await.unwrap_err().is_panic());
            kinetio::spawn(async { 2 }).await.unwrap()
        })
    });
    assert_eq!(out.ok(), Some(2), "the runtime went down with a task");
}

/// A panic value may have a destructor that panics too.
#[test]
fn a_panic_value_that_panics_is_contained() {
    let out = std::panic::catch_unwind(|| {
        kinetio::block_on(async {
            let h = kinetio::spawn(async { std::panic::panic_any(Bomb) });
            kinetio::yield_now().await;
            assert!(h.is_finished());
            drop(h);
            kinetio::spawn(async { 3 }).await.unwrap()
        })
    });
    assert_eq!(out.ok(), Some(3), "the runtime went down with a task");
}

/// Poll `f` once from inside `rt` and expect it to wait.
fn start<F: Future>(rt: &Runtime, f: &mut std::pin::Pin<Box<F>>) {
    rt.block_on(std::future::poll_fn(|cx| {
        assert!(f.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    }));
}

/// A sleep is just a deadline: the runtime that polls it sees to it, and the
/// one it was on before forgets it. Neither may confuse it with a timer of
/// its own.
#[test]
fn a_sleep_goes_on_on_the_runtime_that_polls_it() {
    use kinetio::time::{sleep, timeout};
    let (one, two) = (Runtime::new().unwrap(), Runtime::new().unwrap());
    let mut moved = Box::pin(sleep(Duration::from_millis(5)));
    start(&one, &mut moved);
    assert_eq!(one.stats().timers, 1);
    two.block_on(async {
        let own = kinetio::spawn(sleep(Duration::from_millis(20)));
        kinetio::yield_now().await;
        let r = timeout(Duration::from_secs(2), moved.as_mut()).await;
        assert!(r.is_ok(), "the sleep never ended");
        let r = timeout(Duration::from_secs(2), own).await;
        assert!(r.is_ok(), "the runtime's own timer was lost");
    });
    assert_eq!((one.stats().timers, two.stats().timers), (0, 0));
}

#[test]
fn a_sleep_dropped_outside_the_runtime_gives_its_timer_back() {
    let rt = Runtime::new().unwrap();
    let mut long = Box::pin(kinetio::time::sleep(Duration::from_secs(3600)));
    start(&rt, &mut long);
    assert_eq!(rt.stats().timers, 1);
    drop(long);
    assert_eq!(rt.stats().timers, 0);
}

/// A connected pair on `rt`.
fn connect(rt: &Runtime) -> (TcpStream, TcpStream) {
    rt.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let c = kinetio::spawn(async move { TcpStream::connect(addr).await.unwrap() });
        let (s, _) = listener.accept().await.unwrap();
        (s, c.await.unwrap())
    })
}

/// An I/O operation stays with its runtime: the kernel may still write into
/// its buffer, so another runtime must not hand that back.
#[test]
fn an_operation_polled_on_another_runtime_stays_pending() {
    for (kind, name) in common::drivers() {
        let build = || Builder::new().driver(kind).build().unwrap();
        let (one, two) = (build(), build());
        let (server, client) = connect(&one);
        let mut read = Box::pin(server.read(Vec::with_capacity(8)));
        start(&one, &mut read);
        start(&two, &mut read);
        one.block_on(async {
            let (r, _) = client.write_all(b"home".to_vec()).await;
            r.unwrap();
            let r = kinetio::time::timeout(Duration::from_secs(2), read).await;
            let (r, buf) = r.unwrap_or_else(|_| panic!("{name}: never finished at home"));
            assert_eq!((r.unwrap(), &buf[..]), (4, &b"home"[..]), "{name}");
        });
    }
}

/// A buffer that counts how many of its kind there are.
struct Counted(Vec<u8>, Arc<AtomicUsize>);

impl Counted {
    fn new(alive: &Arc<AtomicUsize>) -> Counted {
        alive.fetch_add(1, Ordering::Relaxed);
        Counted(Vec::with_capacity(8), alive.clone())
    }
}

impl Drop for Counted {
    fn drop(&mut self) {
        self.1.fetch_sub(1, Ordering::Relaxed);
    }
}

// SAFETY: the bytes are in the `Vec`'s heap block, which does not move with
// the value, and `set_init` is passed on as is.
unsafe impl kinetio::buf::IoBuf for Counted {
    fn stable_ptr(&self) -> *const u8 {
        self.0.as_ptr()
    }
    fn bytes_init(&self) -> usize {
        self.0.len()
    }
    fn bytes_total(&self) -> usize {
        self.0.capacity()
    }
}

// SAFETY: as above.
unsafe impl kinetio::buf::IoBufMut for Counted {
    fn stable_mut_ptr(&mut self) -> *mut u8 {
        self.0.as_mut_ptr()
    }
    unsafe fn set_init(&mut self, n: usize) {
        self.0.set_len(n)
    }
}

/// Dropped outside of its runtime, an operation ends there all the same and
/// its buffer is not lost.
#[test]
fn an_operation_dropped_outside_its_runtime_is_cancelled() {
    for (kind, name) in common::drivers() {
        let rt = Builder::new().driver(kind).build().unwrap();
        let (server, _client) = connect(&rt);
        let alive = Arc::new(AtomicUsize::new(0));
        let mut read = Box::pin(server.read(Counted::new(&alive)));
        start(&rt, &mut read);
        drop(read);
        rt.block_on(kinetio::time::sleep(Duration::from_millis(5)));
        assert_eq!(rt.stats().io_in_flight, 0, "{name}");
        assert_eq!(alive.load(Ordering::Relaxed), 0, "{name}: buffer leaked");
    }
}

/// Dropped while another runtime of its thread is at work, an operation is
/// cancelled where it was started. The other runtime has one of its own with
/// the same number, which goes on.
#[test]
fn an_operation_dropped_on_another_runtime_is_cancelled_at_home() {
    for (kind, name) in common::drivers() {
        let build = || Builder::new().driver(kind).build().unwrap();
        let (one, two) = (build(), build());
        let ((server, client), (other_server, other_client)) = (connect(&one), connect(&two));
        let alive = Arc::new(AtomicUsize::new(0));
        let mut read = Box::pin(server.read(Counted::new(&alive)));
        start(&one, &mut read);
        let mut other = Box::pin(other_server.read(Counted::new(&alive)));
        start(&two, &mut other);

        two.block_on(async {
            drop(read);
            let (r, _) = other_client.write_all(b"other".to_vec()).await;
            r.unwrap();
            let r = kinetio::time::timeout(Duration::from_secs(2), other).await;
            let (r, _) = r.unwrap_or_else(|_| panic!("{name}: the wrong one was cancelled"));
            assert_eq!(r.unwrap(), 5, "{name}");
        });
        one.block_on(kinetio::time::sleep(Duration::from_millis(5)));
        assert_eq!(one.stats().io_in_flight, 0, "{name}");
        assert_eq!(alive.load(Ordering::Relaxed), 0, "{name}: buffer leaked");
        drop(client);
    }
}

/// An operation that outlives its runtime has failed, and says so to whoever
/// still waits for it. Its buffer comes back.
#[test]
fn an_operation_ends_with_its_runtime() {
    for (kind, name) in common::drivers() {
        let alive = Arc::new(AtomicUsize::new(0));
        for poll_again in [true, false] {
            let rt = Builder::new().driver(kind).build().unwrap();
            let (server, _client) = connect(&rt);
            let mut read = Box::pin(server.read(Counted::new(&alive)));
            start(&rt, &mut read);
            drop(rt);
            if poll_again {
                let r = kinetio::block_on(kinetio::time::timeout(Duration::from_secs(2), read));
                let (r, _buffer) = r.unwrap_or_else(|_| panic!("{name}: waits for ever"));
                assert!(r.is_err(), "{name}");
            } else {
                drop(read);
            }
            assert_eq!(alive.load(Ordering::Relaxed), 0, "{name}: buffer leaked");
        }
    }
}

/// A buffer whose destructor uses the runtime.
struct Nosy(Vec<u8>);

impl Drop for Nosy {
    fn drop(&mut self) {
        // Any use of the driver will do.
        assert_ne!(kinetio::stats().driver, "");
        kinetio::spawn(async {});
    }
}

// SAFETY: the bytes are in the `Vec`'s heap block, which does not move with
// the value, and `set_init` is passed on as is.
unsafe impl kinetio::buf::IoBuf for Nosy {
    fn stable_ptr(&self) -> *const u8 {
        self.0.as_ptr()
    }
    fn bytes_init(&self) -> usize {
        self.0.len()
    }
    fn bytes_total(&self) -> usize {
        self.0.capacity()
    }
}

// SAFETY: as above.
unsafe impl kinetio::buf::IoBufMut for Nosy {
    fn stable_mut_ptr(&mut self) -> *mut u8 {
        self.0.as_mut_ptr()
    }
    unsafe fn set_init(&mut self, n: usize) {
        self.0.set_len(n)
    }
}

/// Buffers of abandoned reads are dropped by the runtime, at a point where
/// their destructors can use it.
#[test]
fn a_buffers_destructor_may_use_the_runtime() {
    for (kind, name) in common::drivers() {
        let rt = Builder::new().driver(kind).build().unwrap();
        let out = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            rt.block_on(async {
                let listener = TcpListener::bind("127.0.0.1:0").unwrap();
                let addr = listener.local_addr().unwrap();
                let c = kinetio::spawn(async move { TcpStream::connect(addr).await.unwrap() });
                let (s, _) = listener.accept().await.unwrap();
                let client = c.await.unwrap();
                for complete_first in [false, true] {
                    let mut read = Box::pin(s.read(Nosy(Vec::with_capacity(8))));
                    std::future::poll_fn(|cx| {
                        assert!(read.as_mut().poll(cx).is_pending());
                        Poll::Ready(())
                    })
                    .await;
                    if complete_first {
                        let (r, _) = client.write_all(b"x".to_vec()).await;
                        r.unwrap();
                        kinetio::time::sleep(Duration::from_millis(10)).await;
                    }
                    drop(read);
                    kinetio::time::sleep(Duration::from_millis(10)).await;
                }
            });
        }));
        assert!(out.is_ok(), "{name}");
        assert_eq!(rt.stats().io_in_flight, 0, "{name}");
    }
}

/// A waker with a bug: waking panics.
struct Broken(AtomicUsize);

impl std::task::Wake for Broken {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
        panic!("broken waker");
    }
}

/// Poll `f` once and leave a broken waker with it.
fn poll_broken<F: Future>(broken: &Arc<Broken>, f: std::pin::Pin<&mut F>) {
    let waker = Waker::from(broken.clone());
    assert!(f.poll(&mut Context::from_waker(&waker)).is_pending());
}

/// Whoever waits with a broken waker is not woken, but everybody else is:
/// the timers due at the same time, the other operations that completed, the
/// other waiters of the same `Notify`.
#[test]
fn a_waker_that_panics_harms_nobody_else() {
    use kinetio::sync::Notify;
    use kinetio::time::{sleep, timeout};
    for (kind, name) in common::drivers() {
        let rt = Builder::new().driver(kind).build().unwrap();
        let broken = Arc::new(Broken(AtomicUsize::new(0)));
        let out = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            rt.block_on(async {
                // Timers.
                let due = std::time::Instant::now() + Duration::from_millis(5);
                let mut first = Box::pin(kinetio::time::sleep_until(due));
                let mut last = Box::pin(kinetio::time::sleep_until(due));
                poll_broken(&broken, first.as_mut());
                let good: Vec<_> = (0..3)
                    .map(|_| kinetio::spawn(kinetio::time::sleep_until(due)))
                    .collect();
                kinetio::yield_now().await;
                poll_broken(&broken, last.as_mut());
                for task in good {
                    let r = timeout(Duration::from_secs(2), task).await;
                    assert!(r.is_ok(), "{name}: a timer never fired");
                }
                assert_eq!(broken.0.load(Ordering::SeqCst), 2, "{name}");

                // Tasks.
                let mut task = kinetio::spawn(async { 1 });
                poll_broken(&broken, std::pin::Pin::new(&mut task));
                let other = kinetio::spawn(async { 2 });
                assert_eq!(other.await.unwrap(), 2);
                assert_eq!(broken.0.load(Ordering::SeqCst), 3, "{name}");
                assert_eq!(task.await.unwrap(), 1);

                // Waiters of the same event.
                let event = Notify::new();
                let mut first = Box::pin(event.notified());
                poll_broken(&broken, first.as_mut());
                let waiter = kinetio::spawn({
                    let event = event.clone();
                    async move { event.notified().await }
                });
                kinetio::yield_now().await;
                event.notify_waiters();
                let r = timeout(Duration::from_secs(2), waiter).await;
                assert!(r.is_ok(), "{name}: a waiter was not woken");

                // Closures on other threads. The pool goes on with its threads.
                let mut job =
                    kinetio::spawn_blocking(|| std::thread::sleep(Duration::from_millis(5)));
                poll_broken(&broken, std::pin::Pin::new(&mut job));
                let end = std::time::Instant::now() + Duration::from_secs(10);
                while broken.0.load(Ordering::SeqCst) < 5 && std::time::Instant::now() < end {
                    sleep(Duration::from_millis(1)).await;
                }
                job.await;
                assert_eq!(broken.0.load(Ordering::SeqCst), 5, "{name}");
            });
        }));
        assert!(out.is_ok(), "{name}: the runtime went down with a waker");
    }
}

/// A completion is handled once, also if the waker it goes to panics. If the
/// ring handed it out again, two reads would share a buffer.
#[test]
fn a_waker_that_panics_does_not_repeat_completions() {
    for (kind, name) in common::drivers() {
        for ring in [false, true] {
            let mut builder = Builder::new().driver(kind);
            if ring {
                builder = builder.buffer_ring(16, 1024);
            }
            let rt = builder.build().unwrap();
            let broken = Arc::new(Broken(AtomicUsize::new(0)));
            let (server, client) = connect(&rt);
            let (one, two) = connect(&rt);
            // Whatever happens to one call, the runtime may be used again.
            let calm = |f: &mut dyn FnMut()| {
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f));
            };
            let mut stream = ring.then(|| {
                let enter = rt.block_on(async { server.recv_stream() });
                enter.unwrap()
            });
            for round in 0..if cfg!(miri) { 2 } else { 20 } {
                let mut read = None;
                calm(&mut || {
                    rt.block_on(async {
                        if let Some(stream) = &mut stream {
                            let next = std::pin::pin!(stream.next());
                            poll_broken(&broken, next);
                        } else {
                            let mut r = Box::pin(server.read(Vec::with_capacity(64)));
                            poll_broken(&broken, r.as_mut());
                            read = Some(r);
                        }
                        // Completes in the same pass.
                        let (r, _) = client.write_all(vec![round; 10]).await;
                        r.unwrap();
                        let (r, _) = two.write_all(vec![round; 10]).await;
                        r.unwrap();
                        kinetio::time::sleep(Duration::from_millis(2)).await;
                    });
                });
                rt.block_on(async {
                    let wait = Duration::from_secs(2);
                    let data = if let Some(stream) = &mut stream {
                        let r = kinetio::time::timeout(wait, stream.next()).await;
                        let data = r.expect("lost").unwrap().unwrap();
                        data.to_vec()
                    } else {
                        let read = read.take().expect("polled");
                        let (r, buf) = kinetio::time::timeout(wait, read).await.expect("lost");
                        r.unwrap();
                        buf
                    };
                    assert_eq!(data, [round; 10], "{name}, ring: {ring}");
                    let read = one.read(Vec::with_capacity(64));
                    let (r, buf) = kinetio::time::timeout(wait, read).await.expect("lost");
                    r.unwrap();
                    assert_eq!(buf, [round; 10], "{name}, ring: {ring}");
                });
            }
        }
    }
}

/// The waker of a `JoinHandle` may own the handle.
#[test]
fn a_waker_may_drop_the_handle_it_waits_with() {
    thread_local! {
        static HANDLE: std::cell::RefCell<Option<kinetio::JoinHandle<Vec<u8>>>> =
            const { std::cell::RefCell::new(None) };
    }
    struct Owner;
    impl std::task::Wake for Owner {
        fn wake(self: Arc<Self>) {
            HANDLE.with(|h| drop(h.take()));
        }
    }
    kinetio::block_on(async {
        for remote in [false, true] {
            // A task that is joined on its own thread, and one that may not be.
            let mut handle = match remote {
                false => kinetio::spawn(async { vec![1; 100] }),
                true => kinetio::spawn_on(0, || async { vec![1; 100] }),
            };
            let waker = Waker::from(Arc::new(Owner));
            let mut cx = Context::from_waker(&waker);
            assert!(std::pin::Pin::new(&mut handle).poll(&mut cx).is_pending());
            HANDLE.with(|h| *h.borrow_mut() = Some(handle));
            kinetio::yield_now().await;
            kinetio::yield_now().await;
            assert!(HANDLE.with(|h| h.borrow().is_none()));
        }
    });
}

#[cfg_attr(miri, ignore = "fills too much memory")]
#[test]
fn extreme_settings_are_not_fatal() {
    for (kind, name) in common::drivers() {
        let rt = Builder::new()
            .driver(kind)
            .entries(u32::MAX)
            .timer_capacity(usize::MAX)
            .spin(Duration::MAX)
            .build()
            .unwrap();
        let v = rt.block_on(async {
            kinetio::time::sleep(Duration::from_millis(1)).await;
            kinetio::spawn(async { 1 }).await.unwrap()
        });
        assert_eq!(v, 1, "{name}");
    }
    let cpus = Builder::new().workers(usize::MAX).core_cpus();
    assert!(!cpus.is_empty());
    // The kernel never writes this, but the function takes any text.
    let many = kinetio::topology::parse_cpu_list("3-1,0-18446744073709551615,5");
    assert_eq!(many.first(), Some(&0));
    let again = "0-60000,".repeat(100_000);
    assert!(kinetio::topology::parse_cpu_list(&again).len() < 1_000_000);
}
