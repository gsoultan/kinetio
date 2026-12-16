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
