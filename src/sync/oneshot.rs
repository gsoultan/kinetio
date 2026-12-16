//! A channel for sending one value.
//!
//! ```
//! # kinetio::block_on(async {
//! let (tx, rx) = kinetio::sync::oneshot::channel();
//! kinetio::spawn(async move { tx.send(42).unwrap() });
//! assert_eq!(rx.await, Ok(42));
//! # });
//! ```

use std::alloc::Layout;
use std::cell::UnsafeCell;
use std::fmt;
use std::future::Future;
use std::mem::MaybeUninit;
use std::pin::Pin;
use std::ptr::{self, NonNull};
use std::sync::atomic::{AtomicUsize, Ordering::*};
use std::task::{Context, Poll};

use crate::atomic_waker::AtomicWaker;

/// The value is stored.
const VALUE: usize = 1;
/// The sender is done touching the block (after sending or without
/// sending). Set last, so the receiver frees the block only once the sender
/// cannot use it any more.
const TX_GONE: usize = 2;
/// The receiver is gone.
const RX_GONE: usize = 4;
/// The sender was dropped without sending: no value will come. Set before
/// the sender wakes the receiver, while the sender still uses the block.
const CLOSED: usize = 8;

struct Inner<T> {
    state: AtomicUsize,
    value: UnsafeCell<MaybeUninit<T>>,
    waker: AtomicWaker,
}

/// Create a oneshot channel. Uses one block from the task-memory recycler,
/// so after warmup it does not call the global allocator.
pub fn channel<T>() -> (Sender<T>, Receiver<T>) {
    let layout = Layout::new::<Inner<T>>();
    let p = crate::pool::allocate(layout) as *mut Inner<T>;
    // SAFETY: `allocate` returned a block of `Inner<T>`'s layout.
    unsafe {
        ptr::write(
            p,
            Inner {
                state: AtomicUsize::new(0),
                value: UnsafeCell::new(MaybeUninit::uninit()),
                waker: AtomicWaker::new(),
            },
        );
    }
    // SAFETY: `allocate` never returns null (it aborts through `handle_alloc_error`).
    let inner = unsafe { NonNull::new_unchecked(p) };
    (Sender { inner }, Receiver { inner })
}

/// Free the block once both ends are gone. Each end calls this exactly once,
/// after setting its `*_GONE` bit with the `prev` state that returned.
///
/// # Safety
/// `inner` must be the channel's block, `mine` the caller's `*_GONE` bit,
/// and `prev` the state the `fetch_or` that set it returned. The caller
/// must not touch the block afterwards.
unsafe fn release<T>(inner: NonNull<Inner<T>>, prev: usize, mine: usize) {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        let other = (TX_GONE | RX_GONE) & !mine;
        if prev & other == 0 {
            return;
        }
        let p = inner.as_ptr();
        if prev & VALUE != 0 {
            ptr::drop_in_place((*(*p).value.get()).as_mut_ptr());
        }
        ptr::drop_in_place(p);
        crate::pool::deallocate(p as *mut u8, Layout::new::<Inner<T>>());
    }
}

/// Sends the value. Can be moved to another thread.
pub struct Sender<T> {
    inner: NonNull<Inner<T>>,
}

// SAFETY: the value is moved in by the sender and out by the receiver, ordered by the `VALUE`
// bit (AcqRel), never shared; so `T: Send` is enough. `&Sender` only reads the atomic state.
unsafe impl<T: Send> Send for Sender<T> {}
// SAFETY: see `Send` above.
unsafe impl<T: Send> Sync for Sender<T> {}

impl<T> Sender<T> {
    /// Send `value`. Returns it back if the receiver is gone.
    pub fn send(self, value: T) -> Result<(), T> {
        // SAFETY: the block stays allocated until both ends have set their `*_GONE` bit, and
        // this end has not set its own yet.
        let inner = unsafe { self.inner.as_ref() };
        if inner.state.load(Acquire) & RX_GONE != 0 {
            return Err(value);
        }
        // SAFETY: `RX_GONE` is clear and `VALUE` is not yet set, so the receiver does not read
        // the value cell; only this sender writes it.
        unsafe { (*inner.value.get()).write(value) };
        let prev = inner.state.fetch_or(VALUE, AcqRel);
        let ptr = self.inner;
        std::mem::forget(self);
        if prev & RX_GONE != 0 {
            // The receiver left while we wrote: take the value back. It is
            // gone, so nothing else touches the block.
            // SAFETY: `RX_GONE` was set, so the receiver is gone and will not touch the block
            // again; we still hold it (no `TX_GONE`), and the value we wrote is initialised.
            unsafe {
                let v = (*inner.value.get()).assume_init_read();
                inner.state.fetch_and(!VALUE, Relaxed);
                let prev = inner.state.fetch_or(TX_GONE, AcqRel);
                release(ptr, prev, TX_GONE);
                return Err(v);
            }
        }
        // Wake first: until TX_GONE is set the receiver will not free the
        // block, even if it takes the value and is dropped meanwhile.
        inner.waker.wake();
        let prev = inner.state.fetch_or(TX_GONE, AcqRel);
        // SAFETY: `TX_GONE` is now set, as `release` requires, and `prev` is the state it
        // returned.
        unsafe { release(ptr, prev, TX_GONE) };
        Ok(())
    }

    /// Whether the receiver is gone.
    pub fn is_closed(&self) -> bool {
        // SAFETY: the block stays allocated until both ends have set their `*_GONE` bit, and
        // this end has not set its own yet.
        unsafe { self.inner.as_ref() }.state.load(Acquire) & RX_GONE != 0
    }
}

impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        // SAFETY: the block stays allocated until both ends have set their `*_GONE` bit, and
        // this end has not set its own yet.
        let inner = unsafe { self.inner.as_ref() };
        let prev = inner.state.fetch_or(CLOSED, AcqRel);
        if prev & RX_GONE == 0 {
            inner.waker.wake();
        }
        // Only now may the receiver free the block.
        let prev = inner.state.fetch_or(TX_GONE, AcqRel);
        // SAFETY: `TX_GONE` is now set, as `release` requires, and `prev` is the state it
        // returned.
        unsafe { release(self.inner, prev, TX_GONE) };
    }
}

/// The sender was dropped without sending.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecvError;

impl fmt::Display for RecvError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("oneshot sender dropped without sending")
    }
}

impl std::error::Error for RecvError {}

/// Receives the value: await it.
pub struct Receiver<T> {
    inner: NonNull<Inner<T>>,
}

// SAFETY: as for `Sender`: the value only moves between threads.
unsafe impl<T: Send> Send for Receiver<T> {}
// SAFETY: `&Receiver` gives access to nothing.
unsafe impl<T: Send> Sync for Receiver<T> {}
impl<T> Unpin for Receiver<T> {}

impl<T> Receiver<T> {
    /// Take the value if it has arrived, without waiting.
    pub fn try_recv(&mut self) -> Result<Option<T>, RecvError> {
        // SAFETY: the block stays allocated until both ends have set their `*_GONE` bit, and
        // this end has not set its own yet.
        let inner = unsafe { self.inner.as_ref() };
        let state = inner.state.load(Acquire);
        if state & VALUE != 0 {
            inner.state.fetch_and(!VALUE, Relaxed);
            // SAFETY: `VALUE` was set (Acquire), so the sender's write is complete and visible;
            // clearing the bit first makes this the only read.
            return Ok(Some(unsafe { (*inner.value.get()).assume_init_read() }));
        }
        if state & CLOSED != 0 {
            return Err(RecvError);
        }
        Ok(None)
    }
}

impl<T> Future for Receiver<T> {
    type Output = Result<T, RecvError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if let Some(v) = self.try_recv()? {
            return Poll::Ready(Ok(v));
        }
        // SAFETY: the block stays allocated until both ends have set their `*_GONE` bit, and
        // this end has not set its own yet.
        unsafe { self.inner.as_ref() }.waker.register(cx.waker());
        match self.try_recv()? {
            Some(v) => Poll::Ready(Ok(v)),
            None => Poll::Pending,
        }
    }
}

impl<T> Drop for Receiver<T> {
    fn drop(&mut self) {
        // SAFETY: the block stays allocated until both ends have set their `*_GONE` bit, and
        // this end has not set its own yet.
        let inner = unsafe { self.inner.as_ref() };
        let prev = inner.state.fetch_or(RX_GONE, AcqRel);
        // SAFETY: `RX_GONE` is now set, as `release` requires, and `prev` is the state it
        // returned.
        unsafe { release(self.inner, prev, RX_GONE) };
    }
}

impl<T> fmt::Debug for Sender<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("oneshot::Sender").finish_non_exhaustive()
    }
}

impl<T> fmt::Debug for Receiver<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("oneshot::Receiver").finish_non_exhaustive()
    }
}
