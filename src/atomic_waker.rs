//! A waker slot that one thread can register into while another wakes it.

use std::cell::UnsafeCell;
use std::sync::atomic::{AtomicUsize, Ordering::*};
use std::task::Waker;

const WAITING: usize = 0;
const REGISTERING: usize = 0b01;
const WAKING: usize = 0b10;

pub(crate) struct AtomicWaker {
    state: AtomicUsize,
    waker: UnsafeCell<Option<Waker>>,
}

// SAFETY: the `UnsafeCell` is only accessed by the thread that won the `REGISTERING` or
// `WAKING` state, so access is never concurrent, and `Waker` is `Send + Sync`.
unsafe impl Send for AtomicWaker {}
// SAFETY: see `Send` above.
unsafe impl Sync for AtomicWaker {}

impl AtomicWaker {
    pub(crate) const fn new() -> Self {
        AtomicWaker {
            state: AtomicUsize::new(WAITING),
            waker: UnsafeCell::new(None),
        }
    }

    /// Register `w` to be woken by the next [`wake`](Self::wake). Only one
    /// thread may register at a time.
    pub(crate) fn register(&self, w: &Waker) {
        match self
            .state
            .compare_exchange(WAITING, REGISTERING, Acquire, Acquire)
            .unwrap_or_else(|x| x)
        {
            // SAFETY: we moved the state from `WAITING` to `REGISTERING`, so no other thread
            // touches the cell until we leave it.
            WAITING => unsafe {
                let slot = &mut *self.waker.get();
                match slot {
                    Some(old) if old.will_wake(w) => {}
                    _ => *slot = Some(w.clone()),
                }
                if self
                    .state
                    .compare_exchange(REGISTERING, WAITING, AcqRel, Acquire)
                    .is_err()
                {
                    // A wake arrived while we were registering.
                    let w = slot.take();
                    self.state.swap(WAITING, AcqRel);
                    if let Some(w) = w {
                        w.wake();
                    }
                }
            },
            WAKING => w.wake_by_ref(),
            _ => {}
        }
    }

    /// Take the registered waker, if any.
    pub(crate) fn take(&self) -> Option<Waker> {
        match self.state.fetch_or(WAKING, AcqRel) {
            WAITING => {
                // SAFETY: we moved the state from `WAITING` to `WAKING`, so no other thread
                // touches the cell until we clear it.
                let w = unsafe { (*self.waker.get()).take() };
                self.state.fetch_and(!WAKING, Release);
                w
            }
            _ => None,
        }
    }

    pub(crate) fn wake(&self) {
        if let Some(w) = self.take() {
            w.wake();
        }
    }
}
