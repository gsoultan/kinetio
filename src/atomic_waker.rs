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

    /// Take the waker, without atomics.
    ///
    /// # Safety
    /// No other thread may use `self` at the same time, here and in the two
    /// functions below.
    #[inline]
    pub(crate) unsafe fn take_unshared(&self) -> Option<Waker> {
        // SAFETY: the caller guarantees that nobody else touches the cell.
        unsafe { (*self.waker.get()).take() }
    }

    /// Put `w` in place of the waker that is returned.
    ///
    /// # Safety
    /// See [`take_unshared`](Self::take_unshared).
    #[inline]
    pub(crate) unsafe fn set_unshared(&self, w: Waker) -> Option<Waker> {
        // SAFETY: the caller guarantees that nobody else touches the cell.
        unsafe { (*self.waker.get()).replace(w) }
    }

    /// [`register`](Self::register) without atomics.
    ///
    /// # Safety
    /// See [`take_unshared`](Self::take_unshared).
    #[inline]
    pub(crate) unsafe fn register_unshared(&self, w: &Waker) {
        // SAFETY: the caller guarantees that nobody else touches the cell. No reference to it
        // is held while a waker is cloned or dropped, which may run other code.
        unsafe {
            if (*self.waker.get())
                .as_ref()
                .is_some_and(|old| old.will_wake(w))
            {
                return;
            }
            let new = w.clone();
            drop(self.set_unshared(new));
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
            crate::task::wake(w);
        }
    }
}
