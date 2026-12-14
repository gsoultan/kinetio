//! Provided buffers: a per-core pool of equal-sized buffers that the kernel
//! picks from when data arrives, instead of the caller lending one buffer
//! per read.
//!
//! With io_uring (Linux 5.19+) the pool is registered as a *provided buffer
//! ring*: a multishot receive stays armed and the kernel fills whichever
//! buffer is free. On the epoll backend, or where registration fails, the
//! same pool is handed out from a free list in user space, one receive at a
//! time. Either way a received [`RingBuf`] goes back to the pool when it is
//! dropped, and nothing is allocated per message.

use std::alloc::{self, Layout};
use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::ops::Deref;
use std::rc::Rc;
use std::sync::atomic::{AtomicU16, Ordering::Release};
use std::task::Waker;

use crate::sys::uring::io_uring_buf;

/// The buffer group id used for the core's pool.
pub(crate) const BGID: u16 = 0;

pub(crate) struct BufPool {
    mem: *mut u8,
    mem_layout: Layout,
    size: usize,
    /// Kernel-shared ring of free buffers (`None` in user-space mode).
    ring: Option<(*mut io_uring_buf, Layout)>,
    mask: u16,
    tail: Cell<u16>,
    /// User-space mode: free buffer ids.
    free: RefCell<Vec<u16>>,
    /// Receivers waiting for a buffer to come back, woken in order.
    waiters: RefCell<VecDeque<Waker>>,
}

impl BufPool {
    /// Allocate `count` buffers of `size` bytes. `register` gets the ring
    /// address and entry count; if it fails, the pool runs in user space.
    pub(crate) fn new(
        count: usize,
        size: usize,
        register: impl FnOnce(*mut u8, u32) -> std::io::Result<()>,
    ) -> std::io::Result<Rc<BufPool>> {
        if count == 0 || count > 32768 || size == 0 || size > u32::MAX as usize {
            return Err(std::io::ErrorKind::InvalidInput.into());
        }
        let mem_layout = Layout::from_size_align(count * size, 64)
            .map_err(|_| std::io::Error::from(std::io::ErrorKind::InvalidInput))?;
        let mem = unsafe { alloc::alloc(mem_layout) };
        if mem.is_null() {
            alloc::handle_alloc_error(mem_layout);
        }
        let entries = count.next_power_of_two();
        let ring_layout =
            Layout::from_size_align(entries * std::mem::size_of::<io_uring_buf>(), 4096).unwrap();
        let ring_mem = unsafe { alloc::alloc_zeroed(ring_layout) };
        if ring_mem.is_null() {
            alloc::handle_alloc_error(ring_layout);
        }
        let registered = register(ring_mem, entries as u32).is_ok();
        let pool = BufPool {
            mem,
            mem_layout,
            size,
            ring: if registered {
                Some((ring_mem as *mut io_uring_buf, ring_layout))
            } else {
                unsafe { alloc::dealloc(ring_mem, ring_layout) };
                None
            },
            mask: (entries - 1) as u16,
            tail: Cell::new(0),
            free: RefCell::new(if registered {
                Vec::new()
            } else {
                (0..count as u16).rev().collect()
            }),
            waiters: RefCell::new(VecDeque::new()),
        };
        if registered {
            for bid in 0..count as u16 {
                pool.push_ring(bid);
            }
            pool.publish();
        }
        Ok(Rc::new(pool))
    }

    /// Whether the kernel picks buffers (a registered ring).
    #[inline]
    pub(crate) fn kernel_mode(&self) -> bool {
        self.ring.is_some()
    }

    pub(crate) fn buf_size(&self) -> usize {
        self.size
    }

    #[inline]
    pub(crate) fn ptr(&self, bid: u16) -> *mut u8 {
        unsafe { self.mem.add(bid as usize * self.size) }
    }

    #[inline]
    fn push_ring(&self, bid: u16) {
        let (ring, _) = self.ring.unwrap();
        let t = self.tail.get();
        unsafe {
            let e = ring.add((t & self.mask) as usize);
            (*e).addr = self.ptr(bid) as u64;
            (*e).len = self.size as u32;
            (*e).bid = bid;
        }
        self.tail.set(t.wrapping_add(1));
    }

    #[inline]
    fn publish(&self) {
        let (ring, _) = self.ring.unwrap();
        // The tail shares memory with entry 0's `resv` field.
        unsafe {
            let tail = (ring as *mut u8).add(14) as *const AtomicU16;
            (*tail).store(self.tail.get(), Release);
        }
    }

    /// User-space mode: take a free buffer.
    pub(crate) fn take(&self) -> Option<u16> {
        self.free.borrow_mut().pop()
    }

    /// Put back a buffer from [`take`](Self::take) that received nothing,
    /// without waking anyone.
    pub(crate) fn untake(&self, bid: u16) {
        self.free.borrow_mut().push(bid);
    }

    /// Give a buffer back to the pool.
    #[inline]
    pub(crate) fn recycle(&self, bid: u16) {
        if self.ring.is_some() {
            self.push_ring(bid);
            self.publish();
        } else {
            self.free.borrow_mut().push(bid);
        }
        if let Ok(mut w) = self.waiters.try_borrow_mut() {
            if let Some(w) = w.pop_front() {
                w.wake();
            }
        }
    }

    /// Wake `waker` when a buffer comes back.
    pub(crate) fn wait_for_buffer(&self, waker: &Waker) {
        let mut w = self.waiters.borrow_mut();
        if !w.iter().any(|x| x.will_wake(waker)) {
            w.push_back(waker.clone());
        }
    }
}

impl Drop for BufPool {
    fn drop(&mut self) {
        // The ring is unregistered when its io_uring closes, which happens
        // before the driver drops its reference.
        unsafe {
            alloc::dealloc(self.mem, self.mem_layout);
            if let Some((ring, layout)) = self.ring {
                alloc::dealloc(ring as *mut u8, layout);
            }
        }
    }
}

/// A buffer of received bytes from the core's pool. Dropping it returns the
/// buffer to the pool.
pub struct RingBuf {
    pool: Rc<BufPool>,
    bid: u16,
    len: usize,
}

impl RingBuf {
    pub(crate) fn new(pool: Rc<BufPool>, bid: u16, len: usize) -> RingBuf {
        RingBuf { pool, bid, len }
    }

    /// The buffer's capacity (the pool's buffer size).
    pub fn capacity(&self) -> usize {
        self.pool.size
    }
}

impl Deref for RingBuf {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.pool.ptr(self.bid), self.len) }
    }
}

impl AsRef<[u8]> for RingBuf {
    fn as_ref(&self) -> &[u8] {
        self
    }
}

impl std::fmt::Debug for RingBuf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RingBuf").field("len", &self.len).finish()
    }
}

impl Drop for RingBuf {
    fn drop(&mut self) {
        self.pool.recycle(self.bid);
    }
}

/// A buffer id lent to an in-flight user-space receive. Returned to the
/// pool if the receive does not hand it to a caller.
pub(crate) struct Lent {
    pub(crate) pool: Rc<BufPool>,
    pub(crate) bid: u16,
}

impl Drop for Lent {
    fn drop(&mut self) {
        if self.bid != u16::MAX {
            self.pool.recycle(self.bid);
        }
    }
}

// A received buffer can be written straight back out (echo, proxying)
// without copying: the memory stays put until the buffer is dropped.
unsafe impl crate::buf::IoBuf for RingBuf {
    fn stable_ptr(&self) -> *const u8 {
        self.pool.ptr(self.bid)
    }
    fn bytes_init(&self) -> usize {
        self.len
    }
    fn bytes_total(&self) -> usize {
        self.pool.size
    }
}
