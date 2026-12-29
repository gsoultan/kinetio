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
use std::ops::Deref;
use std::rc::Rc;
use std::sync::atomic::{AtomicU16, Ordering::Release};

use crate::sys::uring::io_uring_buf;
use crate::wait_list::WaitList;

const NO_BUF: u16 = u16::MAX;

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
    pub(crate) waiters: WaitList,
    /// Per buffer: how far the kernel has filled it, how many `RingBuf`s
    /// point into it, and whether the kernel is finished with it.
    bufs: Box<[BufState]>,
    /// Several small receives share one buffer. Only the user-space pool
    /// (epoll) does this; the io_uring ring is registered without
    /// incremental consumption.
    incremental: bool,
    /// User-space mode: the buffer receives are currently packed into.
    cur: Cell<u16>,
    /// Kernel mode: buffers the kernel has used up and we have not given
    /// back yet.
    out: Cell<u32>,
    /// Receivers woken for a buffer since the last round of completions, and
    /// in the round before: they had no time to use it yet.
    promised: Cell<[u32; 2]>,
}

#[derive(Default)]
struct BufState {
    off: Cell<u32>,
    refs: Cell<u32>,
    done: Cell<bool>,
}

impl BufPool {
    /// Allocate `count` buffers of `size` bytes. `register` gets the ring
    /// address and entry count and says whether the ring consumes buffers
    /// incrementally; if it fails, the pool runs in user space.
    pub(crate) fn new(
        count: usize,
        size: usize,
        register: impl FnOnce(*mut u8, u32) -> std::io::Result<bool>,
    ) -> std::io::Result<Rc<BufPool>> {
        if count == 0 || count > 32768 || size == 0 || size > u32::MAX as usize {
            return Err(std::io::ErrorKind::InvalidInput.into());
        }
        let invalid = || std::io::Error::from(std::io::ErrorKind::InvalidInput);
        let mem_layout = count
            .checked_mul(size)
            .and_then(|bytes| Layout::from_size_align(bytes, 64).ok())
            .ok_or_else(invalid)?;
        // SAFETY: `mem_layout` is non-zero: `count` and `size` are at least 1 (checked above).
        let mem = unsafe { alloc::alloc(mem_layout) };
        if mem.is_null() {
            return Err(std::io::ErrorKind::OutOfMemory.into());
        }
        let entries = count.next_power_of_two();
        let ring_layout = match entries
            .checked_mul(std::mem::size_of::<io_uring_buf>())
            .and_then(|bytes| Layout::from_size_align(bytes, 4096).ok())
        {
            Some(l) => l,
            None => {
                // SAFETY: `mem` came from `alloc` with `mem_layout` just above.
                unsafe { alloc::dealloc(mem, mem_layout) };
                return Err(invalid());
            }
        };
        // SAFETY: `ring_layout` is non-zero: `entries` is at least 1.
        let ring_mem = unsafe { alloc::alloc_zeroed(ring_layout) };
        if ring_mem.is_null() {
            // SAFETY: as above.
            unsafe { alloc::dealloc(mem, mem_layout) };
            return Err(std::io::ErrorKind::OutOfMemory.into());
        }
        let reg = register(ring_mem, entries as u32);
        let registered = reg.is_ok();
        // User space packs receives itself (see `fill_target`).
        let incremental = !registered || matches!(reg, Ok(true));
        let pool = BufPool {
            mem,
            mem_layout,
            size,
            ring: if registered {
                Some((ring_mem as *mut io_uring_buf, ring_layout))
            } else {
                // SAFETY: `ring_mem` came from `alloc_zeroed` with `ring_layout` and was not
                // registered, so nothing else refers to it.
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
            waiters: WaitList::default(),
            bufs: (0..count).map(|_| BufState::default()).collect(),
            incremental,
            cur: Cell::new(NO_BUF),
            out: Cell::new(0),
            promised: Cell::new([0; 2]),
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
        // SAFETY: `bid < count`, so the offset lies within the pool's allocation.
        unsafe { self.mem.add(bid as usize * self.size) }
    }

    #[inline]
    fn push_ring(&self, bid: u16) {
        // Only called for a kernel-registered ring, which always has one.
        let Some((ring, _)) = self.ring else {
            return;
        };
        let t = self.tail.get();
        // SAFETY: the masked index is below `entries`, the ring's size, and only this thread
        // writes ring entries.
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
        let Some((ring, _)) = self.ring else {
            return;
        };
        // The tail shares memory with entry 0's `resv` field.
        // SAFETY: offset 14 is entry 0's `resv` field, which the kernel ABI defines as the
        // ring's 16-bit tail; the ring is page-aligned, so the `AtomicU16` is aligned.
        unsafe {
            let tail = (ring as *mut u8).add(14) as *const AtomicU16;
            (*tail).store(self.tail.get(), Release);
        }
    }

    /// User-space mode: take a free buffer.
    pub(crate) fn take(&self) -> Option<u16> {
        self.free.borrow_mut().pop()
    }

    /// User-space mode: where the next receive should go, as (buffer,
    /// offset, room). Receives are packed into one buffer until less than
    /// `min_room` is left, then the next free buffer is started.
    pub(crate) fn fill_target(&self) -> Option<(u16, u32, u32)> {
        let size = self.size as u32;
        let cur = self.cur.get();
        if cur != NO_BUF {
            let off = self.bufs[cur as usize].off.get();
            if size - off >= self.min_room() {
                return Some((cur, off, size - off));
            }
            self.finish(cur);
        }
        let bid = self.free.borrow_mut().pop()?;
        self.cur.set(bid);
        Some((bid, 0, size))
    }

    /// User-space mode: a receive into `bid` filled it up to `end`.
    /// Returns whether the buffer stays open for more receives.
    ///
    /// The receive holds a reference from now on, which
    /// [`consume`](Self::consume) takes over. Without it, another socket's
    /// receive could close the buffer while this result still waits to be
    /// read, and the buffer would be handed out and overwritten.
    pub(crate) fn filled(&self, bid: u16, end: u32) -> bool {
        let b = &self.bufs[bid as usize];
        b.off.set(end);
        b.refs.set(b.refs.get() + 1);
        let more = self.size as u32 - end >= self.min_room();
        if !more {
            self.cur.set(NO_BUF);
        }
        more
    }

    #[inline]
    fn min_room(&self) -> u32 {
        (self.size as u32).min(512)
    }

    /// The current buffer takes no more receives: hand it back once its
    /// slices are dropped.
    fn finish(&self, bid: u16) {
        self.cur.set(NO_BUF);
        let b = &self.bufs[bid as usize];
        b.done.set(true);
        if b.refs.get() == 0 {
            self.recycle(bid);
        }
    }

    /// Whether small receives share buffers (incremental consumption).
    pub(crate) fn incremental(&self) -> bool {
        self.incremental
    }

    /// Kernel mode: where a receive of `len` bytes into buffer `bid`
    /// starts. Must be called once per completion that carries a buffer, in
    /// completion order: with incremental consumption the kernel appends
    /// each receive to the buffer, and this keeps the matching count.
    /// `more`: the kernel will put further receives into the buffer.
    #[inline]
    pub(crate) fn place(&self, bid: u16, len: u32, more: bool) -> u32 {
        if self.ring.is_none() {
            return 0;
        }
        if !more {
            self.out.set(self.out.get() + 1);
        }
        if self.incremental {
            let b = &self.bufs[bid as usize];
            let start = b.off.get();
            b.off.set(start + len);
            start
        } else {
            0
        }
    }

    /// How many buffers are free: in kernel mode as far as the completions
    /// seen so far tell.
    fn available(&self) -> usize {
        if self.ring.is_some() {
            return self.bufs.len().saturating_sub(self.out.get() as usize);
        }
        let cur = self.cur.get();
        let room = cur != NO_BUF
            && self.size as u32 - self.bufs[cur as usize].off.get() >= self.min_room();
        self.free.borrow().len() + usize::from(room)
    }

    /// Whether receivers wait although there are free buffers. The core
    /// must not sleep then, but go on with [`end_round`](Self::end_round).
    #[inline]
    pub(crate) fn owes_wakes(&self) -> bool {
        !self.waiters.is_empty() && self.available() > 0
    }

    /// Wake waiting receivers for the free buffers that nobody was woken
    /// for, or only one that found it needs none after all: its connection
    /// was reset, or somebody else read the data.
    #[cold]
    pub(crate) fn end_round(&self) {
        let [now, before] = self.promised.get();
        self.promised.set([0, now]);
        let promised = now.saturating_add(before) as usize;
        for _ in promised..self.available() {
            if !self.wake_one() {
                break;
            }
        }
    }

    /// Wake the receiver that has waited longest for a buffer.
    fn wake_one(&self) -> bool {
        let [now, before] = self.promised.get();
        self.promised.set([now.saturating_add(1), before]);
        self.waiters.wake_first()
    }

    /// Record a receive of `len` bytes into buffer `bid` and return where
    /// its data starts: `placed` if it was worked out already (by
    /// [`place`](Self::place) or user-space packing), otherwise now.
    /// `more`: the buffer takes further receives. The caller now holds a
    /// reference, dropped with [`release`]: in kernel mode a new one, in
    /// user-space mode the one the receive took in [`filled`].
    ///
    /// [`release`]: Self::release
    /// [`filled`]: Self::filled
    #[inline]
    pub(crate) fn consume(&self, bid: u16, len: u32, more: bool, placed: u32) -> u32 {
        let start = if placed != crate::driver::NO_OFF {
            placed
        } else {
            self.place(bid, len, more)
        };
        let b = &self.bufs[bid as usize];
        if self.ring.is_some() {
            b.refs.set(b.refs.get() + 1);
        }
        if !more {
            b.done.set(true);
        }
        start
    }

    /// Drop a reference from [`consume`](Self::consume); the buffer goes
    /// back to the pool once the kernel is done with it and nobody holds it.
    #[inline]
    pub(crate) fn release(&self, bid: u16) {
        let b = &self.bufs[bid as usize];
        let refs = b.refs.get() - 1;
        b.refs.set(refs);
        if refs == 0 && b.done.get() {
            self.recycle(bid);
        }
    }

    /// Give a buffer back to the pool.
    #[inline]
    pub(crate) fn recycle(&self, bid: u16) {
        let b = &self.bufs[bid as usize];
        b.off.set(0);
        b.refs.set(0);
        b.done.set(false);
        if self.ring.is_some() {
            self.out.set(self.out.get().saturating_sub(1));
            self.push_ring(bid);
            self.publish();
        } else {
            self.free.borrow_mut().push(bid);
        }
        if !self.waiters.is_empty() {
            self.wake_one();
        }
    }

    /// User-space mode: a whole buffer from [`take`](Self::take) received
    /// data into its start. The caller holds a reference,
    /// dropped with [`release`](Self::release).
    pub(crate) fn adopt(&self, bid: u16) -> u32 {
        let b = &self.bufs[bid as usize];
        b.refs.set(b.refs.get() + 1);
        b.done.set(true);
        0
    }
}

impl Drop for BufPool {
    fn drop(&mut self) {
        // The ring is unregistered when its io_uring closes, which happens
        // before the driver drops its reference.
        // SAFETY: both regions were allocated in `new` with these layouts and are freed once.
        // The kernel stops using them when the ring is closed, which happens before the driver
        // drops its reference to the pool.
        unsafe {
            alloc::dealloc(self.mem, self.mem_layout);
            if let Some((ring, layout)) = self.ring {
                alloc::dealloc(ring as *mut u8, layout);
            }
        }
    }
}

/// Received bytes in the core's buffer pool. Dropping it returns the
/// memory to the pool. With incremental buffers (Linux 6.12+) several
/// `RingBuf`s can point into one pool buffer.
pub struct RingBuf {
    pool: Rc<BufPool>,
    bid: u16,
    off: u32,
    len: u32,
}

impl RingBuf {
    pub(crate) fn new(pool: Rc<BufPool>, bid: u16, off: u32, len: u32) -> RingBuf {
        RingBuf {
            pool,
            bid,
            off,
            len,
        }
    }

    #[inline]
    fn ptr(&self) -> *mut u8 {
        // SAFETY: `off + len` lies within buffer `bid` (the kernel or the user-space packer
        // never fills past a buffer's size).
        unsafe { self.pool.ptr(self.bid).add(self.off as usize) }
    }
}

impl Deref for RingBuf {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        // SAFETY: the kernel finished writing these `len` bytes before the completion that
        // produced this `RingBuf`, and the buffer is not handed out again while any `RingBuf`
        // points into it (`refs`).
        unsafe { std::slice::from_raw_parts(self.ptr(), self.len as usize) }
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
        self.pool.release(self.bid);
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
// SAFETY: the bytes stay at the same address until the `RingBuf` (and with it the pool
// reference) is dropped.
unsafe impl crate::buf::IoBuf for RingBuf {
    fn stable_ptr(&self) -> *const u8 {
        self.ptr()
    }
    fn bytes_init(&self) -> usize {
        self.len as usize
    }
    fn bytes_total(&self) -> usize {
        self.len as usize
    }
}
