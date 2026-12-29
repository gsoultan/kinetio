//! The per-core I/O driver: an io_uring ring plus a slab of in-flight operations.
//!
//! Every operation gets a slot in a chunked slab. Slots never move once
//! created, so a slot can also hold small kernel-visible scratch data (socket
//! addresses for `accept` and `connect`) without a heap allocation. The slot
//! index is the SQE `user_data`.
//!
//! Submissions are only queued here; the executor flushes them in one
//! `io_uring_enter` per scheduler tick, or when it goes to sleep.
//!
//! Where io_uring is unavailable (old kernels, or sandboxes such as Docker's
//! default seccomp profile that block it) the same operations run on an
//! epoll backend instead: see [`epoll`]. Operations are still described as
//! SQEs, so the rest of the runtime does not know which backend it is on.
//!
//! The other platforms reuse that design. On macOS the readiness backend
//! runs on kqueue instead of epoll. On Windows, [`iocp`] carries the SQEs
//! out as overlapped Winsock and file operations on an I/O completion
//! port, a completion model like io_uring's.

#[cfg(not(target_os = "linux"))]
mod absent;
#[cfg(unix)]
pub(crate) mod epoll;
#[cfg(windows)]
pub(crate) mod iocp;
#[cfg(target_os = "linux")]
pub(crate) mod ring;
#[cfg(windows)]
use absent::epoll;
#[cfg(not(target_os = "linux"))]
use absent::ring;

use std::alloc::Layout;
use std::cell::UnsafeCell;
use std::collections::VecDeque;
use std::future::Future;
use std::io;
use std::marker::PhantomData;
use std::pin::Pin;
use std::ptr::NonNull;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use crate::buf_ring::{BufPool, BGID};
use crate::sys::{self, uring::*, SockAddrBuf};
use epoll::Epoll;
#[cfg(windows)]
use iocp::Iocp;
use ring::Ring;

/// Which kernel interface a core uses for I/O.
///
/// Only [`Auto`](DriverKind::Auto) exists on every platform; the other
/// variants name the interfaces of one system.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum DriverKind {
    /// The best interface the system offers. On Linux, io_uring when the
    /// kernel allows it and epoll otherwise; the environment variable
    /// `KINETIO_DRIVER` (`io_uring` or `epoll`) overrides this. kqueue on
    /// macOS, I/O completion ports on Windows.
    #[default]
    Auto,
    /// io_uring only; building a runtime fails without it.
    #[cfg(target_os = "linux")]
    IoUring,
    /// epoll, even where io_uring is available.
    #[cfg(target_os = "linux")]
    Epoll,
    /// kqueue (the only interface on macOS).
    #[cfg(any(target_os = "macos", target_os = "freebsd"))]
    Kqueue,
    /// I/O completion ports (the only interface on Windows).
    #[cfg(windows)]
    Iocp,
}

enum Backend {
    /// io_uring (Linux only).
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    Uring(Ring),
    /// Readiness: epoll on Linux, kqueue on macOS.
    #[cfg_attr(windows, allow(dead_code))]
    Epoll(Epoll),
    /// I/O completion ports (Windows only).
    #[cfg(windows)]
    Iocp(Iocp),
}

impl Backend {
    #[cfg(target_os = "linux")]
    fn new(entries: u32, eventfd: i32, kind: DriverKind) -> io::Result<Backend> {
        let kind = match (kind, std::env::var("KINETIO_DRIVER").as_deref()) {
            (DriverKind::Auto, Ok("epoll")) => DriverKind::Epoll,
            (DriverKind::Auto, Ok("io_uring" | "iouring" | "uring")) => DriverKind::IoUring,
            (k, _) => k,
        };
        Ok(match kind {
            DriverKind::IoUring => Backend::Uring(Ring::new(entries)?),
            DriverKind::Epoll => Backend::Epoll(Epoll::new(eventfd)?),
            DriverKind::Auto => match Ring::new(entries) {
                Ok(r) => Backend::Uring(r),
                Err(_) => Backend::Epoll(Epoll::new(eventfd)?),
            },
        })
    }

    #[cfg(any(target_os = "macos", target_os = "freebsd"))]
    fn new(_entries: u32, kqueue: i32, _kind: DriverKind) -> io::Result<Backend> {
        Ok(Backend::Epoll(Epoll::new(kqueue)?))
    }

    #[cfg(windows)]
    fn new(_entries: u32, port: i32, _kind: DriverKind) -> io::Result<Backend> {
        Ok(Backend::Iocp(Iocp::new(port)?))
    }
}

const CHUNK: usize = 1024;
/// CQEs with this user_data carry nothing we wait for.
const UD_IGNORE: u64 = u64::MAX;
/// The internal eventfd read used for cross-thread wakeups.
const UD_EVENTFD: u64 = u64::MAX - 1;
const NONE: u32 = u32::MAX;
/// An `Op` that was not started because no runtime runs on this thread.
const NOT_STARTED: u32 = u32::MAX - 1;
/// Times `flush_full` asks the kernel to take a full submission queue
/// before it fails the operation instead.
const FLUSH_ATTEMPTS: u32 = 4;
/// A multishot result whose data offset the buffer pool works out itself.
pub(crate) const NO_OFF: u32 = u32::MAX;

/// A value of any type, held only so that it is dropped later: what an
/// abandoned operation lent to the kernel. Like `Box<dyn Any>`, but its
/// memory comes from the task-memory recycler, so a read that times out
/// allocates nothing after warmup.
struct Keep {
    value: NonNull<u8>,
    /// Drops the value and frees its memory. Called once, by `drop`.
    release: unsafe fn(NonNull<u8>),
}

impl Keep {
    fn new<T: 'static>(value: T) -> Keep {
        /// # Safety
        /// `p` must come from `Keep::new::<T>` and not be used again.
        unsafe fn release<T>(p: NonNull<u8>) {
            // SAFETY: `p` holds a `T` that `new` wrote, in a block that `allocate` returned
            // for `T`'s layout. The value is moved out before the block is freed.
            let value = unsafe {
                let value = p.cast::<T>().as_ptr().read();
                crate::pool::deallocate(p.as_ptr(), Layout::new::<T>());
                value
            };
            drop(value);
        }
        let p = crate::pool::allocate(Layout::new::<T>());
        // SAFETY: `allocate` returned a block of `T`'s layout and never returns null (it
        // aborts through `handle_alloc_error`).
        let value = unsafe {
            p.cast::<T>().write(value);
            NonNull::new_unchecked(p)
        };
        Keep {
            value,
            release: release::<T>,
        }
    }
}

impl Drop for Keep {
    fn drop(&mut self) {
        // SAFETY: `release` is the one `new` paired with this value, and `drop` runs once.
        unsafe { (self.release)(self.value) }
    }
}

enum SlotState {
    Free {
        next: u32,
    },
    Pending {
        waker: Option<Waker>,
    },
    Done {
        res: i32,
        flags: u32,
    },
    /// The future was dropped before completion. Whatever the kernel may
    /// still touch is kept alive here until the CQE arrives.
    Orphan {
        _keep: Option<Keep>,
    },
    /// A multishot request: every CQE is queued until the owner reads it.
    Multi {
        waker: Option<Waker>,
        /// `(res, flags, data offset)`; the offset is [`NO_OFF`] unless the
        /// driver placed the data itself (epoll's emulated buffers).
        queue: VecDeque<(i32, u32, u32)>,
        done: bool,
    },
    /// A multishot request whose owner went away. Results that carry
    /// resources (fds, buffers) are released as they arrive; the slot is
    /// freed by the final CQE.
    MultiOrphan,
    /// A zero-copy send has its result (`res`) but the kernel still reads
    /// the buffer until the notification CQE arrives.
    ZcWait {
        res: i32,
        waker: Option<Waker>,
    },
}

pub(crate) struct Slot {
    state: SlotState,
    /// Memory with a stable address for the kernel to read or write
    /// (socket addresses for accept and connect). Created the first time a
    /// slot needs it and kept across reuse, so slots that never accept or
    /// connect stay small and steady state allocates nothing.
    scratch: Option<Box<Scratch>>,
    /// The result queue of the slot's last multishot request, emptied and
    /// kept for the next one, so a stream that is armed again (each
    /// receive on epoll, or after the kernel ends a multishot) allocates
    /// nothing.
    spare: VecDeque<(i32, u32, u32)>,
    /// The op returns a new fd (accept). If it completes after its future
    /// was dropped, close that fd instead of leaking it.
    pub(crate) result_is_fd: bool,
    /// epoll backend: the operation to (re)attempt when the fd is ready.
    sqe: io_uring_sqe,
    /// epoll backend: a non-blocking connect is in progress.
    connecting: bool,
    /// epoll backend: next slot waiting on the same fd and direction.
    #[cfg_attr(windows, allow(dead_code))]
    next_waiter: u32,
    /// IOCP backend: the `OVERLAPPED` and the rest of what an overlapped
    /// operation needs at a fixed address.
    #[cfg(windows)]
    pub(crate) win: iocp::WinSlot,
}

pub(crate) struct Scratch {
    pub(crate) addr: UnsafeCell<SockAddrBuf>,
    pub(crate) addrlen: UnsafeCell<u32>,
    /// For `sendmsg`/`recvmsg`: the header and its one iovec.
    pub(crate) msg: UnsafeCell<crate::sys::msghdr>,
    pub(crate) iov: UnsafeCell<crate::sys::iovec>,
    /// For UDP: how the kernel cuts or merged the datagrams.
    #[cfg(target_os = "linux")]
    pub(crate) control: UnsafeCell<crate::sys::UdpControl>,
    /// IOCP backend: the request and reply of an AFD readiness poll.
    #[cfg(windows)]
    pub(crate) afd: UnsafeCell<crate::sys::AFD_POLL_INFO>,
}

/// Spare multishot queues longer than this are dropped rather than kept.
const SPARE_QUEUE_MAX: usize = 64;

impl Slot {
    /// Keep an emptied multishot queue for the slot's next request.
    fn keep_queue(&mut self, mut queue: VecDeque<(i32, u32, u32)>) {
        queue.clear();
        if queue.capacity() <= SPARE_QUEUE_MAX {
            self.spare = queue;
        }
    }

    /// This slot's scratch memory, created on first use.
    pub(crate) fn scratch(&mut self) -> &Scratch {
        self.scratch.get_or_insert_with(|| {
            Box::new(Scratch {
                addr: UnsafeCell::new(SockAddrBuf::zeroed()),
                addrlen: UnsafeCell::new(0),
                msg: UnsafeCell::new(crate::sys::msghdr::zeroed()),
                iov: UnsafeCell::new(crate::sys::iovec {
                    iov_base: std::ptr::null_mut(),
                    iov_len: 0,
                }),
                #[cfg(target_os = "linux")]
                control: UnsafeCell::new(crate::sys::UdpControl::zeroed()),
                #[cfg(windows)]
                afd: UnsafeCell::new(crate::sys::AFD_POLL_INFO::zeroed()),
            })
        })
    }
}

pub(crate) struct Driver {
    backend: Backend,
    /// Provided buffers. Declared after `backend` so the ring closes first.
    pool: Option<Rc<BufPool>>,
    chunks: Vec<Box<[Slot]>>,
    free: u32,
    in_flight: usize,
    eventfd: i32,
    eventfd_buf: Box<u64>,
    eventfd_armed: bool,
    /// Total CQEs processed; used by tests and stats.
    pub(crate) completions: u64,
    /// Number of `io_uring_enter` calls that waited.
    pub(crate) parks: u64,
    /// Calls into the kernel's I/O interface that failed.
    pub(crate) errors: u64,
    /// The OS error code of the last such failure.
    pub(crate) last_error: Option<i32>,
}

impl Driver {
    /// A driver for one core. `eventfd` is the core's notifier (see
    /// `sys::notifier`): an eventfd on Linux, the core's kqueue on macOS,
    /// its completion port on Windows.
    pub(crate) fn new(entries: u32, eventfd: i32, kind: DriverKind) -> io::Result<Driver> {
        let backend = Backend::new(entries, eventfd, kind)?;
        let mut d = Driver {
            backend,
            pool: None,
            chunks: Vec::with_capacity(64),
            free: NONE,
            in_flight: 0,
            eventfd,
            eventfd_buf: Box::new(0),
            eventfd_armed: false,
            completions: 0,
            parks: 0,
            errors: 0,
            last_error: None,
        };
        // Pre-create enough slots that steady state never grows the slab.
        let target = (entries as usize * 2).max(CHUNK);
        while d.chunks.len() * CHUNK < target {
            d.grow();
        }
        Ok(d)
    }

    #[cold]
    fn grow(&mut self) {
        #[cfg(windows)]
        let port = self.eventfd;
        let base = (self.chunks.len() * CHUNK) as u32;
        let chunk: Box<[Slot]> = (0..CHUNK as u32)
            .map(|i| Slot {
                state: SlotState::Free {
                    next: if i + 1 < CHUNK as u32 {
                        base + i + 1
                    } else {
                        self.free
                    },
                },
                scratch: None,
                spare: VecDeque::new(),
                result_is_fd: false,
                sqe: io_uring_sqe::new(0, -1),
                connecting: false,
                next_waiter: NONE,
                #[cfg(windows)]
                win: iocp::WinSlot::new(base + i, port),
            })
            .collect();
        self.chunks.push(chunk);
        self.free = base;
    }

    /// The slot at `idx`. `idx` must come from [`alloc_slot`](Self::alloc_slot)
    /// (directly or as an SQE's `user_data`): slots are never removed, so
    /// every index handed out stays in bounds.
    #[inline]
    pub(crate) fn slot(&mut self, idx: u32) -> &mut Slot {
        let i = idx as usize;
        debug_assert!(i < self.chunks.len() * CHUNK, "slot index out of range");
        // SAFETY: every index we hand out is below `chunks.len() * CHUNK`
        // (see above), and chunks are only ever appended, so both lookups
        // are in bounds.
        unsafe {
            self.chunks
                .get_unchecked_mut(i / CHUNK)
                .get_unchecked_mut(i % CHUNK)
        }
    }

    #[inline]
    fn alloc_slot(&mut self) -> u32 {
        loop {
            if self.free == NONE {
                self.grow();
            }
            let idx = self.free;
            let slot = self.slot(idx);
            if let SlotState::Free { next } = slot.state {
                slot.state = SlotState::Pending { waker: None };
                slot.result_is_fd = false;
                slot.connecting = false;
                self.free = next;
                self.in_flight += 1;
                return idx;
            }
            // The head of the free list is always free. Should it ever not
            // be, drop the list and carve a fresh chunk rather than hand out
            // a slot that is in use.
            self.free = NONE;
        }
    }

    #[inline]
    fn free_slot(&mut self, idx: u32) {
        let next = self.free;
        let slot = self.slot(idx);
        if let SlotState::Multi { queue, .. } =
            std::mem::replace(&mut slot.state, SlotState::Free { next })
        {
            slot.keep_queue(queue);
        }
        self.free = idx;
        self.in_flight -= 1;
    }

    /// Queue an SQE, flushing the ring first if it is full. On the epoll
    /// backend the operation is attempted right away instead.
    #[inline]
    pub(crate) fn push(&mut self, sqe: &io_uring_sqe) {
        match &mut self.backend {
            Backend::Uring(ring) => {
                if !ring.push(sqe) {
                    self.flush_full(sqe);
                }
            }
            Backend::Epoll(_) => self.epoll_submit(sqe),
            #[cfg(windows)]
            Backend::Iocp(_) => self.iocp_submit(sqe),
        }
    }

    /// The submission queue is full: hand it to the kernel, collect
    /// completions, and queue `sqe` in the room that frees up.
    ///
    /// If the kernel keeps refusing the queue (`io_uring_enter` failing
    /// for a reason other than "come back later"), this retries a few times
    /// with a short pause and then completes `sqe` right here with that
    /// error, so the operation's task sees an error instead of the core
    /// stopping. Nothing ever panics.
    #[cold]
    fn flush_full(&mut self, sqe: &io_uring_sqe) {
        let mut failures = 0u32;
        loop {
            let r = match &mut self.backend {
                Backend::Uring(ring) => ring.submit(),
                // Only the io_uring backend has a queue that can fill up.
                _ => return self.complete_locally(sqe, sys::EINVAL),
            };
            self.reap();
            if let Backend::Uring(ring) = &mut self.backend {
                if ring.push(sqe) {
                    return;
                }
            }
            if let Err(e) = r {
                self.note_error(&e);
                failures += 1;
                if failures >= FLUSH_ATTEMPTS {
                    let errno = e.raw_os_error().unwrap_or(sys::ENOMEM);
                    return self.complete_locally(sqe, errno);
                }
                std::thread::sleep(Duration::from_micros(100 << failures));
            }
        }
    }

    /// Finish an operation that never reached the kernel, with `-errno`,
    /// exactly as if the kernel had completed it so.
    #[cold]
    fn complete_locally(&mut self, sqe: &io_uring_sqe, errno: i32) {
        match sqe.user_data {
            UD_EVENTFD => self.eventfd_armed = false,
            UD_IGNORE => {
                // A close we could not queue: close now instead, so the
                // descriptor is not leaked. (A cancellation needs nothing:
                // its target still completes on its own.)
                if sqe.opcode == IORING_OP_CLOSE {
                    sys::close(sqe.fd);
                }
            }
            ud => {
                let cqe = io_uring_cqe {
                    user_data: ud,
                    res: -errno,
                    flags: 0,
                };
                deliver(
                    &mut self.chunks,
                    &mut self.free,
                    &mut self.in_flight,
                    self.pool.as_deref(),
                    &cqe,
                );
            }
        }
    }

    /// Remember that the kernel interface returned an error.
    #[cold]
    pub(crate) fn note_error(&mut self, e: &io::Error) {
        self.errors += 1;
        self.last_error = e.raw_os_error();
    }

    /// Submit what is queued right now (used for cancellations).
    fn submit_now(&mut self) {
        if let Backend::Uring(ring) = &mut self.backend {
            let _ = ring.submit();
        }
    }

    /// Flush submissions and collect completions without blocking.
    #[inline]
    pub(crate) fn poll(&mut self) -> io::Result<()> {
        match &mut self.backend {
            Backend::Uring(ring) => {
                ring.submit()?;
                self.reap();
            }
            Backend::Epoll(ep) => {
                if ep.should_poll() {
                    self.epoll_wait(Some(Duration::ZERO))?;
                }
            }
            #[cfg(windows)]
            Backend::Iocp(port) => {
                if port.should_poll() {
                    self.iocp_wait(Some(Duration::ZERO))?;
                }
            }
        }
        Ok(())
    }

    /// Collect completions right now, for a core polling before it sleeps.
    /// On epoll this is a zero-timeout `epoll_wait` every time.
    #[inline]
    pub(crate) fn poll_now(&mut self) -> io::Result<()> {
        match &mut self.backend {
            Backend::Uring(ring) => {
                ring.submit()?;
                self.reap();
            }
            Backend::Epoll(_) => self.epoll_wait(Some(Duration::ZERO))?,
            #[cfg(windows)]
            Backend::Iocp(_) => self.iocp_wait(Some(Duration::ZERO))?,
        }
        Ok(())
    }

    /// Flush submissions and sleep until an event or the timeout.
    pub(crate) fn park(&mut self, timeout: Option<Duration>) -> io::Result<()> {
        match &mut self.backend {
            Backend::Uring(_) => {
                self.arm_eventfd();
                let mut r = Ok(());
                if let Backend::Uring(ring) = &mut self.backend {
                    if timeout == Some(Duration::ZERO) || ring.has_completions() {
                        r = ring.submit();
                    } else {
                        self.parks += 1;
                        r = ring.submit_and_wait(timeout);
                    }
                }
                // Collect what did complete even if the call failed.
                self.reap();
                r?;
            }
            Backend::Epoll(_) => {
                if timeout != Some(Duration::ZERO) {
                    self.parks += 1;
                }
                self.epoll_wait(timeout)?;
            }
            #[cfg(windows)]
            Backend::Iocp(_) => {
                if timeout != Some(Duration::ZERO) {
                    self.parks += 1;
                }
                self.iocp_wait(timeout)?;
            }
        }
        Ok(())
    }

    fn arm_eventfd(&mut self) {
        if self.eventfd_armed {
            return;
        }
        let mut sqe = io_uring_sqe::new(IORING_OP_READ, self.eventfd);
        sqe.addr = &mut *self.eventfd_buf as *mut u64 as u64;
        sqe.len = 8;
        sqe.user_data = UD_EVENTFD;
        self.push(&sqe);
        self.eventfd_armed = true;
    }

    /// Drain the completion ring, waking the tasks that wait on each op.
    pub(crate) fn reap(&mut self) -> usize {
        let Backend::Uring(ring) = &mut self.backend else {
            return 0;
        };
        // Split borrows: the closure needs the slab, the loop needs the ring.
        let chunks = &mut self.chunks;
        let free = &mut self.free;
        let in_flight = &mut self.in_flight;
        let pool = self.pool.as_deref();
        let mut eventfd_fired = false;
        let mut total = 0;
        loop {
            let n = ring.reap(|cqe| {
                if cqe.user_data == UD_EVENTFD {
                    eventfd_fired = true;
                }
                deliver(chunks, free, in_flight, pool, cqe);
            });
            total += n;
            if n == 0 {
                break;
            }
        }
        if eventfd_fired {
            self.eventfd_armed = false;
        }
        self.completions += total as u64;
        total
    }

    pub(crate) fn in_flight(&self) -> usize {
        self.in_flight
    }

    pub(crate) fn ring_fd(&self) -> i32 {
        match &self.backend {
            Backend::Uring(r) => r.fd(),
            _ => -1,
        }
    }

    /// Whether `IORING_OP_POLL_ADD` reports the socket's current state.
    /// io_uring's does, and so does the IOCP backend's (an AFD poll); the
    /// epoll and kqueue emulation reports edges seen since the last
    /// `EAGAIN`, so callers there must not skip that `EAGAIN`.
    #[inline]
    pub(crate) fn level_poll(&self) -> bool {
        !matches!(self.backend, Backend::Epoll(_))
    }

    /// Tell the epoll emulation that `fd` may have room for a write, after
    /// one that did not go through the driver.
    #[cfg(target_os = "linux")]
    pub(crate) fn set_writable(&mut self, fd: i32) {
        self.ep_set_ready(fd, true, true);
    }

    pub(crate) fn kind_name(&self) -> &'static str {
        match &self.backend {
            Backend::Uring(_) => "io_uring",
            #[cfg(target_os = "linux")]
            Backend::Epoll(_) => "epoll",
            #[cfg(not(target_os = "linux"))]
            Backend::Epoll(_) => "kqueue",
            #[cfg(windows)]
            Backend::Iocp(_) => "iocp",
        }
    }

    pub(crate) fn uses_defer_taskrun(&self) -> bool {
        match &self.backend {
            Backend::Uring(r) => r.uses_defer_taskrun(),
            _ => false,
        }
    }

    /// Register fixed buffers with the ring.
    ///
    /// # Safety
    /// Every iovec must describe memory that stays valid, and is not freed or
    /// reused for anything else, until the ring is closed.
    pub(crate) unsafe fn register_buffers(&self, iovecs: &[iovec]) -> io::Result<()> {
        // SAFETY: the caller upholds this function's safety contract.
        unsafe {
            match &self.backend {
                Backend::Uring(r) => r.register_buffers(iovecs),
                _ => Err(io::ErrorKind::Unsupported.into()),
            }
        }
    }

    /// Cancel everything in flight and wait for the kernel to let go of it.
    pub(crate) fn shutdown(&mut self) {
        #[cfg(windows)]
        if let Backend::Iocp(_) = self.backend {
            self.iocp_shutdown();
            return;
        }
        if let Backend::Epoll(_) = self.backend {
            // Nothing is in the kernel's hands: just fail the waiters.
            for idx in 0..(self.chunks.len() * CHUNK) as u32 {
                if matches!(
                    self.slot(idx).state,
                    SlotState::Pending { .. }
                        | SlotState::Orphan { .. }
                        | SlotState::Multi { done: false, .. }
                        | SlotState::MultiOrphan
                        | SlotState::ZcWait { .. }
                ) {
                    self.epoll_cancel(idx);
                }
            }
            return;
        }
        let mut cancels = Vec::new();
        for (c, chunk) in self.chunks.iter().enumerate() {
            for (i, slot) in chunk.iter().enumerate() {
                if matches!(
                    slot.state,
                    SlotState::Pending { .. }
                        | SlotState::Orphan { .. }
                        | SlotState::Multi { done: false, .. }
                        | SlotState::MultiOrphan
                        | SlotState::ZcWait { .. }
                ) {
                    cancels.push((c * CHUNK + i) as u64);
                }
            }
        }
        if self.eventfd_armed {
            cancels.push(UD_EVENTFD);
        }
        for ud in cancels {
            let mut sqe = io_uring_sqe::new(IORING_OP_ASYNC_CANCEL, -1);
            sqe.addr = ud;
            sqe.user_data = UD_IGNORE;
            self.push(&sqe);
        }
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            let pending = self.chunks.iter().flat_map(|c| c.iter()).any(|s| {
                matches!(
                    s.state,
                    SlotState::Pending { .. }
                        | SlotState::Orphan { .. }
                        | SlotState::Multi { done: false, .. }
                        | SlotState::MultiOrphan
                        | SlotState::ZcWait { .. }
                )
            });
            if (!pending && !self.eventfd_armed) || std::time::Instant::now() >= deadline {
                break;
            }
            if let Backend::Uring(ring) = &mut self.backend {
                let _ = ring.submit_and_wait(Some(Duration::from_millis(10)));
            }
            self.reap();
        }
        // The loop submits only while something is in flight. Closes queued
        // when nothing was, or by the last `reap`, still have to go: the ring
        // forgets what the kernel never saw, and those sockets would stay
        // open for the rest of the process.
        if let Backend::Uring(ring) = &mut self.backend {
            for _ in 0..FLUSH_ATTEMPTS {
                if ring.submit().is_ok() {
                    break;
                }
            }
        }
        if self
            .chunks
            .iter()
            .flat_map(|c| c.iter())
            .any(|s| matches!(s.state, SlotState::Orphan { .. }))
        {
            // The kernel never released some buffers; leaking them is the only
            // memory-safe choice.
            for chunk in self.chunks.iter_mut() {
                for slot in chunk.iter_mut() {
                    if let SlotState::Orphan { _keep } = &mut slot.state {
                        std::mem::forget(_keep.take());
                    }
                }
            }
        }
    }
}

impl Driver {
    /// Set up the core's provided-buffer pool.
    pub(crate) fn setup_pool(&mut self, count: usize, size: usize) -> io::Result<()> {
        let backend = &self.backend;
        let pool = BufPool::new(count, size, |addr, entries| match backend {
            // One receive per buffer. Incremental consumption (6.12+,
            // `IOU_PBUF_RING_INC`) would let small messages share a buffer,
            // but the kernel does not say where in the buffer a receive
            // landed, and counting it from completion order goes wrong
            // when receives on several sockets fill one buffer: their
            // completions can arrive in another order than they were
            // placed, and a receive then reads another socket's bytes.
            // SAFETY: `BufPool::new` passes a zeroed, page-aligned ring of
            // `entries` entries that it keeps alive until after the ring
            // is closed (the driver drops `backend` before `pool`).
            Backend::Uring(r) => unsafe {
                r.register_buf_ring(addr, entries, BGID, 0).map(|_| false)
            },
            _ => Err(io::ErrorKind::Unsupported.into()),
        })?;
        self.pool = Some(pool);
        Ok(())
    }

    pub(crate) fn pool(&self) -> Option<&Rc<BufPool>> {
        self.pool.as_ref()
    }

    pub(crate) fn is_uring(&self) -> bool {
        matches!(self.backend, Backend::Uring(_))
    }
}

/// Release whatever a result that nobody will read holds: an accepted fd,
/// or a provided buffer.
fn release_item(pool: Option<&BufPool>, result_is_fd: bool, res: i32, flags: u32, placed: u32) {
    if res >= 0 && result_is_fd {
        sys::close(res);
    }
    if flags & IORING_CQE_F_BUFFER != 0 {
        if let Some(p) = pool {
            let bid = (flags >> IORING_CQE_BUFFER_SHIFT) as u16;
            // Account for it in CQE order, so the kernel's incremental
            // offsets stay in step with ours; the data itself is dropped.
            let more = flags & IORING_CQE_F_BUF_MORE != 0;
            p.consume(bid, res.max(0) as u32, more, placed);
            p.release(bid);
        }
    }
}

// ---------------------------------------------------------------------------
// MultiOp: a multishot request
// ---------------------------------------------------------------------------

/// A multishot request (accept or receive). Yields each CQE's `(res,
/// flags)` in order; ends after the CQE without `IORING_CQE_F_MORE`.
pub(crate) struct MultiOp {
    idx: u32,
    _not_send: PhantomData<*const ()>,
}

impl MultiOp {
    pub(crate) fn submit(
        result_is_fd: bool,
        build: impl FnOnce(&mut Slot) -> io_uring_sqe,
    ) -> MultiOp {
        // Outside a runtime there is nothing to submit to: the request ends
        // at once, as an empty stream.
        crate::runtime::try_with_driver(|d| {
            let idx = d.alloc_slot();
            let slot = d.slot(idx);
            slot.result_is_fd = result_is_fd;
            // The queue of the slot's last request, or allocated on the
            // first result (then kept with the slot).
            let queue = std::mem::take(&mut slot.spare);
            slot.state = SlotState::Multi {
                waker: None,
                queue,
                done: false,
            };
            let mut sqe = build(slot);
            sqe.user_data = idx as u64;
            d.push(&sqe);
            MultiOp {
                idx,
                _not_send: PhantomData,
            }
        })
        .unwrap_or(MultiOp {
            idx: NONE,
            _not_send: PhantomData,
        })
    }

    /// The next result, `None` once the request has ended.
    pub(crate) fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<(i32, u32, u32)>> {
        if self.idx == NONE {
            return Poll::Ready(None);
        }
        let idx = self.idx;
        let mut turn_over = false;
        let r = crate::runtime::try_with_driver_and_turn(|d, turn| match &mut d.slot(idx).state {
            SlotState::Multi { waker, queue, done } => {
                if (*done || !queue.is_empty()) && !turn.take() {
                    turn_over = true;
                    Poll::Pending
                } else if let Some(item) = queue.pop_front() {
                    Poll::Ready(Some(item))
                } else if *done {
                    d.free_slot(idx);
                    Poll::Ready(None)
                } else {
                    match waker {
                        Some(w) if w.will_wake(cx.waker()) => {}
                        _ => *waker = Some(cx.waker().clone()),
                    }
                    Poll::Pending
                }
            }
            // Never happens: the slot stays `Multi` until we free it. End
            // the stream rather than read a slot that is not ours.
            _ => Poll::Ready(None),
        })
        // Polled outside its runtime: nothing can complete here.
        .unwrap_or(Poll::Pending);
        if turn_over {
            // The result stays queued for the task's next turn.
            cx.waker().wake_by_ref();
        }
        if let Poll::Ready(None) = r {
            self.idx = NONE;
        }
        r
    }
}

impl MultiOp {
    /// Ask the kernel to end the request. Results it already produced, and
    /// the final one, still arrive through [`poll_next`](Self::poll_next),
    /// so nothing received is lost. Only io_uring keeps a request armed;
    /// elsewhere each request ends after one result, so there is nothing
    /// to cancel.
    pub(crate) fn cancel(&mut self) {
        if self.idx == NONE {
            return;
        }
        let idx = self.idx;
        crate::runtime::try_with_driver(|d| {
            if !d.is_uring() {
                return;
            }
            if !matches!(d.slot(idx).state, SlotState::Multi { done: false, .. }) {
                return;
            }
            let mut sqe = io_uring_sqe::new(IORING_OP_ASYNC_CANCEL, -1);
            sqe.addr = idx as u64;
            sqe.user_data = UD_IGNORE;
            sqe.flags = IOSQE_CQE_SKIP_SUCCESS;
            d.push(&sqe);
        });
    }
}

impl Drop for MultiOp {
    fn drop(&mut self) {
        if self.idx == NONE {
            return;
        }
        let idx = self.idx;
        crate::runtime::try_with_driver(|d| {
            let pool = d.pool.clone();
            let slot = d.slot(idx);
            let fd = slot.result_is_fd;
            let (queue, done) = match std::mem::replace(&mut slot.state, SlotState::MultiOrphan) {
                SlotState::Multi { queue, done, .. } => (queue, done),
                // Never happens (see `poll_next`); leave a slot that is
                // not ours as it was.
                other => {
                    slot.state = other;
                    return;
                }
            };
            let mut queue = queue;
            for (res, flags, placed) in queue.drain(..) {
                release_item(pool.as_deref(), fd, res, flags, placed);
            }
            slot.keep_queue(queue);
            if done {
                d.free_slot(idx);
            } else {
                let mut sqe = io_uring_sqe::new(IORING_OP_ASYNC_CANCEL, -1);
                sqe.addr = idx as u64;
                sqe.user_data = UD_IGNORE;
                sqe.flags = IOSQE_CQE_SKIP_SUCCESS;
                d.push(&sqe);
                d.submit_now();
            }
        });
    }
}

// ---------------------------------------------------------------------------
// Op: a future for one submitted operation
// ---------------------------------------------------------------------------

/// The result of a completed operation: the kernel's return value and flags.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Completion {
    pub(crate) res: i32,
    #[allow(dead_code)]
    pub(crate) flags: u32,
}

impl Completion {
    /// The completion of an operation started outside a runtime.
    pub(crate) const NO_RUNTIME: Completion = Completion {
        res: i32::MIN,
        flags: 0,
    };

    pub(crate) fn result(&self) -> io::Result<u32> {
        if self.res == i32::MIN {
            Err(crate::runtime::no_runtime_error())
        } else if self.res < 0 {
            Err(io::Error::from_raw_os_error(-self.res))
        } else {
            Ok(self.res as u32)
        }
    }
}

/// An in-flight operation that owns the resources the kernel uses (`T`).
///
/// If the future is dropped before the kernel finishes, `T` moves into the
/// slot and a cancellation is submitted, so the kernel never writes into
/// freed memory.
pub(crate) struct Op<T: 'static> {
    idx: u32,
    data: Option<T>,
    _not_send: PhantomData<*const ()>,
}

impl<T: 'static> Op<T> {
    /// Allocate a slot, let `build` fill the SQE (it may use the slot's
    /// scratch space), and queue it.
    ///
    /// Outside a runtime the operation is not started: awaiting it yields
    /// an error ("not inside a kinetio runtime") and hands `data` back.
    pub(crate) fn submit(data: T, build: impl FnOnce(&mut T, &mut Slot) -> io_uring_sqe) -> Op<T> {
        let mut data = Some(data);
        let idx = crate::runtime::try_with_driver(|d| {
            let idx = d.alloc_slot();
            if let Some(data) = data.as_mut() {
                let mut sqe = build(data, d.slot(idx));
                sqe.user_data = idx as u64;
                d.push(&sqe);
            }
            idx
        });
        Op {
            idx: idx.unwrap_or(NOT_STARTED),
            data,
            _not_send: PhantomData,
        }
    }

    /// The slot's scratch memory. Slots never move. It stays valid until a later submission
    /// reuses the slot, so it can be read right after the op completes. Null for an
    /// operation that was not started (which completes with an error, so callers that read
    /// the scratch only after a success never look at it).
    pub(crate) fn scratch_ptr(&self) -> *const Scratch {
        let idx = self.idx;
        if idx >= NOT_STARTED {
            return std::ptr::null();
        }
        crate::runtime::try_with_driver(|d| d.slot(idx).scratch() as *const Scratch)
            .unwrap_or(std::ptr::null())
    }

    pub(crate) fn scratch_addr(&self) -> *const SockAddrBuf {
        let idx = self.idx;
        if idx >= NOT_STARTED {
            return std::ptr::null();
        }
        crate::runtime::try_with_driver(|d| d.slot(idx).scratch().addr.get() as *const SockAddrBuf)
            .unwrap_or(std::ptr::null())
    }

    /// The result of an operation that was not started.
    fn not_started(&mut self) -> Option<(Completion, T)> {
        if self.idx != NOT_STARTED {
            return None;
        }
        let data = self.data.take()?;
        self.idx = NONE;
        Some((Completion::NO_RUNTIME, data))
    }
}

// `T` is never pinned: the kernel uses the memory `T` points to (whose
// address `IoBuf` guarantees to be stable across moves), never `T` itself,
// and an orphaned op moves `T` into its slot anyway.
impl<T: 'static> Unpin for Op<T> {}

impl<T: 'static> Op<T> {
    /// What the operation owns, while it is in flight.
    pub(crate) fn data(&self) -> Option<&T> {
        self.data.as_ref()
    }

    /// The result if the request has completed, without asking to be woken
    /// when it does.
    pub(crate) fn try_take(&mut self) -> Option<(Completion, T)> {
        let idx = self.idx;
        if idx >= NOT_STARTED {
            return self.not_started();
        }
        let c = crate::runtime::try_with_driver(|d| match d.slot(idx).state {
            SlotState::Done { res, flags } => {
                d.free_slot(idx);
                Some(Completion { res, flags })
            }
            _ => None,
        })??;
        self.idx = NONE;
        Some((c, self.data.take()?))
    }
}

impl<T: 'static> Future for Op<T> {
    type Output = (Completion, T);

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let idx = this.idx;
        if idx >= NOT_STARTED {
            // Not started (ready at once), or already finished (a future
            // polled again after completing stays pending).
            return match this.not_started() {
                Some(r) => Poll::Ready(r),
                None => Poll::Pending,
            };
        }
        let mut turn_over = false;
        let done = crate::runtime::try_with_driver_and_turn(|d, turn| {
            let slot = d.slot(idx);
            match &mut slot.state {
                SlotState::Done { .. } if !turn.take() => {
                    turn_over = true;
                    None
                }
                SlotState::Done { res, flags } => {
                    let c = Completion {
                        res: *res,
                        flags: *flags,
                    };
                    d.free_slot(idx);
                    Some(c)
                }
                SlotState::Pending { waker } | SlotState::ZcWait { waker, .. } => {
                    match waker {
                        Some(w) if w.will_wake(cx.waker()) => {}
                        _ => *waker = Some(cx.waker().clone()),
                    }
                    None
                }
                // Never happens: only this op frees or orphans its slot.
                // Report it as cancelled without touching the slot.
                _ => Some(Completion {
                    res: -sys::ECANCELED,
                    flags: 0,
                }),
            }
        })
        // Polled outside its runtime: nothing can complete here.
        .flatten();
        if turn_over {
            // The result stays in the slot for the task's next turn.
            cx.waker().wake_by_ref();
        }
        match (done, this.data.take()) {
            (Some(c), Some(data)) => {
                this.idx = NONE;
                Poll::Ready((c, data))
            }
            (_, data) => {
                this.data = data;
                Poll::Pending
            }
        }
    }
}

impl<T: 'static> Drop for Op<T> {
    fn drop(&mut self) {
        if self.idx >= NOT_STARTED {
            return;
        }
        let idx = self.idx;
        let mut data = self.data.take();
        crate::runtime::try_with_driver(|d| {
            let slot = d.slot(idx);
            match slot.state {
                SlotState::Done { .. } => {
                    d.free_slot(idx);
                    drop(data.take());
                }
                _ => {
                    let keep = if std::mem::size_of::<T>() == 0 {
                        None
                    } else {
                        data.take().map(Keep::new)
                    };
                    slot.state = SlotState::Orphan { _keep: keep };
                    let mut sqe = io_uring_sqe::new(IORING_OP_ASYNC_CANCEL, -1);
                    sqe.addr = idx as u64;
                    sqe.user_data = UD_IGNORE;
                    sqe.flags = IOSQE_CQE_SKIP_SUCCESS;
                    d.push(&sqe);
                    // Submit the cancel on its own, now. If it shares a batch
                    // with a new request on the same socket, the kernel can
                    // leave the new request waiting forever (accept on 6.x).
                    // Cancellation is the cold path, so one syscall is fine.
                    d.submit_now();
                }
            }
        });
        if let Some(data) = data {
            // No runtime on this thread (or its driver is busy): we cannot
            // know whether the kernel is done with the data, so leak it
            // rather than let the kernel write into freed memory.
            std::mem::forget(data);
        }
    }
}

/// Hand one completion to the operation in its slot: wake the task that
/// waits for it, queue it for a multishot request, or release an orphaned
/// operation's resources.
fn deliver(
    chunks: &mut [Box<[Slot]>],
    free: &mut u32,
    in_flight: &mut usize,
    pool: Option<&BufPool>,
    cqe: &io_uring_cqe,
) {
    let ud = cqe.user_data;
    if ud >= UD_EVENTFD {
        return;
    }
    let i = ud as usize;
    // `ud` is a slot index we put in the SQE ourselves and slots are never
    // removed, so this always finds the slot; the checked lookup costs a
    // compare and keeps a stray completion from touching other memory.
    let Some(slot) = chunks.get_mut(i / CHUNK).and_then(|c| c.get_mut(i % CHUNK)) else {
        return;
    };
    match &mut slot.state {
        SlotState::Multi { waker, queue, done } => {
            // Work out where the data starts now, in completion
            // order: with incremental buffers several receives
            // share one buffer, and their tasks may run in any
            // order.
            let placed = match pool {
                Some(p) if cqe.flags & IORING_CQE_F_BUFFER != 0 => p.place(
                    (cqe.flags >> IORING_CQE_BUFFER_SHIFT) as u16,
                    cqe.res.max(0) as u32,
                    cqe.flags & IORING_CQE_F_BUF_MORE != 0,
                ),
                _ => NO_OFF,
            };
            queue.push_back((cqe.res, cqe.flags, placed));
            if cqe.flags & IORING_CQE_F_MORE == 0 {
                *done = true;
            }
            if let Some(w) = waker.take() {
                w.wake();
            }
            return;
        }
        SlotState::MultiOrphan => {
            release_item(pool, slot.result_is_fd, cqe.res, cqe.flags, NO_OFF);
            if cqe.flags & IORING_CQE_F_MORE == 0 {
                slot.state = SlotState::Free { next: *free };
                *free = ud as u32;
                *in_flight -= 1;
            }
            return;
        }
        SlotState::ZcWait { res, waker } => {
            // The notification: the kernel is done with the buffer.
            if cqe.flags & IORING_CQE_F_NOTIF != 0 {
                let res = *res;
                if let Some(w) = waker.take() {
                    w.wake();
                }
                slot.state = SlotState::Done { res, flags: 0 };
            }
            return;
        }
        SlotState::Pending { waker } if cqe.flags & IORING_CQE_F_MORE != 0 => {
            // First half of a zero-copy send: keep waiting.
            let waker = waker.take();
            slot.state = SlotState::ZcWait {
                res: cqe.res,
                waker,
            };
            return;
        }
        // An orphaned zero-copy send: wait for the notification.
        SlotState::Orphan { .. } if cqe.flags & IORING_CQE_F_MORE != 0 => return,
        _ => {}
    }
    match std::mem::replace(
        &mut slot.state,
        SlotState::Done {
            res: cqe.res,
            flags: cqe.flags,
        },
    ) {
        SlotState::Pending { waker } => {
            if let Some(w) = waker {
                w.wake();
            }
        }
        SlotState::Orphan { .. } => {
            if slot.result_is_fd && cqe.res >= 0 {
                sys::close(cqe.res);
            }
            // Nobody waits: release the slot and the kept data.
            slot.state = SlotState::Free { next: *free };
            *free = ud as u32;
            *in_flight -= 1;
        }
        other => slot.state = other,
    }
}

/// Close a file descriptor through the ring, batched with other submissions.
/// Falls back to a direct `close` outside a runtime.
pub(crate) fn close_fd(fd: i32) {
    let queued = crate::runtime::try_with_driver(|d| {
        let mut sqe = io_uring_sqe::new(IORING_OP_CLOSE, fd);
        sqe.user_data = UD_IGNORE;
        sqe.flags = IOSQE_CQE_SKIP_SUCCESS;
        d.push(&sqe);
    });
    if queued.is_none() {
        sys::close(fd);
    }
}

/// Forget what this core knows about `fd`, which has no operation waiting
/// and now belongs to another core, or to code that does not use kinetio.
#[cfg(unix)]
pub(crate) fn forget_fd(fd: i32) {
    crate::runtime::try_with_driver(|d| d.epoll_forget(fd));
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;

    /// An operation the kernel never received is finished locally with the
    /// error, as a completion would, so its task wakes with an error.
    #[test]
    fn complete_locally_finishes_the_slot_with_the_error() {
        for kind in [DriverKind::IoUring, DriverKind::Epoll] {
            let efd = sys::notifier().unwrap();
            let Ok(mut d) = Driver::new(64, efd, kind) else {
                continue; // io_uring blocked here
            };
            let idx = d.alloc_slot();
            let in_flight = d.in_flight();
            let mut sqe = io_uring_sqe::new(IORING_OP_NOP, -1);
            sqe.user_data = idx as u64;
            d.complete_locally(&sqe, sys::ENOMEM);
            match d.slot(idx).state {
                SlotState::Done { res, .. } => assert_eq!(res, -sys::ENOMEM),
                _ => panic!("slot not completed"),
            }
            // Freed by its owner, as `Op::poll` would.
            d.free_slot(idx);
            assert_eq!(d.in_flight(), in_flight - 1);

            // An eventfd read that could not be queued is simply re-armed later.
            d.eventfd_armed = true;
            let mut ev = io_uring_sqe::new(IORING_OP_READ, efd);
            ev.user_data = UD_EVENTFD;
            d.complete_locally(&ev, sys::ENOMEM);
            assert!(!d.eventfd_armed);

            d.note_error(&io::Error::from_raw_os_error(sys::ENOMEM));
            assert_eq!(d.errors, 1);
            assert_eq!(d.last_error, Some(sys::ENOMEM));
            drop(d);
            sys::close(efd);
        }
    }

    /// The free list is never corrupt, but if its head were in use the
    /// slab grows instead of handing that slot out twice.
    #[test]
    fn alloc_slot_skips_a_bad_free_list() {
        let efd = sys::notifier().unwrap();
        let mut d = Driver::new(64, efd, DriverKind::Epoll).unwrap();
        let head = d.free;
        d.slot(head).state = SlotState::Pending { waker: None };
        let chunks = d.chunks.len();
        let idx = d.alloc_slot();
        assert_ne!(idx, head);
        assert_eq!(d.chunks.len(), chunks + 1);
        drop(d);
        sys::close(efd);
    }
}
