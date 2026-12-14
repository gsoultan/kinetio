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

pub(crate) mod epoll;
pub(crate) mod ring;

use std::any::Any;
use std::cell::UnsafeCell;
use std::future::Future;
use std::io;
use std::marker::PhantomData;
use std::pin::Pin;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use crate::sys::{self, uring::*, SockAddrBuf};
use epoll::Epoll;
use ring::Ring;

/// Which kernel interface a core uses for I/O.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum DriverKind {
    /// io_uring when the kernel allows it, epoll otherwise. The environment
    /// variable `KINETIO_DRIVER` (`io_uring` or `epoll`) overrides this.
    #[default]
    Auto,
    /// io_uring only; building a runtime fails without it.
    IoUring,
    /// epoll, even where io_uring is available.
    Epoll,
}

enum Backend {
    Uring(Ring),
    Epoll(Epoll),
}

const CHUNK: usize = 1024;
/// CQEs with this user_data carry nothing we wait for.
const UD_IGNORE: u64 = u64::MAX;
/// The internal eventfd read used for cross-thread wakeups.
const UD_EVENTFD: u64 = u64::MAX - 1;
const NONE: u32 = u32::MAX;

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
        _keep: Option<Box<dyn Any>>,
    },
}

pub(crate) struct Slot {
    state: SlotState,
    /// Scratch memory with a stable address for the kernel to read or write.
    pub(crate) addr: UnsafeCell<SockAddrBuf>,
    pub(crate) addrlen: UnsafeCell<u32>,
    /// The op returns a new fd (accept). If it completes after its future
    /// was dropped, close that fd instead of leaking it.
    pub(crate) result_is_fd: bool,
    /// epoll backend: the operation to (re)attempt when the fd is ready.
    sqe: io_uring_sqe,
    /// epoll backend: a non-blocking connect is in progress.
    connecting: bool,
    /// epoll backend: next slot waiting on the same fd and direction.
    next_waiter: u32,
}

pub(crate) struct Driver {
    backend: Backend,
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
}

impl Driver {
    pub(crate) fn new(entries: u32, eventfd: i32, kind: DriverKind) -> io::Result<Driver> {
        let kind = match (kind, std::env::var("KINETIO_DRIVER").as_deref()) {
            (DriverKind::Auto, Ok("epoll")) => DriverKind::Epoll,
            (DriverKind::Auto, Ok("io_uring" | "iouring" | "uring")) => DriverKind::IoUring,
            (k, _) => k,
        };
        let backend = match kind {
            DriverKind::IoUring => Backend::Uring(Ring::new(entries)?),
            DriverKind::Epoll => Backend::Epoll(Epoll::new(eventfd)?),
            DriverKind::Auto => match Ring::new(entries) {
                Ok(r) => Backend::Uring(r),
                Err(_) => Backend::Epoll(Epoll::new(eventfd)?),
            },
        };
        let mut d = Driver {
            backend,
            chunks: Vec::with_capacity(64),
            free: NONE,
            in_flight: 0,
            eventfd,
            eventfd_buf: Box::new(0),
            eventfd_armed: false,
            completions: 0,
            parks: 0,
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
                addr: UnsafeCell::new(SockAddrBuf::zeroed()),
                addrlen: UnsafeCell::new(0),
                result_is_fd: false,
                sqe: io_uring_sqe::new(0, -1),
                connecting: false,
                next_waiter: NONE,
            })
            .collect();
        self.chunks.push(chunk);
        self.free = base;
    }

    #[inline]
    pub(crate) fn slot(&mut self, idx: u32) -> &mut Slot {
        let i = idx as usize;
        unsafe {
            self.chunks
                .get_unchecked_mut(i / CHUNK)
                .get_unchecked_mut(i % CHUNK)
        }
    }

    #[inline]
    fn alloc_slot(&mut self) -> u32 {
        if self.free == NONE {
            self.grow();
        }
        let idx = self.free;
        let slot = self.slot(idx);
        let next = match slot.state {
            SlotState::Free { next } => next,
            _ => unreachable!("corrupt slot free list"),
        };
        slot.state = SlotState::Pending { waker: None };
        slot.result_is_fd = false;
        slot.connecting = false;
        self.free = next;
        self.in_flight += 1;
        idx
    }

    #[inline]
    fn free_slot(&mut self, idx: u32) {
        let next = self.free;
        self.slot(idx).state = SlotState::Free { next };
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
        }
    }

    #[cold]
    fn flush_full(&mut self, sqe: &io_uring_sqe) {
        loop {
            let Backend::Uring(ring) = &mut self.backend else {
                unreachable!()
            };
            if let Err(e) = ring.submit() {
                panic!("io_uring submit failed: {e}");
            }
            self.reap();
            let Backend::Uring(ring) = &mut self.backend else {
                unreachable!()
            };
            if ring.push(sqe) {
                return;
            }
        }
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
        }
        Ok(())
    }

    /// Flush submissions and sleep until an event or the timeout.
    pub(crate) fn park(&mut self, timeout: Option<Duration>) -> io::Result<()> {
        match &mut self.backend {
            Backend::Uring(_) => {
                self.arm_eventfd();
                let Backend::Uring(ring) = &mut self.backend else {
                    unreachable!()
                };
                if timeout == Some(Duration::ZERO) || ring.has_completions() {
                    ring.submit()?;
                } else {
                    self.parks += 1;
                    ring.submit_and_wait(timeout)?;
                }
                self.reap();
            }
            Backend::Epoll(_) => {
                if timeout != Some(Duration::ZERO) {
                    self.parks += 1;
                }
                self.epoll_wait(timeout)?;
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
        let mut eventfd_fired = false;
        let mut total = 0;
        loop {
            let n = ring.reap(|cqe| {
                let ud = cqe.user_data;
                if ud >= UD_EVENTFD {
                    if ud == UD_EVENTFD {
                        eventfd_fired = true;
                    }
                    return;
                }
                let i = ud as usize;
                let slot = unsafe {
                    chunks
                        .get_unchecked_mut(i / CHUNK)
                        .get_unchecked_mut(i % CHUNK)
                };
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
            });
            total += n;
            if n == 0 {
                break;
            }
        }
        if eventfd_fired {
            self.eventfd_armed = false;
            crate::runtime::eventfd_drained();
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
            Backend::Epoll(_) => -1,
        }
    }

    pub(crate) fn kind_name(&self) -> &'static str {
        match &self.backend {
            Backend::Uring(_) => "io_uring",
            Backend::Epoll(_) => "epoll",
        }
    }

    pub(crate) fn uses_defer_taskrun(&self) -> bool {
        match &self.backend {
            Backend::Uring(r) => r.uses_defer_taskrun(),
            Backend::Epoll(_) => false,
        }
    }

    pub(crate) unsafe fn register_buffers(&self, iovecs: &[iovec]) -> io::Result<()> {
        match &self.backend {
            Backend::Uring(r) => r.register_buffers(iovecs),
            Backend::Epoll(_) => Err(io::ErrorKind::Unsupported.into()),
        }
    }

    /// Cancel everything in flight and wait for the kernel to let go of it.
    pub(crate) fn shutdown(&mut self) {
        if let Backend::Epoll(_) = self.backend {
            // Nothing is in the kernel's hands: just fail the waiters.
            for idx in 0..(self.chunks.len() * CHUNK) as u32 {
                if matches!(
                    self.slot(idx).state,
                    SlotState::Pending { .. } | SlotState::Orphan { .. }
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
                    SlotState::Pending { .. } | SlotState::Orphan { .. }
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
                    SlotState::Pending { .. } | SlotState::Orphan { .. }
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
    pub(crate) fn result(&self) -> io::Result<u32> {
        if self.res < 0 {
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
    pub(crate) fn submit(data: T, build: impl FnOnce(&mut T, &mut Slot) -> io_uring_sqe) -> Op<T> {
        crate::runtime::with_driver(|d| {
            let idx = d.alloc_slot();
            let mut data = data;
            let mut sqe = build(&mut data, d.slot(idx));
            sqe.user_data = idx as u64;
            d.push(&sqe);
            Op {
                idx,
                data: Some(data),
                _not_send: PhantomData,
            }
        })
    }

    /// Address of this op's slot scratch space. Slots never move.
    pub(crate) fn scratch_addr(&self) -> *const SockAddrBuf {
        let idx = self.idx;
        crate::runtime::with_driver(|d| d.slot(idx).addr.get() as *const SockAddrBuf)
    }
}

impl<T: 'static> Future for Op<T> {
    type Output = (Completion, T);

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = unsafe { self.get_unchecked_mut() };
        let idx = this.idx;
        let done = crate::runtime::with_driver(|d| {
            let slot = d.slot(idx);
            match &mut slot.state {
                SlotState::Done { res, flags } => {
                    let c = Completion {
                        res: *res,
                        flags: *flags,
                    };
                    d.free_slot(idx);
                    Some(c)
                }
                SlotState::Pending { waker } => {
                    match waker {
                        Some(w) if w.will_wake(cx.waker()) => {}
                        _ => *waker = Some(cx.waker().clone()),
                    }
                    None
                }
                _ => unreachable!("op polled in invalid state"),
            }
        });
        match done {
            Some(c) => {
                this.idx = NONE;
                Poll::Ready((c, this.data.take().expect("op polled after completion")))
            }
            None => Poll::Pending,
        }
    }
}

impl<T: 'static> Drop for Op<T> {
    fn drop(&mut self) {
        if self.idx == NONE {
            return;
        }
        let idx = self.idx;
        let data = self.data.take();
        let ok = crate::runtime::try_with_driver(|d| {
            let slot = d.slot(idx);
            match slot.state {
                SlotState::Done { .. } => {
                    d.free_slot(idx);
                    drop(data);
                }
                _ => {
                    let keep: Option<Box<dyn Any>> = if std::mem::size_of::<T>() == 0 {
                        None
                    } else {
                        data.map(|t| Box::new(t) as Box<dyn Any>)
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
        if ok.is_none() {
            // No runtime on this thread: we cannot know whether the kernel is
            // done with the data, so leak it rather than risk corruption.
        }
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
