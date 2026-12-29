//! The epoll backend, for kernels or sandboxes without io_uring.
//!
//! Operations still arrive as SQEs. Each one is attempted right away with a
//! non-blocking syscall; only if it would block is its slot queued on the
//! fd, to be retried when epoll reports the fd ready. Every fd is registered
//! once, edge-triggered for both directions, so steady-state I/O costs the
//! syscall itself plus one `epoll_wait` per batch of ready fds, and no
//! `epoll_ctl` calls.
//!
//! Like the io_uring backend this allocates nothing per operation: waiters
//! are intrusive lists threaded through the driver's slot slab, and the fd
//! table only grows when a higher fd number shows up.
//!
//! On macOS the same backend runs on kqueue: each fd gets edge-triggered
//! (`EV_CLEAR`) read and write filters once, and the core sleeps in
//! `kevent`. Only the small `os` module below differs between the two.

use super::{Backend, Driver, SlotState, NONE, UD_EVENTFD};
use crate::sys::{self, uring::*};
use os::Event;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering::*};
use std::time::Duration;

/// What one readiness event says.
enum Ready {
    /// The core's wakeup notifier fired.
    Wake,
    /// `fd` may be readable and/or writable now.
    Fd { fd: i32, read: bool, write: bool },
}

/// epoll: one edge-triggered registration per fd for both directions, and
/// the eventfd in the set, level-triggered, for wakeups.
#[cfg(target_os = "linux")]
mod os {
    use super::Ready;
    use crate::sys;
    use std::io;
    use std::time::Duration;

    pub(super) type Event = sys::epoll_event;

    pub(super) fn empty_event() -> Event {
        Event::default()
    }

    /// The epoll instance, with the eventfd in it.
    pub(super) fn create(eventfd: i32) -> io::Result<i32> {
        let epfd = sys::epoll_create()?;
        let setup = sys::set_nonblocking(eventfd)
            .and_then(|_| sys::epoll_ctl(epfd, sys::EPOLL_CTL_ADD, eventfd, sys::EPOLLIN));
        if let Err(e) = setup {
            sys::close(epfd);
            return Err(e);
        }
        Ok(epfd)
    }

    pub(super) fn destroy(epfd: i32) {
        sys::close(epfd);
    }

    /// Watch `fd` in both directions, edge-triggered. An event follows for
    /// what is ready already, also when this is done again.
    pub(super) fn register(epfd: i32, fd: i32, again: bool) -> io::Result<()> {
        let ev = sys::EPOLLIN | sys::EPOLLOUT | sys::EPOLLRDHUP | sys::EPOLLET;
        let (likely, other, mistaken) = if again {
            (sys::EPOLL_CTL_MOD, sys::EPOLL_CTL_ADD, sys::ENOENT)
        } else {
            (sys::EPOLL_CTL_ADD, sys::EPOLL_CTL_MOD, sys::EEXIST)
        };
        match sys::epoll_ctl(epfd, likely, fd, ev) {
            Err(e) if e.raw_os_error() == Some(mistaken) => sys::epoll_ctl(epfd, other, fd, ev),
            r => r,
        }
    }

    pub(super) fn wait(
        epfd: i32,
        events: &mut [Event],
        timeout: Option<Duration>,
        have_pwait2: &mut bool,
    ) -> io::Result<usize> {
        sys::epoll_wait(epfd, events, timeout, have_pwait2)
    }

    pub(super) fn decode(ev: &Event, eventfd: i32) -> Ready {
        let (events, fd) = (ev.events, ev.data as i32);
        if fd == eventfd {
            let mut buf = 0u64;
            // SAFETY: `buf` is a live 8-byte local, the size an eventfd read needs.
            unsafe { sys::raw_read(fd, &mut buf as *mut u64 as *mut u8, 8) };
            return Ready::Wake;
        }
        Ready::Fd {
            fd,
            read: events & (sys::EPOLLIN | sys::EPOLLHUP | sys::EPOLLERR | sys::EPOLLRDHUP) != 0,
            write: events & (sys::EPOLLOUT | sys::EPOLLHUP | sys::EPOLLERR) != 0,
        }
    }
}

/// kqueue: read and write filters per fd, both `EV_CLEAR` (edge-triggered).
/// The kqueue is the core's notifier, which already carries the
/// `EVFILT_USER` wakeup event, so it belongs to the runtime, not to us.
#[cfg(any(target_os = "macos", target_os = "freebsd"))]
mod os {
    use super::Ready;
    use crate::sys::{self, kevent};
    use std::io;
    use std::time::Duration;

    pub(super) type Event = kevent;

    pub(super) fn empty_event() -> Event {
        kevent::new(0, 0, 0, 0)
    }

    pub(super) fn create(kqueue: i32) -> io::Result<i32> {
        Ok(kqueue)
    }

    pub(super) fn destroy(_kqueue: i32) {}

    /// Watch `fd` in both directions, edge-triggered. An event follows for
    /// what is ready already, also when this is done again. A descriptor
    /// that cannot be watched for writing but can be read without an offset
    /// (a kqueue, as `kinetio::signal` uses) is watched for reading only.
    /// Fails for regular files: kqueue would call them readable whenever
    /// the offset is short of the end, so they are not watched at all.
    pub(super) fn register(kq: i32, fd: i32, _again: bool) -> io::Result<()> {
        let flags = sys::EV_ADD | sys::EV_CLEAR;
        let read = kevent::new(fd as usize, sys::EVFILT_READ, flags, 0);
        let changes = [read, kevent::new(fd as usize, sys::EVFILT_WRITE, flags, 0)];
        let r = sys::kevent_change(kq, &changes);
        if r.is_err() {
            if !sys::is_seekable(fd) && sys::kevent_change(kq, &[read]).is_ok() {
                return Ok(());
            }
            let del = kevent::new(fd as usize, sys::EVFILT_READ, sys::EV_DELETE, 0);
            let _ = sys::kevent_change(kq, &[del]);
        }
        r
    }

    pub(super) fn wait(
        kq: i32,
        events: &mut [Event],
        timeout: Option<Duration>,
        _unused: &mut bool,
    ) -> io::Result<usize> {
        sys::kevent_wait(kq, events, timeout)
    }

    pub(super) fn decode(ev: &Event, _kq: i32) -> Ready {
        match ev.filter {
            sys::EVFILT_READ => Ready::Fd {
                fd: ev.ident as i32,
                read: true,
                write: ev.flags & sys::EV_ERROR != 0,
            },
            sys::EVFILT_WRITE => Ready::Fd {
                fd: ev.ident as i32,
                read: ev.flags & sys::EV_ERROR != 0,
                write: true,
            },
            // EVFILT_USER: a wakeup. `EV_CLEAR` already re-armed it.
            _ => Ready::Wake,
        }
    }
}

const EVENTS: usize = 256;
/// When tasks keep the core busy, look for I/O every this many ticks.
const POLL_EVERY: u32 = 16;

/// How often the descriptor with a number was closed, wherever that was. A
/// core watches a descriptor once and remembers that; the system gives the
/// number of a closed one to the next. A core that closes a socket forgets
/// it, but sockets are also closed outside of runtimes and on other cores.
/// Without this, the next socket with that number would seem to be watched
/// already, and an operation on it would wait for ever.
///
/// Numbers too large for the table share a place with smaller ones. The worst
/// that does is that a core asks the system to watch a socket once more.
static CLOSED: [AtomicU32; 1 << 16] = [const { AtomicU32::new(0) }; 1 << 16];
/// Whether any core ever used this backend, so that `CLOSED` matters.
static IN_USE: AtomicBool = AtomicBool::new(false);

/// `fd` is about to be closed, or to leave kinetio. To be called before that,
/// while the number cannot belong to anything new yet.
#[inline]
pub(super) fn closing(fd: i32) {
    if IN_USE.load(Relaxed) {
        times_closed(fd).fetch_add(1, Release);
    }
}

#[inline]
fn times_closed(fd: i32) -> &'static AtomicU32 {
    &CLOSED[fd as usize % CLOSED.len()]
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FdState {
    /// Never seen.
    Unknown,
    /// Known to be non-blocking (we accepted it with `SOCK_NONBLOCK`).
    NonBlocking,
    /// Non-blocking and in the epoll set.
    Registered,
    /// epoll refuses it (a regular file): operations never wait.
    Unpollable,
}

/// What is known about one direction of a descriptor. The system tells of a
/// change only once, so `Blocked` must never be a guess: whoever finds that
/// waits for an event, and would wait for ever if none came.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Readiness {
    /// Operations would block, and an event follows when that changes.
    Blocked,
    /// There was an event, and nobody has acted on it yet.
    News,
    /// Anything is possible. Operations are tried, and to wait for readiness
    /// is to ask the system how things are.
    Unknown,
}

#[derive(Clone, Copy)]
struct FdEntry {
    state: FdState,
    read: Readiness,
    write: Readiness,
    /// `times_closed` when `state` was set. If the count has moved on since,
    /// the number may belong to something else now.
    closed: u32,
    read_head: u32,
    read_tail: u32,
    write_head: u32,
    write_tail: u32,
}

const EMPTY: FdEntry = FdEntry {
    state: FdState::Unknown,
    read: Readiness::Unknown,
    write: Readiness::Unknown,
    closed: 0,
    read_head: NONE,
    read_tail: NONE,
    write_head: NONE,
    write_tail: NONE,
};

pub(crate) struct Epoll {
    epfd: i32,
    eventfd: i32,
    events: Box<[Event]>,
    fds: Vec<FdEntry>,
    have_pwait2: bool,
    ticks: u32,
}

impl Epoll {
    /// `eventfd` is the core's notifier: an eventfd on Linux, which goes
    /// into the epoll set, or on macOS the kqueue this backend uses.
    pub(crate) fn new(eventfd: i32) -> io::Result<Epoll> {
        let epfd = os::create(eventfd)?;
        IN_USE.store(true, Relaxed);
        Ok(Epoll {
            epfd,
            eventfd,
            events: vec![os::empty_event(); EVENTS].into_boxed_slice(),
            fds: vec![EMPTY; 1024],
            have_pwait2: true,
            ticks: 0,
        })
    }

    /// Whether a busy core should check for I/O on this tick.
    #[inline]
    pub(crate) fn should_poll(&mut self) -> bool {
        self.ticks = self.ticks.wrapping_add(1);
        self.ticks % POLL_EVERY == 0
    }

    /// The entry for `fd`, growing the table to hold it. `None` for a
    /// negative fd, which no operation can wait on.
    #[inline]
    fn entry(&mut self, fd: i32) -> Option<&mut FdEntry> {
        let i = usize::try_from(fd).ok()?;
        if i >= self.fds.len() {
            self.fds.resize((i + 1).next_power_of_two(), EMPTY);
        }
        self.fds.get_mut(i)
    }

    /// A copy of `fd`'s entry, if it has one.
    #[inline]
    fn get(&self, fd: i32) -> Option<FdEntry> {
        self.fds.get(usize::try_from(fd).ok()?).copied()
    }

    /// Make `fd` non-blocking and add it to the epoll set, once.
    /// Returns false when the fd cannot be polled.
    #[inline]
    fn ensure(&mut self, fd: i32) -> bool {
        if fd < 0 {
            return false;
        }
        let epfd = self.epfd;
        let Some(e) = self.entry(fd) else {
            return false;
        };
        let closed = times_closed(fd).load(Acquire);
        if e.closed != closed {
            e.closed = closed;
            e.state = FdState::Unknown;
        }
        match e.state {
            FdState::Registered => true,
            FdState::Unpollable => false,
            s => {
                if s == FdState::Unknown {
                    let _ = sys::set_nonblocking(fd);
                }
                let r = os::register(epfd, fd, false);
                e.read = Readiness::Unknown;
                e.write = Readiness::Unknown;
                e.state = if r.is_ok() {
                    FdState::Registered
                } else {
                    FdState::Unpollable
                };
                r.is_ok()
            }
        }
    }
}

impl Epoll {
    #[inline]
    fn readiness(&self, fd: i32, write: bool) -> Readiness {
        match self.get(fd) {
            Some(e) if write => e.write,
            Some(e) => e.read,
            None => Readiness::Unknown,
        }
    }

    #[inline]
    fn set_readiness(&mut self, fd: i32, write: bool, to: Readiness) {
        let Some(e) = usize::try_from(fd).ok().and_then(|i| self.fds.get_mut(i)) else {
            return;
        };
        if write {
            e.write = to;
        } else {
            e.read = to;
        }
    }

    /// Whether an operation on `fd` that starts now has to wait for an event
    /// first. The others are tried at once.
    #[inline]
    fn must_wait(&mut self, fd: i32, write: bool, opcode: u8) -> bool {
        match (self.readiness(fd, write), opcode) {
            // What was before a connection says nothing about that.
            (_, IORING_OP_CONNECT) => false,
            (Readiness::Blocked, _) => true,
            (Readiness::Unknown, IORING_OP_POLL_ADD) => self.ask(fd, write),
            _ => false,
        }
    }

    /// Have the system tell how things are with `fd`: an event follows if it
    /// is ready now or gets so later. False if the system refuses; whoever
    /// wanted to wait then learns why from the next attempt.
    fn ask(&mut self, fd: i32, write: bool) -> bool {
        let asked = os::register(self.epfd, fd, true).is_ok();
        if asked {
            self.set_readiness(fd, write, Readiness::Blocked);
        }
        asked
    }

    /// Somebody has just tried an operation on `fd` without the driver, and
    /// it would have blocked.
    #[inline]
    pub(crate) fn would_block(&mut self, fd: i32, write: bool) {
        // If this is the first the system hears of `fd`, it tells what has
        // changed since that attempt.
        if self.ensure(fd) {
            self.set_readiness(fd, write, Readiness::Blocked);
        }
    }
}

impl Drop for Epoll {
    fn drop(&mut self) {
        os::destroy(self.epfd);
    }
}

/// Whether an operation waits for the fd to become writable.
#[inline]
fn wants_write(sqe: &io_uring_sqe) -> bool {
    match sqe.opcode {
        IORING_OP_POLL_ADD => sqe.op_flags & POLLOUT != 0,
        op => matches!(
            op,
            IORING_OP_SEND
                | IORING_OP_SEND_ZC
                | IORING_OP_SENDMSG
                | IORING_OP_WRITE
                | IORING_OP_WRITE_FIXED
                | IORING_OP_CONNECT
        ),
    }
}

impl Driver {
    /// The readiness backend. Every caller runs on that backend (they are
    /// reached only from its arms in `driver/mod.rs`), so this is never
    /// `None` in practice; if it were, the helpers below do nothing.
    #[inline]
    fn ep(&mut self) -> Option<&mut Epoll> {
        match &mut self.backend {
            Backend::Epoll(e) => Some(e),
            _ => None,
        }
    }

    #[inline]
    fn ep_set(&mut self, fd: i32, write: bool, to: Readiness) {
        if let Some(ep) = self.ep() {
            ep.set_readiness(fd, write, to);
        }
    }

    #[inline]
    fn ep_entry(&mut self, fd: i32) -> Option<&mut FdEntry> {
        self.ep()?.entry(fd)
    }

    #[inline]
    fn ep_get(&mut self, fd: i32) -> Option<FdEntry> {
        self.ep()?.get(fd)
    }

    /// Run one submitted operation now, or queue it until its fd is ready.
    pub(super) fn epoll_submit(&mut self, sqe: &io_uring_sqe) {
        let ud = sqe.user_data;
        match sqe.opcode {
            IORING_OP_ASYNC_CANCEL => {
                if sqe.addr < UD_EVENTFD {
                    self.epoll_cancel(sqe.addr as u32);
                }
            }
            IORING_OP_CLOSE => {
                self.epoll_forget(sqe.fd);
                sys::close(sqe.fd);
                if ud < UD_EVENTFD {
                    self.epoll_complete(ud as u32, 0);
                }
            }
            IORING_OP_NOP => {
                if ud < UD_EVENTFD {
                    self.epoll_complete(ud as u32, 0);
                }
            }
            _ => {
                if ud >= UD_EVENTFD {
                    // Internal requests (the io_uring eventfd read) do not
                    // apply here: the eventfd sits in the epoll set.
                    return;
                }
                let idx = ud as u32;
                let fd = sqe.fd;
                self.slot(idx).sqe = *sqe;
                let pollable = self.ep().is_some_and(|ep| ep.ensure(fd));
                let write = wants_write(sqe);
                if pollable
                    && self
                        .ep()
                        .is_some_and(|ep| ep.must_wait(fd, write, sqe.opcode))
                {
                    self.epoll_enqueue(idx);
                    return;
                }
                let res = self.epoll_attempt(idx);
                if res == -sys::EAGAIN && pollable {
                    self.ep_set(fd, write, Readiness::Blocked);
                    self.epoll_enqueue(idx);
                } else {
                    self.epoll_complete(idx, res);
                }
            }
        }
    }

    /// Try the slot's operation once. Returns the result or `-errno`.
    fn epoll_attempt(&mut self, idx: u32) -> i32 {
        let s = self.slot(idx).sqe;
        let fd = s.fd;
        loop {
            // SAFETY: the SQE was built by an `Op`/`MultiOp` whose owned data
            // (or the slot's scratch, or the pool buffer picked below) keeps
            // every pointer in it valid for the sizes given until the slot
            // completes, which cannot happen before this attempt returns.
            let r: isize = unsafe {
                match s.opcode {
                    IORING_OP_RECV if s.flags & IOSQE_BUFFER_SELECT != 0 => {
                        // Emulated buffer selection with incremental use:
                        // receives fill the pool's current buffer one after
                        // another, and a buffer is only ever touched by an
                        // actual receive, never while a socket waits.
                        let Some(pool) = self.pool.clone() else {
                            return -sys::EINVAL;
                        };
                        let Some((bid, off, room)) = pool.fill_target() else {
                            return -sys::ENOBUFS;
                        };
                        let r = sys::raw_recv(
                            fd,
                            pool.ptr(bid).add(off as usize),
                            room as usize,
                            s.op_flags | sys::MSG_DONTWAIT,
                        );
                        if r > 0 {
                            let more = pool.filled(bid, off + r as u32);
                            // Remember the buffer for the completion flags.
                            let sqe = &mut self.slot(idx).sqe;
                            sqe.addr3 = (bid as u64 + 1) | ((more as u64) << 32);
                            // The data offset, unused by RECV otherwise.
                            sqe.pad2 = off as u64;
                        }
                        r
                    }
                    // A zero-length receive waits for data, as on io_uring.
                    // macOS would return 0 at once, which reads as end of
                    // stream, so peek at one byte to see whether any is
                    // there (or the stream has ended).
                    IORING_OP_RECV if s.len == 0 => {
                        let mut byte = 0u8;
                        match sys::raw_recv(
                            fd,
                            &mut byte,
                            1,
                            s.op_flags | sys::MSG_DONTWAIT | sys::MSG_PEEK,
                        ) {
                            r if r >= 0 => 0,
                            r => r,
                        }
                    }
                    IORING_OP_RECV => sys::raw_recv(
                        fd,
                        s.addr as *mut u8,
                        s.len as usize,
                        s.op_flags | sys::MSG_DONTWAIT,
                    ),
                    // Zero-copy has no readiness form: a plain send copies, and
                    // the buffer is free as soon as it returns.
                    IORING_OP_SEND | IORING_OP_SEND_ZC => sys::raw_send(
                        fd,
                        s.addr as *const u8,
                        s.len as usize,
                        s.op_flags | sys::MSG_DONTWAIT | sys::MSG_NOSIGNAL,
                    ),
                    IORING_OP_SENDMSG => sys::raw_sendmsg(
                        fd,
                        s.addr as *const sys::msghdr,
                        s.op_flags | sys::MSG_DONTWAIT | sys::MSG_NOSIGNAL,
                    ),
                    IORING_OP_RECVMSG => sys::raw_recvmsg(
                        fd,
                        s.addr as *mut sys::msghdr,
                        s.op_flags | sys::MSG_DONTWAIT,
                    ),
                    // An offset of -1 means "current position", as in io_uring;
                    // anything else is a positioned read unless the fd cannot
                    // seek (a socket or pipe).
                    IORING_OP_READ | IORING_OP_READ_FIXED => {
                        let p = s.addr as *mut u8;
                        match s.off {
                            u64::MAX => sys::raw_read(fd, p, s.len as usize),
                            off => match sys::raw_pread(fd, p, s.len as usize, off) {
                                r if r == -(sys::ESPIPE as isize) => {
                                    sys::raw_read(fd, p, s.len as usize)
                                }
                                r => r,
                            },
                        }
                    }
                    IORING_OP_WRITE | IORING_OP_WRITE_FIXED => {
                        let p = s.addr as *const u8;
                        match s.off {
                            u64::MAX => sys::raw_write(fd, p, s.len as usize),
                            off => match sys::raw_pwrite(fd, p, s.len as usize, off) {
                                r if r == -(sys::ESPIPE as isize) => {
                                    sys::raw_write(fd, p, s.len as usize)
                                }
                                r => r,
                            },
                        }
                    }
                    // The fd is ready now. What the caller does about that,
                    // the driver does not see.
                    IORING_OP_POLL_ADD => {
                        let write = s.op_flags & POLLOUT != 0;
                        self.ep_set(fd, write, Readiness::Unknown);
                        (if write { POLLOUT } else { POLLIN }) as isize
                    }
                    // Files are not pollable: these run right away.
                    IORING_OP_OPENAT => sys::raw_openat(fd, s.addr as *const u8, s.op_flags, s.len),
                    IORING_OP_FSYNC => sys::raw_fsync(fd, s.op_flags & IORING_FSYNC_DATASYNC != 0),
                    #[cfg(target_os = "linux")]
                    IORING_OP_RENAMEAT => sys::raw_rename(s.addr as *const u8, s.off as *const u8),
                    #[cfg(target_os = "linux")]
                    IORING_OP_UNLINKAT => sys::raw_unlinkat(fd, s.addr as *const u8, s.op_flags),
                    #[cfg(target_os = "linux")]
                    IORING_OP_MKDIRAT => sys::raw_mkdirat(fd, s.addr as *const u8, s.len),
                    #[cfg(target_os = "linux")]
                    IORING_OP_FALLOCATE => sys::raw_fallocate(fd, s.len, s.off, s.addr),
                    #[cfg(target_os = "linux")]
                    IORING_OP_SYNC_FILE_RANGE => {
                        sys::raw_sync_file_range(fd, s.off, u64::from(s.len), s.op_flags)
                    }
                    IORING_OP_ACCEPT => sys::raw_accept4(
                        fd,
                        s.addr as *mut u8,
                        s.off as *mut u32,
                        s.op_flags | sys::SOCK_NONBLOCK as u32,
                    ),
                    IORING_OP_CONNECT => {
                        if self.slot(idx).connecting {
                            match sys::getsockopt_int(fd, sys::SOL_SOCKET, sys::SO_ERROR) {
                                Ok(0) => 0,
                                Ok(err) => -(err as isize),
                                Err(e) => -(e.raw_os_error().unwrap_or(sys::EINVAL) as isize),
                            }
                        } else {
                            match sys::raw_connect(fd, s.addr as *const u8, s.off as u32) {
                                r if r == -(sys::EINPROGRESS as isize)
                                    || r == -(sys::EALREADY as isize) =>
                                {
                                    self.slot(idx).connecting = true;
                                    -(sys::EAGAIN as isize)
                                }
                                r => r,
                            }
                        }
                    }
                    _ => -(sys::EINVAL as isize),
                }
            };
            if r == -(sys::EINTR as isize) {
                continue;
            }
            if s.opcode == IORING_OP_ACCEPT && r >= 0 {
                let closed = times_closed(r as i32).load(Acquire);
                if let Some(e) = self.ep_entry(r as i32) {
                    e.closed = closed;
                    e.state = FdState::NonBlocking;
                }
            }
            return r as i32;
        }
    }

    fn epoll_enqueue(&mut self, idx: u32) {
        let (fd, write) = {
            let slot = self.slot(idx);
            slot.next_waiter = NONE;
            (slot.sqe.fd, wants_write(&slot.sqe))
        };
        let Some(e) = self.ep_entry(fd) else {
            // Only pollable (non-negative) fds wait; fail anything else.
            return self.epoll_complete(idx, -sys::EBADF);
        };
        let (head, tail) = if write {
            (&mut e.write_head, &mut e.write_tail)
        } else {
            (&mut e.read_head, &mut e.read_tail)
        };
        let prev = *tail;
        *tail = idx;
        if prev == NONE {
            *head = idx;
        } else {
            self.slot(prev).next_waiter = idx;
        }
    }

    /// Record a result and wake (or release) whoever owns the slot.
    fn epoll_complete(&mut self, idx: u32, res: i32) {
        self.completions += 1;
        let pool = self.pool.clone();
        let slot = self.slot(idx);
        let flags = if slot.sqe.addr3 != 0 && slot.sqe.flags & IOSQE_BUFFER_SELECT != 0 {
            let bid = ((slot.sqe.addr3 & 0xffff_ffff) - 1) as u32;
            let more = if slot.sqe.addr3 >> 32 != 0 {
                IORING_CQE_F_BUF_MORE
            } else {
                0
            };
            slot.sqe.addr3 = 0;
            IORING_CQE_F_BUFFER | (bid << IORING_CQE_BUFFER_SHIFT) | more
        } else {
            0
        };
        // Where the emulated receive put its data (see `epoll_attempt`).
        let off = if flags != 0 {
            slot.sqe.pad2 as u32
        } else {
            super::NO_OFF
        };
        match &mut slot.state {
            SlotState::Multi { waker, queue, done } => {
                // Emulated requests are single-shot: this is the last result.
                queue.push_back((res, flags, off));
                *done = true;
                if let Some(w) = waker.take() {
                    crate::task::wake(w);
                }
                return;
            }
            SlotState::MultiOrphan => {
                let fd = slot.result_is_fd;
                super::release_item(pool.as_deref(), fd, res, flags, off);
                self.free_slot(idx);
                return;
            }
            _ => {}
        }
        match std::mem::replace(&mut slot.state, SlotState::Done { res, flags }) {
            SlotState::Pending { waker } => {
                if let Some(w) = waker {
                    crate::task::wake(w);
                }
            }
            SlotState::Orphan { keep } => {
                super::release_item(pool.as_deref(), slot.result_is_fd, res, flags, off);
                self.trash.extend(keep);
                self.free_slot(idx);
            }
            other => slot.state = other,
        }
    }

    /// Unlink a waiting slot and fail it with `ECANCELED`.
    pub(super) fn epoll_cancel(&mut self, idx: u32) {
        if !matches!(
            self.slot(idx).state,
            SlotState::Pending { .. }
                | SlotState::Orphan { .. }
                | SlotState::Multi { done: false, .. }
                | SlotState::MultiOrphan
        ) {
            return;
        }
        let (fd, write) = {
            let s = &self.slot(idx).sqe;
            (s.fd, wants_write(s))
        };
        if let Some(e) = self.ep_get(fd) {
            // Walk the fd's list to find the predecessor.
            let (mut cur, head_is_write) = if write {
                (e.write_head, true)
            } else {
                (e.read_head, false)
            };
            let mut prev = NONE;
            while cur != NONE && cur != idx {
                prev = cur;
                cur = self.slot(cur).next_waiter;
            }
            if cur == idx {
                let next = self.slot(idx).next_waiter;
                if prev != NONE {
                    self.slot(prev).next_waiter = next;
                }
                if let Some(e) = self.ep_entry(fd) {
                    let (head, tail) = if head_is_write {
                        (&mut e.write_head, &mut e.write_tail)
                    } else {
                        (&mut e.read_head, &mut e.read_tail)
                    };
                    if prev == NONE {
                        *head = next;
                    }
                    if *tail == idx {
                        *tail = prev;
                    }
                }
            }
        }
        self.epoll_complete(idx, -sys::ECANCELED);
    }

    /// The fd is being closed: fail its waiters and forget its registration
    /// (the kernel drops it from the epoll set on close).
    pub(super) fn epoll_forget(&mut self, fd: i32) {
        let Some(slot) = self
            .ep()
            .and_then(|ep| ep.fds.get_mut(usize::try_from(fd).ok()?))
        else {
            return;
        };
        let e = std::mem::replace(slot, EMPTY);
        for mut cur in [e.read_head, e.write_head] {
            while cur != NONE {
                let next = self.slot(cur).next_waiter;
                self.epoll_complete(cur, -sys::EBADF);
                cur = next;
            }
        }
    }

    /// Retry the waiters of one direction until one would block again.
    fn epoll_retry(&mut self, fd: i32, write: bool) {
        loop {
            let Some(e) = self.ep_get(fd) else {
                return;
            };
            let head = if write { e.write_head } else { e.read_head };
            if head == NONE {
                return;
            }
            let res = self.epoll_attempt(head);
            if res == -sys::EAGAIN {
                self.ep_set(fd, write, Readiness::Blocked);
                return;
            }
            let next = self.slot(head).next_waiter;
            let Some(e) = self.ep_entry(fd) else {
                return self.epoll_complete(head, res);
            };
            if write {
                e.write_head = next;
                if next == NONE {
                    e.write_tail = NONE;
                }
            } else {
                e.read_head = next;
                if next == NONE {
                    e.read_tail = NONE;
                }
            }
            self.epoll_complete(head, res);
        }
    }

    /// Wait for readiness (up to `timeout`; `None` blocks) and run whatever
    /// became possible.
    pub(super) fn epoll_wait(&mut self, mut timeout: Option<Duration>) -> io::Result<()> {
        loop {
            let Some(ep) = self.ep() else {
                return Ok(());
            };
            let n = match os::wait(ep.epfd, &mut ep.events, timeout, &mut ep.have_pwait2) {
                Ok(n) => n,
                Err(e) if e.raw_os_error() == Some(sys::EINTR) => 0,
                Err(e) => return Err(e),
            };
            for i in 0..n {
                let Some(ep) = self.ep() else {
                    return Ok(());
                };
                let Some(ev) = ep.events.get(i) else {
                    break;
                };
                let Ready::Fd { fd, read, write } = os::decode(ev, ep.eventfd) else {
                    continue;
                };
                if ep.get(fd).map_or(true, |e| e.state != FdState::Registered) {
                    continue;
                }
                if read {
                    self.ep_set(fd, false, Readiness::News);
                    self.epoll_retry(fd, false);
                }
                if write {
                    self.ep_set(fd, true, Readiness::News);
                    self.epoll_retry(fd, true);
                }
            }
            // A full buffer may mean more is ready: collect it without waiting.
            if n < EVENTS {
                return Ok(());
            }
            timeout = Some(Duration::ZERO);
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::driver::Op;
    use crate::net::{TcpListener, TcpStream};
    use crate::sys::{self, uring::*};
    use crate::time::timeout;
    use crate::{Builder, DriverKind};
    use std::os::fd::AsRawFd;
    use std::time::Duration;

    #[cfg(target_os = "linux")]
    const HERE: DriverKind = DriverKind::Epoll;
    #[cfg(not(target_os = "linux"))]
    const HERE: DriverKind = DriverKind::Kqueue;

    async fn pair() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap());
        let (server, client) = crate::join!(listener.accept(), client);
        (server.unwrap().0, client.unwrap())
    }

    /// Whether `s` gets ready for `events` soon.
    async fn ready(s: &TcpStream, events: u32) -> bool {
        let fd = s.as_raw_fd();
        let op = Op::submit((), |_, _| {
            let mut sqe = io_uring_sqe::new(IORING_OP_POLL_ADD, fd);
            sqe.op_flags = events;
            sqe
        });
        match timeout(Duration::from_millis(100), op).await {
            Ok((c, ())) => {
                c.result().unwrap();
                true
            }
            Err(_) => false,
        }
    }

    /// Epoll and kqueue tell once that something has changed. To wait for
    /// readiness still has to mean what it means on io_uring: no waiting for
    /// what is there already, however often somebody asks and whatever was
    /// done with the descriptor by others in between.
    #[test]
    fn a_descriptor_that_is_ready_stays_ready() {
        let rt = Builder::new().driver(HERE).build().unwrap();
        rt.block_on(async {
            let (a, b) = pair().await;
            assert!(!ready(&a, POLLIN).await);
            b.write_all(b"hello".to_vec()).await.0.unwrap();
            for _ in 0..3 {
                assert!(ready(&a, POLLIN).await);
                assert!(ready(&a, POLLOUT).await);
            }
            let mut buf = [0; 100];
            // SAFETY: `buf` is live and has room for 100 bytes.
            let n = unsafe { sys::raw_recv(a.as_raw_fd(), buf.as_mut_ptr(), 100, 0) };
            assert_eq!(n, 5);
            assert!(!ready(&a, POLLIN).await);
            assert!(ready(&a, POLLOUT).await);
            b.write_all(b"again".to_vec()).await.0.unwrap();
            assert!(ready(&a, POLLIN).await);
        });
    }
}
