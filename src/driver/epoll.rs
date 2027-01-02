//! The epoll backend, for kernels or sandboxes without io_uring.
//!
//! Operations still arrive as SQEs. Each one is attempted right away with a
//! non-blocking syscall; only if it would block is its slot queued on the
//! fd, to be retried when epoll reports the fd ready. Every fd is registered
//! once, edge-triggered for both directions, so steady-state I/O costs the
//! syscall itself plus one `epoll_wait` per batch of ready fds, and no
//! `epoll_ctl` calls. A read that does not fill its buffer has emptied a TCP
//! socket, so the next one waits at once, without an attempt that fails.
//!
//! Like the io_uring backend this allocates nothing per operation: waiters
//! are intrusive lists threaded through the driver's slot slab, and the fd
//! table only grows when a higher fd number shows up.
//!
//! On macOS the same backend runs on kqueue: each fd gets edge-triggered
//! (`EV_CLEAR`) read and write filters once, and the core sleeps in
//! `kevent`. Only the small `os` module below differs between the two.

use super::{Backend, Driver, Looks, SlotState, NONE, UD_EVENTFD};
use crate::sys::{self, uring::*};
use os::Event;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering::*};
use std::time::Duration;

/// What one readiness event says.
enum Ready {
    /// The core's wakeup notifier fired.
    Wake,
    /// `fd` may be readable and/or writable now. If it is readable, `unread`
    /// says what reads will find; see [`FdEntry::unread`].
    Fd {
        fd: i32,
        read: bool,
        write: bool,
        unread: u32,
    },
}

/// epoll: one edge-triggered registration per fd for both directions, and
/// the eventfd in the set, level-triggered, for wakeups.
#[cfg(target_os = "linux")]
mod os {
    use super::{Ready, NO_END};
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
        let ev = sys::EPOLLIN | sys::EPOLLPRI | sys::EPOLLOUT | sys::EPOLLRDHUP | sys::EPOLLET;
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
        let ended = events & (sys::EPOLLHUP | sys::EPOLLERR | sys::EPOLLRDHUP) != 0;
        // Reads stop before urgent data, and again before what comes after.
        let urgent = events & sys::EPOLLPRI != 0;
        Ready::Fd {
            fd,
            read: events & sys::EPOLLIN != 0 || ended,
            write: events & (sys::EPOLLOUT | sys::EPOLLHUP | sys::EPOLLERR) != 0,
            unread: if ended || urgent { NO_END } else { 0 },
        }
    }
}

/// kqueue: read and write filters per fd, both `EV_CLEAR` (edge-triggered).
/// The kqueue is the core's notifier, which already carries the
/// `EVFILT_USER` wakeup event, so it belongs to the runtime, not to us.
#[cfg(any(target_os = "macos", target_os = "freebsd"))]
mod os {
    use super::{Ready, NO_END};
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
        let error = ev.flags & sys::EV_ERROR != 0;
        match ev.filter {
            sys::EVFILT_READ => Ready::Fd {
                fd: ev.ident as i32,
                read: true,
                write: error,
                // For a socket, `data` is how many bytes there are.
                unread: match u32::try_from(ev.data) {
                    Ok(n) if ev.flags & sys::EV_EOF == 0 && !error => n,
                    _ => NO_END,
                },
            },
            sys::EVFILT_WRITE => Ready::Fd {
                fd: ev.ident as i32,
                read: error,
                write: true,
                unread: NO_END,
            },
            // EVFILT_USER: a wakeup. `EV_CLEAR` already re-armed it.
            _ => Ready::Wake,
        }
    }
}

/// An [`FdEntry::unread`] that reads do not bring down.
const NO_END: u32 = u32::MAX;

const EVENTS: usize = 256;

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

/// What a descriptor is, as far as it matters here.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    /// Nobody has asked yet.
    Unasked,
    Tcp,
    Other,
}

#[derive(Clone, Copy)]
struct FdEntry {
    state: FdState,
    kind: Kind,
    read: Readiness,
    write: Readiness,
    /// What the last event has said about reads, less what they have taken
    /// since: a number of bytes from kqueue, none from epoll, which does not
    /// count them, or `NO_END` if there is more to find than data. That is
    /// the end of the stream, an error, or a byte marked as urgent. A read
    /// that gets data does not show that there is one of these behind it.
    unread: u32,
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
    kind: Kind::Unasked,
    read: Readiness::Unknown,
    write: Readiness::Unknown,
    unread: 0,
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
    looks: Looks,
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
            looks: Looks::new(),
        })
    }

    /// Whether a busy core should check for I/O on this tick.
    #[inline]
    pub(crate) fn should_poll(&mut self) -> bool {
        self.looks.due()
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
            e.kind = Kind::Unasked;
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
                e.unread = 0;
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

    /// An operation on `fd` would have blocked, so the next one waits for an
    /// event first.
    fn blocked(&mut self, fd: i32, write: bool) {
        // Linux also says so if a signal arrives while it reads from the
        // place of urgent data, whatever is behind that. There was an event
        // for it already, so have another one if it is ready after all. That
        // tells anew how things are, so do this once per event.
        let doubtful = match self.entry(fd) {
            Some(e) if !write && e.unread == NO_END => {
                e.unread = 0;
                true
            }
            _ => false,
        };
        if !doubtful || !self.ask(fd, write) {
            self.set_readiness(fd, write, Readiness::Blocked);
        }
    }

    /// What `fd` is. Asks the system once.
    #[inline]
    fn kind(&mut self, fd: i32) -> Kind {
        let Some(e) = self.entry(fd) else {
            return Kind::Other;
        };
        if e.kind == Kind::Unasked {
            e.kind = match sys::is_tcp(fd) {
                true => Kind::Tcp,
                false => Kind::Other,
            };
        }
        e.kind
    }

    /// A read from `fd` got `n` bytes and had room for `room`. True if that
    /// has emptied it for sure, so that whoever wants more can wait.
    ///
    /// TCP hands out all it has, so a read that is not filled has taken
    /// everything. An event follows for whatever comes later. What has come
    /// already, together with the data or behind it, was in the last event
    /// (see `unread`) or is in one that is still on its way. Other sockets
    /// keep to the borders between messages, or stop where descriptors were
    /// passed along, so there a short read proves nothing.
    #[inline]
    pub(crate) fn emptied(&mut self, fd: i32, n: usize, room: usize) -> bool {
        let Some(e) = usize::try_from(fd).ok().and_then(|i| self.fds.get_mut(i)) else {
            return false;
        };
        if e.unread != NO_END {
            e.unread = e.unread.saturating_sub(n.min(NO_END as usize) as u32);
        }
        let emptied = 0 < n
            && n < room
            && e.unread == 0
            && e.state == FdState::Registered
            && self.kind(fd) == Kind::Tcp;
        if emptied {
            self.set_readiness(fd, false, Readiness::Blocked);
        }
        emptied
    }

    /// Somebody has just tried an operation on `fd` without the driver, and
    /// it would have blocked.
    #[inline]
    pub(crate) fn would_block(&mut self, fd: i32, write: bool) {
        // If this is the first the system hears of `fd`, it tells what has
        // changed since that attempt.
        if self.ensure(fd) {
            self.blocked(fd, write);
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

/// Whether an operation takes data from the fd.
#[inline]
fn reads(sqe: &io_uring_sqe) -> bool {
    matches!(
        sqe.opcode,
        IORING_OP_RECV | IORING_OP_RECVMSG | IORING_OP_READ | IORING_OP_READ_FIXED
    )
}

/// Send what an `IORING_OP_SENDMSG` describes, without waiting. With a single
/// buffer and no control data that is a `sendto`, which spares the kernel two
/// structures to fetch and check.
///
/// # Safety
/// The request must be valid, as for the kernel.
unsafe fn send_msg(s: &io_uring_sqe) -> isize {
    let flags = s.op_flags | sys::MSG_DONTWAIT | sys::MSG_NOSIGNAL;
    // SAFETY: the caller promises that the request is valid, so the header is,
    // and the buffers and the address it points to are as long as it says.
    unsafe {
        let msg = s.addr as *const sys::msghdr;
        let m = &*msg;
        if m.msg_iovlen != 1 || m.msg_controllen != 0 {
            return sys::raw_sendmsg(s.fd, msg, flags);
        }
        let buf = &*m.msg_iov;
        let (addr, addr_len) = (m.msg_name, m.msg_namelen);
        sys::raw_sendto(s.fd, buf.iov_base, buf.iov_len, flags, addr, addr_len)
    }
}

/// Receive what an `IORING_OP_RECVMSG` describes, without waiting. Like
/// [`send_msg`], that is a `recvfrom` if possible, which takes a third less time.
/// The header does not learn then whether the message was cut.
///
/// # Safety
/// The request must be valid, as for the kernel.
unsafe fn recv_msg(s: &io_uring_sqe) -> isize {
    let flags = s.op_flags | sys::MSG_DONTWAIT;
    // SAFETY: as in `send_msg`, and nothing else uses the header until the
    // request completes.
    unsafe {
        let msg = s.addr as *mut sys::msghdr;
        let m = &mut *msg;
        if m.msg_iovlen != 1 || m.msg_controllen != 0 {
            return sys::raw_recvmsg(s.fd, msg, flags);
        }
        let buf = &*m.msg_iov;
        let (addr, addr_len) = (m.msg_name, &mut m.msg_namelen);
        sys::raw_recvfrom(s.fd, buf.iov_base, buf.iov_len, flags, addr, addr_len)
    }
}

/// Run a request to send or receive a message right now, for a driver that
/// would give it to the kernel. `-EAGAIN` if it has to wait.
///
/// # Safety
/// The request must be valid, as for the kernel.
pub(super) unsafe fn message_now(s: &io_uring_sqe) -> i32 {
    loop {
        // SAFETY: the caller promises that the request is valid.
        let r = unsafe {
            match s.opcode {
                IORING_OP_SENDMSG => send_msg(s),
                IORING_OP_RECVMSG => recv_msg(s),
                IORING_OP_SEND => sys::raw_send(
                    s.fd,
                    s.addr as *const u8,
                    s.len as usize,
                    s.op_flags | sys::MSG_DONTWAIT | sys::MSG_NOSIGNAL,
                ),
                IORING_OP_RECV => sys::raw_recv(
                    s.fd,
                    s.addr as *mut u8,
                    s.len as usize,
                    s.op_flags | sys::MSG_DONTWAIT,
                ),
                // For the kernel then.
                _ => -(sys::EAGAIN as isize),
            }
        };
        if r != -(sys::EINTR as isize) {
            return r as i32;
        }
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
                    if let Some(ep) = self.ep() {
                        ep.blocked(fd, write);
                    }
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
        let mut room = s.len;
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
                        let Some((bid, off, left)) = pool.fill_target() else {
                            return -sys::ENOBUFS;
                        };
                        room = left;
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
                    IORING_OP_SENDMSG => send_msg(&s),
                    IORING_OP_RECVMSG => recv_msg(&s),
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
            match s.opcode {
                IORING_OP_RECV | IORING_OP_READ | IORING_OP_READ_FIXED if r > 0 => {
                    if let Some(ep) = self.ep() {
                        ep.emptied(fd, r as usize, room as usize);
                    }
                }
                IORING_OP_ACCEPT if r >= 0 => {
                    let closed = times_closed(r as i32).load(Acquire);
                    if let Some(ep) = self.ep() {
                        // It is what the listener is.
                        let kind = ep.kind(fd);
                        if let Some(e) = ep.entry(r as i32) {
                            e.closed = closed;
                            e.state = FdState::NonBlocking;
                            e.kind = kind;
                        }
                    }
                }
                _ => {}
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
                if let Some(ep) = self.ep() {
                    ep.blocked(fd, write);
                }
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

    /// The fd of a waiting slot has become readable. If the slot is a read,
    /// and the only one there, wake its task and let that try it, in
    /// [`epoll_take_up`](Self::epoll_take_up). False if the driver has to.
    ///
    /// With many sockets ready at once, a task then finds its data in the
    /// cache, and the kernel gets its memory back little by little, not all
    /// at once (for which Linux interrupts the core that sent it). And a read
    /// that is dropped before the task gets there has not taken anything.
    fn epoll_leave_to_task(&mut self, idx: u32) -> bool {
        let slot = self.slot(idx);
        // The next one in line must not depend on when that task runs.
        if slot.next_waiter != NONE || !reads(&slot.sqe) {
            return false;
        }
        if slot.due {
            return true;
        }
        let (SlotState::Pending { waker } | SlotState::Multi { waker, .. }) = &mut slot.state
        else {
            return false;
        };
        let Some(waker) = waker.take() else {
            return false;
        };
        slot.due = true;
        crate::task::wake(waker);
        true
    }

    /// The task of a read that was left to it is here: try it now. The slot
    /// has kept its place in the fd's list, so nothing that happened to the
    /// fd in between has passed it by.
    pub(super) fn epoll_take_up(&mut self, idx: u32) {
        let slot = self.slot(idx);
        slot.due = false;
        if slot.state.in_flight() {
            let fd = slot.sqe.fd;
            self.epoll_retry(fd, false);
        }
    }

    /// Wait for readiness (up to `timeout`; `None` blocks) and run whatever
    /// became possible.
    pub(super) fn epoll_wait(&mut self, mut timeout: Option<Duration>) -> io::Result<()> {
        let mut any = false;
        loop {
            let Some(ep) = self.ep() else {
                return Ok(());
            };
            let n = match os::wait(ep.epfd, &mut ep.events, timeout, &mut ep.have_pwait2) {
                Ok(n) => n,
                Err(e) if e.raw_os_error() == Some(sys::EINTR) => 0,
                Err(e) => return Err(e),
            };
            any |= n > 0;
            ep.looks.done(any);
            for i in 0..n {
                let Some(ep) = self.ep() else {
                    return Ok(());
                };
                let Some(ev) = ep.events.get(i) else {
                    break;
                };
                let Ready::Fd {
                    fd,
                    read,
                    write,
                    unread,
                } = os::decode(ev, ep.eventfd)
                else {
                    continue;
                };
                let Some(e) = usize::try_from(fd).ok().and_then(|i| ep.fds.get_mut(i)) else {
                    continue;
                };
                if e.state != FdState::Registered {
                    continue;
                }
                if read {
                    e.read = Readiness::News;
                    e.unread = unread;
                    let first = e.read_head;
                    if first != NONE && !self.epoll_leave_to_task(first) {
                        self.epoll_retry(fd, false);
                    }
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
    use super::{closing, Epoll, Kind};
    use crate::driver::Op;
    use crate::io::{PollStream, RingStream};
    use crate::net::{TcpListener, TcpStream, UdpSocket};
    use crate::sys::{self, uring::*};
    use crate::time::timeout;
    use crate::{spawn, Builder, DriverKind};
    use std::cell::{Cell, RefCell};
    use std::future::{poll_fn, Future};
    use std::io;
    use std::mem::ManuallyDrop;
    use std::os::fd::{AsRawFd, FromRawFd, IntoRawFd};
    use std::pin::{pin, Pin};
    use std::rc::Rc;
    use std::task::Poll;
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

    /// The system gives the number of a closed socket to the next one,
    /// which may be of another kind.
    #[test]
    #[cfg_attr(miri, ignore = "Miri does not say what a socket is")]
    fn a_number_used_again_is_looked_at_again() {
        let notifier = sys::notifier().unwrap();
        let mut ep = Epoll::new(notifier).unwrap();
        let tcp = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let (unix, _other) = std::os::unix::net::UnixStream::pair().unwrap();
        for (fd, kind) in [
            (tcp.as_raw_fd(), Kind::Tcp),
            (unix.as_raw_fd(), Kind::Other),
        ] {
            assert!(ep.ensure(fd));
            assert!(ep.kind(fd) == kind);
            closing(fd);
            assert!(ep.ensure(fd));
            assert!(ep.get(fd).unwrap().kind == Kind::Unasked);
        }
        drop(ep);
        sys::close(notifier);
    }

    /// Send back what comes from `s`, reading it in one of three ways.
    async fn echo(s: TcpStream, by: &str) -> io::Result<()> {
        let mut buf = vec![0; 100];
        match by {
            "TcpStream" => loop {
                buf.clear();
                let (n, b) = s.read(buf).await;
                if n? == 0 {
                    return Ok(());
                }
                let (r, b) = s.write_all(b).await;
                r?;
                buf = b;
            },
            "PollStream" => {
                let mut s = PollStream::new(s);
                loop {
                    let n = s.read(&mut buf).await?;
                    if n == 0 {
                        return Ok(());
                    }
                    s.write_all(&buf[..n]).await?;
                }
            }
            _ => {
                let mut s = RingStream::new(s)?;
                loop {
                    let n = s.read(&mut buf).await?;
                    if n == 0 {
                        return Ok(());
                    }
                    s.write_all(&buf[..n]).await?;
                }
            }
        }
    }

    /// Whoever got less than there was room for need not ask whether there
    /// is more before waiting for it.
    #[test]
    #[cfg_attr(miri, ignore = "Miri does not say what a socket is")]
    fn a_message_takes_one_receive() {
        const MESSAGES: usize = 100;
        for by in ["TcpStream", "PollStream", "RingStream"] {
            let rt = Builder::new()
                .driver(HERE)
                .buffer_ring(4, 4096)
                .build()
                .unwrap();
            let calls = rt.block_on(async {
                let (a, b) = pair().await;
                let server = spawn(async move { echo(b, by).await.unwrap() });
                let mut buf = Vec::with_capacity(100);
                let before = sys::RECEIVES.with(Cell::get);
                for _ in 0..MESSAGES {
                    a.write_all(b"hello".to_vec()).await.0.unwrap();
                    buf.clear();
                    let (n, b) = a.read(buf).await;
                    assert_eq!(n.unwrap(), 5);
                    buf = b;
                }
                let calls = sys::RECEIVES.with(Cell::get) - before;
                drop(a);
                server.await.unwrap();
                calls
            });
            // One here and one there, and a few until both have settled.
            assert!(calls < 2 * MESSAGES + 10, "{by}: {calls} calls");
        }
    }

    /// Poll `f` once, which must not be done yet.
    async fn starts_to_wait<F: Future + Unpin>(f: &mut F) {
        let first = poll_fn(|cx| Poll::Ready(Pin::new(&mut *f).poll(cx).is_pending())).await;
        assert!(first);
    }

    /// Wait until there is something to read from `s`, and the driver has seen
    /// it. That can take a while: TCP holds a small message back as long as the
    /// one before is not acknowledged, and the other side may wait with that.
    async fn arrives(s: &impl AsRawFd) {
        // SAFETY: the descriptor is open, and `ManuallyDrop` keeps it so.
        let s = unsafe { std::net::TcpStream::from_raw_fd(s.as_raw_fd()) };
        let s = ManuallyDrop::new(s);
        for _ in 0..5000 {
            let there = s.peek(&mut [0]).is_ok();
            // While this sleeps, the driver looks for events.
            crate::time::sleep(Duration::from_millis(1)).await;
            if there {
                return;
            }
        }
        panic!("nothing arrives");
    }

    /// With many sockets ready at once, data is fetched right before the
    /// task that waits for it runs, not for all of them in advance. It is
    /// still in the cache then, and the kernel gets its memory back sooner.
    #[test]
    #[cfg_attr(miri, ignore = "Miri does not say what a socket is")]
    fn a_read_happens_when_its_task_runs() {
        for by in ["TcpStream", "RecvStream"] {
            let rt = Builder::new()
                .driver(HERE)
                .buffer_ring(4, 4096)
                .build()
                .unwrap();
            let seen = rt.block_on(async move {
                let seen = Rc::new(RefCell::new(Vec::new()));
                let (mut peers, mut tasks) = (Vec::new(), Vec::new());
                for _ in 0..3 {
                    let (a, b) = pair().await;
                    peers.push(a);
                    let seen = seen.clone();
                    tasks.push(spawn(async move {
                        let n = match by {
                            "TcpStream" => b.read(Vec::with_capacity(100)).await.0.unwrap(),
                            _ => {
                                let mut data = b.recv_stream().unwrap();
                                data.next().await.unwrap().unwrap().len()
                            }
                        };
                        assert_eq!(n, 5);
                        seen.borrow_mut().push(sys::RECEIVES.with(Cell::get));
                    }));
                }
                crate::yield_now().await;
                let before = sys::RECEIVES.with(Cell::get);
                for a in &peers {
                    a.write_all(b"hello".to_vec()).await.0.unwrap();
                }
                for t in tasks {
                    t.await.unwrap();
                }
                let seen = seen.borrow();
                seen.iter().map(|n| n - before).collect::<Vec<_>>()
            });
            assert_eq!(seen, [1, 2, 3], "{by}");
        }
    }

    /// A read that is dropped has not taken anything, whatever has come
    /// since it began to wait.
    #[test]
    fn a_read_that_is_given_up_takes_nothing() {
        let rt = Builder::new().driver(HERE).build().unwrap();
        rt.block_on(async {
            let (a, b) = pair().await;
            for _ in 0..3 {
                {
                    let mut read = pin!(b.read(Vec::with_capacity(100)));
                    starts_to_wait(&mut read).await;
                    a.write_all(b"hello".to_vec()).await.0.unwrap();
                    arrives(&b).await;
                }
                let read = timeout(Duration::from_secs(5), b.read(Vec::with_capacity(100)));
                let (n, data) = read.await.expect("the data is gone");
                n.unwrap();
                assert_eq!(data, b"hello");
            }
        });
    }

    /// The same for datagrams.
    #[test]
    #[cfg_attr(miri, ignore = "Miri has no datagram sockets")]
    fn a_receive_that_is_given_up_takes_no_datagram() {
        let rt = Builder::new().driver(HERE).build().unwrap();
        rt.block_on(async {
            let a = UdpSocket::bind("127.0.0.1:0").unwrap();
            let b = UdpSocket::bind("127.0.0.1:0").unwrap();
            let to = b.local_addr().unwrap();
            for _ in 0..3 {
                {
                    let mut read = pin!(b.recv_from(Vec::with_capacity(100)));
                    starts_to_wait(&mut read).await;
                    a.send_to(b"hello".to_vec(), to).await.0.unwrap();
                    arrives(&b).await;
                }
                let read = timeout(Duration::from_secs(5), b.recv_from(Vec::with_capacity(100)));
                let (n, data) = read.await.expect("the datagram is gone");
                n.unwrap();
                assert_eq!(data, b"hello");
            }
        });
    }

    /// Between the event and the turn of the task that waits for it, another
    /// one may take the data. Then the first waits for more.
    #[test]
    fn a_read_that_finds_nothing_waits_again() {
        let rt = Builder::new().driver(HERE).build().unwrap();
        rt.block_on(async {
            let (a, b) = pair().await;
            let mut first = pin!(b.read(Vec::with_capacity(100)));
            starts_to_wait(&mut first).await;
            for _ in 0..3 {
                a.write_all(b"hello".to_vec()).await.0.unwrap();
                arrives(&b).await;
                let other = timeout(Duration::from_secs(5), b.read(Vec::with_capacity(100)));
                let (n, data) = other.await.expect("the first has it already");
                n.unwrap();
                assert_eq!(data, b"hello");
                starts_to_wait(&mut first).await;
            }
            a.write_all(b"again".to_vec()).await.0.unwrap();
            let (n, data) = timeout(Duration::from_secs(5), first)
                .await
                .expect("the first never ends");
            n.unwrap();
            assert_eq!(data, b"again");
        });
    }

    /// Many tasks that read from one socket all get their part.
    #[test]
    fn all_who_read_from_one_socket_get_something() {
        let rt = Builder::new().driver(HERE).build().unwrap();
        rt.block_on(async {
            let (a, b) = pair().await;
            let b = Rc::new(b);
            let tasks: Vec<_> = (0..10)
                .map(|_| {
                    let b = b.clone();
                    spawn(async move { b.read(Vec::with_capacity(5)).await })
                })
                .collect();
            crate::yield_now().await;
            a.write_all(vec![7; 50]).await.0.unwrap();
            for t in tasks {
                let end = timeout(Duration::from_secs(5), t).await;
                let (n, data) = end.expect("a reader never ends").unwrap();
                n.unwrap();
                assert_eq!(data, [7; 5]);
            }
        });
    }

    /// A socket that is closed while a read has yet to be tried takes the
    /// read along. Most likely its number belongs to another one by then.
    #[test]
    fn a_read_does_not_move_to_the_next_socket() {
        let rt = Builder::new().driver(HERE).build().unwrap();
        rt.block_on(async {
            let (a, b) = pair().await;
            let fd = b.into_raw_fd();
            let mut read = Op::submit(Vec::with_capacity(100), |buf: &mut Vec<u8>, _| {
                let mut sqe = io_uring_sqe::new(IORING_OP_RECV, fd);
                sqe.addr = buf.as_mut_ptr() as u64;
                sqe.len = 100;
                sqe
            });
            starts_to_wait(&mut read).await;
            a.write_all(b"hello".to_vec()).await.0.unwrap();
            arrives(&fd).await;
            crate::driver::close_fd(fd);
            let (c, d) = pair().await;
            for (from, to) in [(&c, &d), (&d, &c)] {
                from.write_all(b"other".to_vec()).await.0.unwrap();
                assert!(ready(to, POLLIN).await);
            }
            let (c, _) = read.await;
            assert_eq!(c.res, -sys::EBADF);
        });
    }
}
