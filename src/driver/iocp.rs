//! The Windows backend: I/O completion ports.
//!
//! Operations arrive as SQEs, as on the other backends, and are carried out
//! as overlapped operations whose `OVERLAPPED` lives in the operation's
//! slot: `WSARecv`/`WSASend` for stream sockets, `WSARecvFrom`/`WSASendTo`
//! for datagrams, `AcceptEx` and `ConnectEx`, and `ReadFile`/`WriteFile`
//! with an offset for files. Like io_uring this is a completion model: the
//! kernel owns the buffer until the completion packet arrives, a dropped
//! operation is cancelled with `CancelIoEx` and its slot (with the buffer)
//! is released only when the cancelled packet comes back.
//!
//! Handles are tied to the port with `FILE_SKIP_COMPLETION_PORT_ON_SUCCESS`,
//! so an operation that can finish at once (data already received, room in
//! the send buffer) completes inline with no packet and no extra system
//! call, as on the epoll backend. Only operations that have to wait cost a
//! trip through `GetQueuedCompletionStatusEx`, which also delivers up to
//! 256 completions per call and is where an idle core sleeps.
//!
//! Readiness (`IORING_OP_POLL_ADD`, used by `io::PollStream`, and the wait
//! before a receive into the shared buffer pool) is an AFD poll: the
//! request Winsock's own `select` makes, issued on a per-core handle to the
//! AFD driver and completed through the same port. It reports a socket's
//! current state, like io_uring's poll.
//!
//! A handle can only ever be tied to one port. When a socket made on one
//! core is used from another, the packets of the second core's operations
//! still arrive at the first core's port; each slot records the port of
//! the core that owns it, so the first core posts such packets on to that
//! port unchanged.

use std::cell::UnsafeCell;
use std::io;
use std::time::Duration;

use super::{Backend, Driver, SlotState, UD_EVENTFD};
use crate::sys::{self, handles, uring::*, HANDLE, OVERLAPPED, OVERLAPPED_ENTRY, WSABUF};

const EVENTS: usize = 256;
/// When tasks keep the core busy, look for completions every this many
/// ticks (most operations complete inline, so this only bounds latency for
/// those that waited).
const POLL_EVERY: u32 = 16;
const INFINITE: u32 = u32::MAX;
const WAIT_TIMEOUT: i32 = 258;
/// `ERROR_MORE_DATA`: a datagram longer than the buffer (it is cut, as on
/// Unix).
const ERROR_MORE_DATA: i32 = 234;
const STATUS_INVALID_HANDLE: i32 = 0xC000_0008_u32 as i32;

/// What a slot's overlapped operation is, so its completion is read the
/// right way and a cancel goes to the right handle.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    /// Nothing in the kernel.
    Idle,
    /// A Winsock operation on `target`.
    Sock,
    /// `ReadFile`/`WriteFile` on `target`.
    File,
    /// `AcceptEx` on the listener `target` into `accept`.
    Accept,
    /// `ConnectEx` on `target`.
    Connect,
    /// An AFD poll for `IORING_OP_POLL_ADD`.
    Poll,
    /// An AFD poll before a receive into the buffer pool.
    PollRecv,
}

/// The part of a slot an overlapped operation needs at a fixed address.
/// The `OVERLAPPED` comes first, so a completion's `OVERLAPPED` pointer is
/// also a pointer to this.
#[repr(C)]
pub(crate) struct WinSlot {
    ov: UnsafeCell<OVERLAPPED>,
    /// `WSARecv` flags, which Winsock may update until completion.
    flags: UnsafeCell<u32>,
    /// This slot's index in its driver.
    idx: u32,
    kind: Kind,
    /// The completion port of the core that owns this slot.
    port: usize,
    /// The socket or file the operation runs on.
    target: usize,
    /// `AcceptEx`: the socket that becomes the connection.
    accept: usize,
}

impl WinSlot {
    pub(crate) fn new(idx: u32, port: i32) -> WinSlot {
        WinSlot {
            ov: UnsafeCell::new(OVERLAPPED::zeroed()),
            flags: UnsafeCell::new(0),
            idx,
            kind: Kind::Idle,
            port: sys::handle(port) as usize,
            target: 0,
            accept: sys::INVALID_SOCKET,
        }
    }

    /// A zeroed `OVERLAPPED` for a new operation, positioned at `off`.
    fn fresh_ov(&mut self, off: u64) -> *mut OVERLAPPED {
        let ov = self.ov.get_mut();
        *ov = OVERLAPPED::zeroed();
        ov.Offset = off as u32;
        ov.OffsetHigh = (off >> 32) as u32;
        ov
    }
}

pub(crate) struct Iocp {
    port: HANDLE,
    events: Box<[OVERLAPPED_ENTRY]>,
    /// Handle to the AFD driver for readiness polls, opened on first use.
    afd: HANDLE,
    ticks: u32,
    /// The last listener seen and its address family, so `AcceptEx` can
    /// make a socket of the right kind without asking each time.
    listener: (i32, u16),
    /// Wakes a parked core on time to well under a millisecond, where the
    /// port's own timeout would wait for the next 15.6 ms system tick.
    timer: Option<sys::HiResTimer>,
}

impl Iocp {
    /// `port` is the core's notifier, the completion port it sleeps on. It
    /// belongs to the runtime, which closes it after the driver is gone.
    pub(crate) fn new(port: i32) -> io::Result<Iocp> {
        Ok(Iocp {
            port: sys::handle(port),
            events: vec![OVERLAPPED_ENTRY::zeroed(); EVENTS].into_boxed_slice(),
            afd: std::ptr::null_mut(),
            ticks: 0,
            listener: (-1, 0),
            timer: sys::HiResTimer::new(),
        })
    }

    /// Whether a busy core should check for completions on this tick.
    #[inline]
    pub(crate) fn should_poll(&mut self) -> bool {
        self.ticks = self.ticks.wrapping_add(1);
        self.ticks % POLL_EVERY == 0
    }

    fn afd(&mut self) -> io::Result<HANDLE> {
        if self.afd.is_null() {
            let h = sys::afd_open()?;
            // SAFETY: `h` was just opened; tie it to our port, and skip the
            // event signalling nobody waits for.
            unsafe {
                if sys::CreateIoCompletionPort(h, self.port, 0, 0).is_null() {
                    let e = io::Error::last_os_error();
                    sys::close_handle(h);
                    return Err(e);
                }
                sys::SetFileCompletionNotificationModes(h, sys::FILE_SKIP_SET_EVENT_ON_HANDLE);
            }
            self.afd = h;
        }
        Ok(self.afd)
    }
}

impl Drop for Iocp {
    fn drop(&mut self) {
        if !self.afd.is_null() {
            sys::close_handle(self.afd);
        }
    }
}

/// How an overlapped call ended right away.
enum Start {
    /// It finished now, with this result; no packet will follow.
    Done(i32),
    /// The packet will bring the result.
    Pending,
}

impl Driver {
    #[inline]
    fn io(&mut self) -> &mut Iocp {
        match &mut self.backend {
            Backend::Iocp(p) => p,
            // Neither other backend has values on Windows.
            Backend::Uring(r) => match *r {},
            Backend::Epoll(e) => match *e {},
        }
    }

    /// Start one submitted operation.
    pub(super) fn iocp_submit(&mut self, sqe: &io_uring_sqe) {
        let ud = sqe.user_data;
        match sqe.opcode {
            IORING_OP_ASYNC_CANCEL => {
                if sqe.addr < UD_EVENTFD {
                    self.iocp_cancel(sqe.addr as u32);
                }
            }
            IORING_OP_CLOSE => {
                sys::close(sqe.fd);
                if ud < UD_EVENTFD {
                    self.iocp_complete(ud as u32, 0);
                }
            }
            IORING_OP_NOP => {
                if ud < UD_EVENTFD {
                    self.iocp_complete(ud as u32, 0);
                }
            }
            _ => {
                if ud >= UD_EVENTFD {
                    return;
                }
                let idx = ud as u32;
                self.slot(idx).sqe = *sqe;
                self.slot(idx).win.kind = Kind::Idle;
                match self.iocp_start(idx) {
                    Start::Done(res) => {
                        self.slot(idx).win.kind = Kind::Idle;
                        self.iocp_complete(idx, res);
                    }
                    Start::Pending => {}
                }
            }
        }
    }

    /// Issue the slot's operation.
    fn iocp_start(&mut self, idx: u32) -> Start {
        let s = self.slot(idx).sqe;
        let fd = s.fd;
        let port = self.io().port;
        match s.opcode {
            IORING_OP_RECV if s.flags & IOSQE_BUFFER_SELECT != 0 => {
                sys::attach(fd, port, true);
                self.iocp_pool_recv(idx)
            }
            IORING_OP_RECV | IORING_OP_SEND | IORING_OP_SEND_ZC => {
                let mode = sys::attach(fd, port, true);
                let w = &mut self.slot(idx).win;
                let ov = w.fresh_ov(0);
                w.kind = Kind::Sock;
                w.target = sys::sock(fd);
                let buf = WSABUF {
                    len: s.len,
                    buf: s.addr as *mut u8,
                };
                let mut n = 0u32;
                // SAFETY: the op that built this SQE owns the buffer until
                // the slot completes; `ov` and `flags` are in the slot, which
                // never moves; Winsock copies the `WSABUF` before returning.
                let r = unsafe {
                    if s.opcode == IORING_OP_RECV {
                        *w.flags.get() = s.op_flags;
                        sys::WSARecv(
                            w.target,
                            &buf,
                            1,
                            &mut n,
                            w.flags.get(),
                            ov,
                            std::ptr::null(),
                        )
                    } else {
                        sys::WSASend(w.target, &buf, 1, &mut n, s.op_flags, ov, std::ptr::null())
                    }
                };
                wsa_started(r, n, mode, None)
            }
            IORING_OP_SENDMSG | IORING_OP_RECVMSG => {
                let mode = sys::attach(fd, port, true);
                let w = &mut self.slot(idx).win;
                let ov = w.fresh_ov(0);
                w.kind = Kind::Sock;
                w.target = sys::sock(fd);
                let msg = s.addr as *mut sys::msghdr;
                let mut n = 0u32;
                // SAFETY: `msg` is the header in the op's slot scratch (or
                // owned data), which stays put until the slot completes, as
                // do the name and the buffers it points to. `sys::iovec` has
                // the layout of `WSABUF`.
                let (r, room) = unsafe {
                    let m = &mut *msg;
                    let bufs = m.msg_iov as *const WSABUF;
                    let count = m.msg_iovlen as u32;
                    let room = (0..count as usize).map(|i| (*bufs.add(i)).len).sum::<u32>();
                    let r = if s.opcode == IORING_OP_RECVMSG {
                        *w.flags.get() = s.op_flags;
                        if m.msg_name.is_null() {
                            sys::WSARecv(
                                w.target,
                                bufs,
                                count,
                                &mut n,
                                w.flags.get(),
                                ov,
                                std::ptr::null(),
                            )
                        } else {
                            sys::WSARecvFrom(
                                w.target,
                                bufs,
                                count,
                                &mut n,
                                w.flags.get(),
                                m.msg_name,
                                &mut m.msg_namelen as *mut u32 as *mut i32,
                                ov,
                                std::ptr::null(),
                            )
                        }
                    } else if m.msg_name.is_null() {
                        sys::WSASend(
                            w.target,
                            bufs,
                            count,
                            &mut n,
                            s.op_flags,
                            ov,
                            std::ptr::null(),
                        )
                    } else {
                        sys::WSASendTo(
                            w.target,
                            bufs,
                            count,
                            &mut n,
                            s.op_flags,
                            m.msg_name,
                            m.msg_namelen as i32,
                            ov,
                            std::ptr::null(),
                        )
                    };
                    (r, room)
                };
                wsa_started(r, n, mode, Some(room))
            }
            IORING_OP_READ | IORING_OP_READ_FIXED | IORING_OP_WRITE | IORING_OP_WRITE_FIXED => {
                let mode = sys::attach(fd, port, false);
                let write = matches!(s.opcode, IORING_OP_WRITE | IORING_OP_WRITE_FIXED);
                let w = &mut self.slot(idx).win;
                let ov = w.fresh_ov(s.off);
                w.kind = Kind::File;
                w.target = sys::sock(fd);
                let h = sys::handle(fd);
                let mut n = 0u32;
                // SAFETY: as for sockets: the buffer belongs to the op, `ov`
                // to the slot. A synchronous handle finishes before return.
                let ok = unsafe {
                    if write {
                        sys::WriteFile(h, s.addr as *const u8, s.len, &mut n, ov)
                    } else {
                        sys::ReadFile(h, s.addr as *mut u8, s.len, &mut n, ov)
                    }
                };
                if ok != 0 {
                    return if mode == handles::ASYNC {
                        Start::Pending
                    } else {
                        Start::Done(n as i32)
                    };
                }
                match sys::last_error() {
                    sys::ERROR_IO_PENDING if mode != handles::SYNC => Start::Pending,
                    sys::ERROR_HANDLE_EOF => Start::Done(0),
                    e => Start::Done(-e),
                }
            }
            IORING_OP_FSYNC => match sys::flush_file(fd) {
                Ok(()) => Start::Done(0),
                Err(e) => Start::Done(-e),
            },
            IORING_OP_ACCEPT => {
                let mode = sys::attach(fd, port, true);
                self.iocp_accept(idx, fd, mode)
            }
            IORING_OP_CONNECT => {
                let mode = sys::attach(fd, port, true);
                self.iocp_connect(idx, fd, mode)
            }
            IORING_OP_POLL_ADD => {
                let events = if s.op_flags & POLLOUT != 0 {
                    sys::AFD_POLL_SEND
                        | sys::AFD_POLL_DISCONNECT
                        | sys::AFD_POLL_ABORT
                        | sys::AFD_POLL_LOCAL_CLOSE
                        | sys::AFD_POLL_CONNECT_FAIL
                } else {
                    READABLE
                };
                self.iocp_afd_poll(idx, fd, events, Kind::Poll)
            }
            _ => Start::Done(-sys::EINVAL),
        }
    }

    fn iocp_accept(&mut self, idx: u32, fd: i32, mode: u8) -> Start {
        let family = {
            let io = self.io();
            if io.listener.0 == fd {
                io.listener.1
            } else {
                let family = match sys::getsockname(fd) {
                    Ok(a) if a.is_ipv6() => sys::AF_INET6,
                    Ok(_) => sys::AF_INET,
                    Err(e) => return Start::Done(-e.raw_os_error().unwrap_or(sys::EINVAL)),
                };
                io.listener = (fd, family);
                family
            }
        };
        let conn = match sys::socket(family, sys::SOCK_STREAM) {
            Ok(c) => c,
            Err(e) => return Start::Done(-e.raw_os_error().unwrap_or(sys::EINVAL)),
        };
        let out = self.slot(idx).scratch().addr.get() as *mut u8;
        let w = &mut self.slot(idx).win;
        let ov = w.fresh_ov(0);
        w.kind = Kind::Accept;
        w.target = sys::sock(fd);
        w.accept = sys::sock(conn);
        // Room for one address and the 16 bytes AcceptEx wants beside it.
        const ADDR: u32 = (std::mem::size_of::<sys::sockaddr_in6>() + 16) as u32;
        let mut n = 0u32;
        // SAFETY: `out` is the slot's 128-byte scratch address (2 * ADDR
        // fit), which stays put until the slot completes, as does `ov`.
        let ok = unsafe { sys::AcceptEx(w.target, w.accept, out, 0, ADDR, ADDR, &mut n, ov) };
        if ok != 0 {
            if mode == handles::ASYNC {
                return Start::Pending;
            }
            return Start::Done(self.iocp_accepted(idx));
        }
        match sys::wsa_error() {
            sys::WSA_IO_PENDING => Start::Pending,
            e => {
                let w = &mut self.slot(idx).win;
                sys::close(sys::fd_of(std::mem::replace(
                    &mut w.accept,
                    sys::INVALID_SOCKET,
                )));
                Start::Done(-e)
            }
        }
    }

    /// `AcceptEx` succeeded: finish the new socket and hand it out.
    fn iocp_accepted(&mut self, idx: u32) -> i32 {
        let w = &mut self.slot(idx).win;
        let listener = w.target;
        let conn = sys::fd_of(std::mem::replace(&mut w.accept, sys::INVALID_SOCKET));
        // Without this the new socket knows neither its addresses nor that
        // it is connected (`getpeername`, `shutdown` would fail).
        if let Err(e) = sys::setsockopt_socket(conn, sys::SO_UPDATE_ACCEPT_CONTEXT, Some(listener))
        {
            sys::close(conn);
            return -e.raw_os_error().unwrap_or(sys::EINVAL);
        }
        // The peer's address, where `TcpListener::accept` reads it.
        if let Ok((addr, _)) = sys::sockname_raw(true, conn) {
            let a = self.slot(idx).scratch().addr.get();
            // SAFETY: the scratch cell belongs to this slot, which nothing
            // else uses until its owner reads the completion.
            unsafe { *a = addr };
        }
        conn
    }

    fn iocp_connect(&mut self, idx: u32, fd: i32, mode: u8) -> Start {
        let s = self.slot(idx).sqe;
        let (addr, len) = (s.addr as *const u8, s.off as u32);
        // `ConnectEx` wants a bound socket: bind to the wildcard address of
        // the target's family, unless the caller bound it already.
        // SAFETY: `addr` points to the encoded target address in the slot.
        let family = unsafe { u16::from_ne_bytes([*addr, *addr.add(1)]) };
        let any: std::net::SocketAddr = if family == sys::AF_INET6 {
            (std::net::Ipv6Addr::UNSPECIFIED, 0).into()
        } else {
            (std::net::Ipv4Addr::UNSPECIFIED, 0).into()
        };
        if let Err(e) = sys::bind(fd, &any) {
            if e.raw_os_error() != Some(sys::EINVAL) {
                return Start::Done(-e.raw_os_error().unwrap_or(sys::EINVAL));
            }
        }
        let connect_ex = match sys::connect_ex(fd) {
            Ok(f) => f,
            Err(e) => return Start::Done(-e.raw_os_error().unwrap_or(sys::EINVAL)),
        };
        let w = &mut self.slot(idx).win;
        let ov = w.fresh_ov(0);
        w.kind = Kind::Connect;
        w.target = sys::sock(fd);
        let mut n = 0u32;
        // SAFETY: the address lives in the slot's scratch until the slot
        // completes, as does `ov`.
        let ok = unsafe { connect_ex(w.target, addr, len as i32, std::ptr::null(), 0, &mut n, ov) };
        if ok != 0 {
            if mode == handles::ASYNC {
                return Start::Pending;
            }
            return Start::Done(connected(fd));
        }
        match sys::wsa_error() {
            sys::WSA_IO_PENDING => Start::Pending,
            e => Start::Done(-e),
        }
    }

    /// Ask AFD to complete when `fd` shows any of `events`.
    fn iocp_afd_poll(&mut self, idx: u32, fd: i32, events: u32, kind: Kind) -> Start {
        let afd = match self.io().afd() {
            Ok(h) => h,
            Err(e) => return Start::Done(-e.raw_os_error().unwrap_or(sys::EINVAL)),
        };
        let info = self.slot(idx).scratch().afd.get();
        let mut base = sys::sock(fd);
        loop {
            let w = &mut self.slot(idx).win;
            let ov = w.fresh_ov(0);
            w.kind = kind;
            w.target = sys::sock(fd);
            // SAFETY: `info` is the slot's scratch poll block and `ov` its
            // `OVERLAPPED` (whose first two words are the `IO_STATUS_BLOCK`
            // AFD writes); both stay put until the slot completes.
            let status = unsafe {
                *info = sys::AFD_POLL_INFO {
                    Timeout: i64::MAX,
                    NumberOfHandles: 1,
                    Exclusive: 0,
                    Handles: [sys::AFD_POLL_HANDLE_INFO {
                        Handle: base as HANDLE,
                        Events: events,
                        Status: 0,
                    }],
                };
                let size = std::mem::size_of::<sys::AFD_POLL_INFO>() as u32;
                sys::NtDeviceIoControlFile(
                    afd,
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                    ov.cast(),
                    ov.cast(),
                    sys::IOCTL_AFD_POLL,
                    info.cast(),
                    size,
                    info.cast(),
                    size,
                )
            };
            if status == sys::STATUS_PENDING || status >= 0 {
                // The packet comes either way: the AFD handle does not skip
                // the port on success.
                return Start::Pending;
            }
            if status == STATUS_INVALID_HANDLE && base == sys::sock(fd) {
                // A layered provider sits on the socket: poll the base one.
                let b = sys::base_socket(sys::sock(fd));
                if b != base {
                    base = b;
                    continue;
                }
            }
            return Start::Done(-sys::status_to_error(status));
        }
    }

    /// Receive into the buffer pool: right away if data is there, otherwise
    /// after an AFD poll says it is. The pool lends a buffer only for the
    /// receive itself, never while the socket waits.
    fn iocp_pool_recv(&mut self, idx: u32) -> Start {
        let s = self.slot(idx).sqe;
        let Some(pool) = self.pool.clone() else {
            return Start::Done(-sys::EINVAL);
        };
        loop {
            let Some((bid, off, room)) = pool.fill_target() else {
                return Start::Done(-sys::ENOBUFS);
            };
            // SAFETY: the pool buffer `bid` has `room` bytes free from `off`.
            let r = unsafe {
                sys::raw_recv(
                    s.fd,
                    pool.ptr(bid).add(off as usize),
                    room as usize,
                    s.op_flags,
                )
            };
            if r > 0 {
                let more = pool.filled(bid, off + r as u32);
                let sqe = &mut self.slot(idx).sqe;
                sqe.addr3 = (bid as u64 + 1) | ((more as u64) << 32);
                sqe.pad2 = off as u64;
                return Start::Done(r as i32);
            }
            if r == -(sys::EINTR as isize) {
                continue;
            }
            if r != -(sys::EAGAIN as isize) {
                return Start::Done(r as i32);
            }
            return self.iocp_afd_poll(idx, s.fd, READABLE, Kind::PollRecv);
        }
    }

    /// Fail a waiting operation: cancel it in the kernel. Its packet
    /// (with `ERROR_OPERATION_ABORTED`, or its result if it won the race)
    /// still arrives and releases the slot.
    fn iocp_cancel(&mut self, idx: u32) {
        let kind = self.slot(idx).win.kind;
        let target = self.slot(idx).win.target;
        let ov = self.slot(idx).win.ov.get();
        match kind {
            Kind::Idle => {}
            Kind::Poll | Kind::PollRecv => {
                let afd = self.io().afd;
                let mut iosb = sys::IO_STATUS_BLOCK {
                    Status: 0,
                    Information: 0,
                };
                // SAFETY: `ov` is the pending request's status block.
                unsafe { sys::NtCancelIoFileEx(afd, ov.cast(), &mut iosb) };
            }
            _ => {
                // SAFETY: `ov` belongs to the operation pending on `target`.
                unsafe { sys::CancelIoEx(target as HANDLE, ov) };
            }
        }
        // The cancelled packet is usually queued by now: reap it, so the
        // slot (and the buffer it keeps) is free without waiting for the
        // next time the core looks for completions.
        let _ = self.iocp_wait(Some(Duration::ZERO));
    }

    /// The result of the slot's finished overlapped operation, from its
    /// `OVERLAPPED`, and the cleanup the operation needs.
    fn iocp_finish(&mut self, idx: u32, bytes: u32) {
        let w = &mut self.slot(idx).win;
        let kind = std::mem::replace(&mut w.kind, Kind::Idle);
        let ov = w.ov.get();
        let target = w.target;
        // SAFETY: the kernel is done with `ov`: its packet was dequeued.
        let status = unsafe { (*ov).Internal } as i32;
        let ok = status >= 0;
        let res = match kind {
            Kind::Idle => return,
            Kind::Sock => {
                if ok {
                    bytes as i32
                } else {
                    match wsa_result(target, ov) {
                        // A datagram longer than the buffer: cut, as on Unix.
                        sys::EMSGSIZE | ERROR_MORE_DATA => bytes as i32,
                        e => -e,
                    }
                }
            }
            Kind::File => {
                if ok {
                    bytes as i32
                } else {
                    match sys::status_to_error(status) {
                        sys::ERROR_HANDLE_EOF => 0,
                        e => -e,
                    }
                }
            }
            Kind::Accept => {
                if ok {
                    self.iocp_accepted(idx)
                } else {
                    let w = &mut self.slot(idx).win;
                    sys::close(sys::fd_of(std::mem::replace(
                        &mut w.accept,
                        sys::INVALID_SOCKET,
                    )));
                    -wsa_result(target, ov)
                }
            }
            Kind::Connect => {
                if ok {
                    connected(sys::fd_of(target))
                } else {
                    -wsa_result(target, ov)
                }
            }
            Kind::Poll | Kind::PollRecv => {
                if !ok {
                    -sys::status_to_error(status)
                } else if kind == Kind::PollRecv {
                    match self.iocp_pool_recv(idx) {
                        Start::Pending => return,
                        Start::Done(res) => {
                            self.slot(idx).win.kind = Kind::Idle;
                            res
                        }
                    }
                } else {
                    let s = self.slot(idx).sqe;
                    let info = self.slot(idx).scratch().afd.get();
                    // SAFETY: AFD wrote its reply into the slot's poll block
                    // before posting the packet.
                    let events = unsafe { (*info).Handles[0].Events };
                    if events == 0 {
                        // Nothing to report (the poll ended without an
                        // event): wait again.
                        match self.iocp_afd_poll(idx, s.fd, READABLE, Kind::Poll) {
                            Start::Pending => return,
                            Start::Done(res) => res,
                        }
                    } else {
                        (s.op_flags & (POLLIN | POLLOUT)) as i32
                    }
                }
            }
        };
        self.iocp_complete(idx, res);
    }

    /// Record a result and wake (or release) whoever owns the slot.
    fn iocp_complete(&mut self, idx: u32, res: i32) {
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
        // Where the receive put its data in the pool buffer.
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
                    w.wake();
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
                    w.wake();
                }
            }
            SlotState::Orphan { .. } => {
                super::release_item(pool.as_deref(), slot.result_is_fd, res, flags, off);
                self.free_slot(idx);
            }
            other => slot.state = other,
        }
    }

    /// Wait for completions (up to `timeout`; `None` blocks) and finish
    /// their operations.
    pub(super) fn iocp_wait(&mut self, mut timeout: Option<Duration>) -> io::Result<()> {
        loop {
            let io = self.io();
            let mut armed = false;
            let ms = match timeout {
                None => INFINITE,
                Some(d) if d.is_zero() => 0,
                // A short timeout through the high-resolution timer: the
                // port's own would round it up to the next system tick.
                Some(d)
                    if d < Duration::from_millis(100)
                        && io.timer.as_ref().is_some_and(|t| t.arm(io.port, d)) =>
                {
                    armed = true;
                    INFINITE
                }
                // Round up: never wake before a timer is due.
                Some(d) => d.as_nanos().div_ceil(1_000_000).min(INFINITE as u128 - 1) as u32,
            };
            let mut n = 0u32;
            // SAFETY: `events` is a live, exclusive slice of `EVENTS` entries.
            let ok = unsafe {
                sys::GetQueuedCompletionStatusEx(
                    io.port,
                    io.events.as_mut_ptr(),
                    EVENTS as u32,
                    &mut n,
                    ms,
                    0,
                )
            };
            if armed {
                if let Some(t) = &io.timer {
                    t.disarm();
                }
            }
            if ok == 0 {
                match sys::last_error() {
                    WAIT_TIMEOUT => n = 0,
                    e => return Err(io::Error::from_raw_os_error(e)),
                }
            }
            for i in 0..n as usize {
                let io = self.io();
                let e = io.events[i];
                if e.lpOverlapped.is_null() {
                    // A wakeup from another thread.
                    continue;
                }
                let w = e.lpOverlapped as *const WinSlot;
                // SAFETY: every `OVERLAPPED` we hand the kernel is the first
                // field of a `WinSlot`, in a slab that is never freed while
                // its runtime runs. `port` and `idx` are set when the slot
                // is created and never change, so reading them from another
                // core's slot is not a race.
                let (owner, idx) = unsafe { ((*w).port, (*w).idx) };
                if owner != io.port as usize {
                    // Started by another core on a handle tied to ours:
                    // pass the packet on unchanged.
                    // SAFETY: `owner` is that core's live completion port.
                    unsafe {
                        sys::PostQueuedCompletionStatus(
                            owner as HANDLE,
                            e.dwNumberOfBytesTransferred,
                            e.lpCompletionKey,
                            e.lpOverlapped,
                        )
                    };
                    continue;
                }
                self.iocp_finish(idx, e.dwNumberOfBytesTransferred);
            }
            if (n as usize) < EVENTS {
                return Ok(());
            }
            timeout = Some(Duration::ZERO);
        }
    }

    /// Cancel everything in flight and wait (up to 5 s) for the kernel to
    /// let go of it.
    pub(super) fn iocp_shutdown(&mut self) {
        let total = (self.chunks.len() * super::CHUNK) as u32;
        let in_kernel =
            |d: &mut Driver| -> bool { (0..total).any(|i| d.slot(i).win.kind != Kind::Idle) };
        for idx in 0..total {
            if self.slot(idx).win.kind != Kind::Idle {
                self.iocp_cancel(idx);
            }
        }
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while in_kernel(self) && std::time::Instant::now() < deadline {
            let _ = self.iocp_wait(Some(Duration::from_millis(10)));
        }
        // Fail whatever never went to the kernel or was released.
        for idx in 0..total {
            if self.slot(idx).win.kind == Kind::Idle
                && matches!(
                    self.slot(idx).state,
                    SlotState::Pending { .. } | SlotState::Multi { done: false, .. }
                )
            {
                self.iocp_complete(idx, -sys::ECANCELED);
            }
        }
        for chunk in self.chunks.iter_mut() {
            for slot in chunk.iter_mut() {
                if slot.win.kind != Kind::Idle {
                    // The kernel never released it: leaking is the only
                    // memory-safe choice.
                    if let SlotState::Orphan { _keep } = &mut slot.state {
                        std::mem::forget(_keep.take());
                    }
                }
            }
        }
    }
}

/// AFD events that make a socket readable (or show it failed or closed).
const READABLE: u32 = sys::AFD_POLL_RECEIVE
    | sys::AFD_POLL_ACCEPT
    | sys::AFD_POLL_DISCONNECT
    | sys::AFD_POLL_ABORT
    | sys::AFD_POLL_LOCAL_CLOSE
    | sys::AFD_POLL_CONNECT_FAIL;

/// The Winsock error of a failed overlapped socket operation.
fn wsa_result(target: usize, ov: *mut OVERLAPPED) -> i32 {
    let (mut n, mut flags) = (0u32, 0u32);
    // SAFETY: `ov` is the finished operation's `OVERLAPPED` on `target`.
    let ok = unsafe { sys::WSAGetOverlappedResult(target, ov, &mut n, 0, &mut flags) };
    if ok != 0 {
        0
    } else {
        sys::wsa_error()
    }
}

/// How a Winsock call that may be overlapped started. `room` is the space
/// a datagram receive offered, which a cut datagram fills.
fn wsa_started(r: i32, n: u32, mode: u8, room: Option<u32>) -> Start {
    if r == 0 {
        return if mode == handles::ASYNC {
            Start::Pending
        } else {
            Start::Done(n as i32)
        };
    }
    match sys::wsa_error() {
        sys::WSA_IO_PENDING => Start::Pending,
        sys::EMSGSIZE if room.is_some() => Start::Done(room.unwrap_or(0) as i32),
        e => Start::Done(-e),
    }
}

/// `ConnectEx` succeeded: let the socket know it is connected (otherwise
/// `getpeername` and `shutdown` fail on it).
fn connected(fd: i32) -> i32 {
    match sys::setsockopt_socket(fd, sys::SO_UPDATE_CONNECT_CONTEXT, None) {
        Ok(()) => 0,
        Err(e) => -e.raw_os_error().unwrap_or(sys::EINVAL),
    }
}
