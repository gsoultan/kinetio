//! macOS and FreeBSD system interface: the BSD socket API and `kqueue`,
//! declared by hand.
//!
//! Neither system promises stable system call numbers to programs, so unlike
//! on Linux the calls go through the C library (`libSystem` on macOS, `libc`
//! on FreeBSD), which every program there links anyway, Rust's standard
//! library included. Nothing else is used: the declarations below are written
//! out here instead of coming from the `libc` crate. Where the two systems
//! differ (a few constants, the size of `struct kevent`), the item is
//! declared once per system.
//!
//! The functions keep the shapes of their Linux counterparts in
//! `sys/linux.rs`, including the flags macOS lacks (`SOCK_CLOEXEC`,
//! `SOCK_NONBLOCK`, `accept4`, `MSG_NOSIGNAL`), which are emulated here on
//! both systems, so the code above `sys` does not need to know which system
//! it runs on.

#![allow(
    dead_code,
    non_camel_case_types,
    missing_docs,
    missing_debug_implementations,
    clippy::missing_safety_doc
)]

use std::io;

type c_int = i32;
type socklen_t = u32;

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct timespec {
    pub tv_sec: i64,
    pub tv_nsec: i64,
}

/// `struct kevent`. macOS: the 64-bit layout without `ext`. FreeBSD 12 and
/// later: with the four `ext` words.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct kevent {
    pub ident: usize,
    pub filter: i16,
    pub flags: u16,
    pub fflags: u32,
    #[cfg(target_os = "macos")]
    pub data: isize,
    #[cfg(target_os = "freebsd")]
    pub data: i64,
    pub udata: *mut u8,
    #[cfg(target_os = "freebsd")]
    pub ext: [u64; 4],
}

impl kevent {
    pub const fn new(ident: usize, filter: i16, flags: u16, fflags: u32) -> kevent {
        kevent {
            ident,
            filter,
            flags,
            fflags,
            data: 0,
            udata: std::ptr::null_mut(),
            #[cfg(target_os = "freebsd")]
            ext: [0; 4],
        }
    }
}

#[cfg(target_os = "macos")]
const _: () = assert!(std::mem::size_of::<kevent>() == 32);
#[cfg(target_os = "freebsd")]
const _: () = assert!(std::mem::size_of::<kevent>() == 64);

extern "C" {
    fn __error() -> *mut c_int;
    #[link_name = "close"]
    fn c_close(fd: c_int) -> c_int;
    // The exact C signatures: newer compilers check declarations of the
    // symbols the standard library itself uses.
    #[link_name = "read"]
    fn c_read(fd: c_int, buf: *mut std::ffi::c_void, len: usize) -> isize;
    #[link_name = "write"]
    fn c_write(fd: c_int, buf: *const std::ffi::c_void, len: usize) -> isize;
    fn pread(fd: c_int, buf: *mut u8, len: usize, off: i64) -> isize;
    fn pwrite(fd: c_int, buf: *const u8, len: usize, off: i64) -> isize;
    fn fcntl(fd: c_int, cmd: c_int, ...) -> c_int;
    fn openat(dirfd: c_int, path: *const u8, flags: c_int, ...) -> c_int;
    fn fsync(fd: c_int) -> c_int;
    fn lseek(fd: c_int, off: i64, whence: c_int) -> i64;
    #[link_name = "socket"]
    fn c_socket(domain: c_int, ty: c_int, protocol: c_int) -> c_int;
    #[link_name = "socketpair"]
    fn c_socketpair(domain: c_int, ty: c_int, protocol: c_int, fds: *mut c_int) -> c_int;
    #[link_name = "bind"]
    fn c_bind(fd: c_int, addr: *const u8, len: socklen_t) -> c_int;
    #[link_name = "listen"]
    fn c_listen(fd: c_int, backlog: c_int) -> c_int;
    fn accept(fd: c_int, addr: *mut u8, len: *mut socklen_t) -> c_int;
    fn connect(fd: c_int, addr: *const u8, len: socklen_t) -> c_int;
    #[link_name = "getsockname"]
    fn c_getsockname(fd: c_int, addr: *mut u8, len: *mut socklen_t) -> c_int;
    #[link_name = "getpeername"]
    fn c_getpeername(fd: c_int, addr: *mut u8, len: *mut socklen_t) -> c_int;
    fn setsockopt(fd: c_int, level: c_int, name: c_int, value: *const u8, len: socklen_t) -> c_int;
    fn getsockopt(
        fd: c_int,
        level: c_int,
        name: c_int,
        value: *mut u8,
        len: *mut socklen_t,
    ) -> c_int;
    fn recv(fd: c_int, buf: *mut u8, len: usize, flags: c_int) -> isize;
    fn send(fd: c_int, buf: *const u8, len: usize, flags: c_int) -> isize;
    fn sendto(
        fd: c_int,
        buf: *const u8,
        len: usize,
        flags: c_int,
        addr: *const u8,
        addr_len: u32,
    ) -> isize;
    fn recvfrom(
        fd: c_int,
        buf: *mut u8,
        len: usize,
        flags: c_int,
        addr: *mut u8,
        addr_len: *mut u32,
    ) -> isize;
    fn recvmsg(fd: c_int, msg: *mut msghdr, flags: c_int) -> isize;
    fn sendmsg(fd: c_int, msg: *const msghdr, flags: c_int) -> isize;
    #[link_name = "shutdown"]
    fn c_shutdown(fd: c_int, how: c_int) -> c_int;
    #[link_name = "kqueue"]
    fn c_kqueue() -> c_int;
    #[link_name = "kevent"]
    fn c_kevent(
        kq: c_int,
        changes: *const kevent,
        nchanges: c_int,
        events: *mut kevent,
        nevents: c_int,
        timeout: *const timespec,
    ) -> c_int;
    fn clock_gettime(clock: u32, tp: *mut timespec) -> c_int;
    #[link_name = "signal"]
    fn c_signal(sig: c_int, handler: usize) -> usize;
    #[cfg(target_os = "freebsd")]
    fn cpuset_setaffinity(
        level: c_int,
        which: c_int,
        id: i64,
        setsize: usize,
        mask: *const u8,
    ) -> c_int;
}

#[inline(always)]
fn errno() -> i32 {
    // SAFETY: `__error` returns the calling thread's errno slot, valid for the thread's life.
    unsafe { *__error() }
}

/// `Ok(ret)`, or the errno as an `io::Error` when `ret` is -1.
#[inline(always)]
fn check(ret: c_int) -> io::Result<c_int> {
    if ret < 0 {
        Err(io::Error::from_raw_os_error(errno()))
    } else {
        Ok(ret)
    }
}

/// A raw result in the Linux style: the value, or `-errno`.
#[inline(always)]
fn raw(ret: isize) -> isize {
    if ret < 0 {
        -(errno() as isize)
    } else {
        ret
    }
}

// ---------------------------------------------------------------------------
// errno values used by the runtime (sys/errno.h)
// ---------------------------------------------------------------------------

pub const EPERM: i32 = 1;
pub const ENOENT: i32 = 2;
pub const EINTR: i32 = 4;
pub const EBADF: i32 = 9;
pub const ENOMEM: i32 = 12;
pub const EBUSY: i32 = 16;
pub const EEXIST: i32 = 17;
pub const EINVAL: i32 = 22;
pub const ESPIPE: i32 = 29;
pub const EAGAIN: i32 = 35;
pub const EINPROGRESS: i32 = 36;
pub const EALREADY: i32 = 37;
pub const ENOTSUP: i32 = 45;
pub const ENOBUFS: i32 = 55;
pub const ENOTCONN: i32 = 57;
pub const ENOSYS: i32 = 78;
#[cfg(target_os = "macos")]
pub const ECANCELED: i32 = 89;
#[cfg(target_os = "freebsd")]
pub const ECANCELED: i32 = 85;
/// Only io_uring reports it; FreeBSD has no `ETIME`, so it gets a number no
/// call returns there.
#[cfg(target_os = "macos")]
pub const ETIME: i32 = 101;
#[cfg(target_os = "freebsd")]
pub const ETIME: i32 = 1_000_001;
#[cfg(target_os = "macos")]
pub const EOPNOTSUPP: i32 = 102;
#[cfg(target_os = "freebsd")]
pub const EOPNOTSUPP: i32 = 45;

// ---------------------------------------------------------------------------
// Files and descriptors
// ---------------------------------------------------------------------------

#[cfg(target_os = "macos")]
const F_DUPFD_CLOEXEC: c_int = 67;
const F_SETFD: c_int = 2;
const F_GETFL: c_int = 3;
const F_SETFL: c_int = 4;
const FD_CLOEXEC: c_int = 1;
#[cfg(target_os = "macos")]
const F_FULLFSYNC: c_int = 51;
pub const O_NONBLOCK: usize = 0x4;

#[cfg(target_os = "macos")]
pub const AT_FDCWD: i32 = -2;
#[cfg(target_os = "freebsd")]
pub const AT_FDCWD: i32 = -100;
#[cfg(target_os = "macos")]
pub const AT_SYMLINK_NOFOLLOW: u32 = 0x20;
#[cfg(target_os = "freebsd")]
pub const AT_SYMLINK_NOFOLLOW: u32 = 0x200;
pub const O_RDONLY: u32 = 0;
pub const O_WRONLY: u32 = 1;
pub const O_RDWR: u32 = 2;
pub const O_APPEND: u32 = 0x8;
pub const O_CREAT: u32 = 0x200;
pub const O_TRUNC: u32 = 0x400;
pub const O_EXCL: u32 = 0x800;
#[cfg(target_os = "macos")]
pub const O_CLOEXEC: u32 = 0x0100_0000;
#[cfg(target_os = "freebsd")]
pub const O_CLOEXEC: u32 = 0x0010_0000;

pub fn close(fd: i32) {
    // SAFETY: no pointer arguments; a bad fd only yields an error. Callers only pass fds they
    // own.
    unsafe {
        c_close(fd);
    }
}

pub unsafe fn read(fd: i32, buf: *mut u8, len: usize) -> io::Result<usize> {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        let r = c_read(fd, buf.cast(), len);
        if r < 0 {
            Err(io::Error::from_raw_os_error(errno()))
        } else {
            Ok(r as usize)
        }
    }
}

pub unsafe fn write(fd: i32, buf: *const u8, len: usize) -> io::Result<usize> {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        let r = c_write(fd, buf.cast(), len);
        if r < 0 {
            Err(io::Error::from_raw_os_error(errno()))
        } else {
            Ok(r as usize)
        }
    }
}

fn set_cloexec(fd: i32) -> io::Result<()> {
    // SAFETY: `F_SETFD` takes one int argument and touches no memory of ours.
    check(unsafe { fcntl(fd, F_SETFD, FD_CLOEXEC) }).map(|_| ())
}

/// Another descriptor for what `fd` refers to.
#[cfg(target_os = "macos")]
pub fn dup(fd: i32) -> io::Result<i32> {
    // SAFETY: `F_DUPFD_CLOEXEC` takes one int argument and touches no memory of ours.
    check(unsafe { fcntl(fd, F_DUPFD_CLOEXEC, 0 as c_int) })
}

pub fn set_nonblocking(fd: i32) -> io::Result<()> {
    // SAFETY: `F_GETFL`/`F_SETFL` take at most one int argument and touch no memory of ours.
    unsafe {
        let flags = check(fcntl(fd, F_GETFL))?;
        if flags & O_NONBLOCK as c_int == 0 {
            check(fcntl(fd, F_SETFL, flags | O_NONBLOCK as c_int))?;
        }
    }
    Ok(())
}

#[inline(always)]
pub unsafe fn raw_read(fd: i32, buf: *mut u8, len: usize) -> isize {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe { raw(c_read(fd, buf.cast(), len)) }
}

#[inline(always)]
pub unsafe fn raw_write(fd: i32, buf: *const u8, len: usize) -> isize {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe { raw(c_write(fd, buf.cast(), len)) }
}

#[inline(always)]
pub unsafe fn raw_pread(fd: i32, buf: *mut u8, len: usize, off: u64) -> isize {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe { raw(pread(fd, buf, len, off as i64)) }
}

#[inline(always)]
pub unsafe fn raw_pwrite(fd: i32, buf: *const u8, len: usize, off: u64) -> isize {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe { raw(pwrite(fd, buf, len, off as i64)) }
}

/// `openat(2)`. `O_CLOEXEC` is honoured by the system itself.
#[inline(always)]
pub unsafe fn raw_openat(dirfd: i32, path: *const u8, flags: u32, mode: u32) -> isize {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe { raw(openat(dirfd, path, flags as c_int, mode as c_int) as isize) }
}

/// Flush a file to stable storage. `fsync` on macOS only reaches the
/// drive's cache, so, like `std::fs::File::sync_all`, this asks for
/// `F_FULLFSYNC` and falls back to `fsync` where the file system lacks it.
#[cfg(target_os = "macos")]
#[inline(always)]
pub unsafe fn raw_fsync(fd: i32, _datasync: bool) -> isize {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        if fcntl(fd, F_FULLFSYNC) == 0 {
            return 0;
        }
        raw(fsync(fd) as isize)
    }
}

/// Flush a file to stable storage. FreeBSD's `fsync` reaches the drive.
#[cfg(target_os = "freebsd")]
#[inline(always)]
pub unsafe fn raw_fsync(fd: i32, _datasync: bool) -> isize {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe { raw(fsync(fd) as isize) }
}

// ---------------------------------------------------------------------------
// Cross-thread wakeups: an EVFILT_USER event on the core's kqueue
// ---------------------------------------------------------------------------

pub const EVFILT_READ: i16 = -1;
pub const EVFILT_WRITE: i16 = -2;
#[cfg(target_os = "macos")]
pub const EVFILT_USER: i16 = -10;
#[cfg(target_os = "freebsd")]
pub const EVFILT_USER: i16 = -11;
pub const EV_ADD: u16 = 0x1;
pub const EV_DELETE: u16 = 0x2;
pub const EV_CLEAR: u16 = 0x20;
pub const EV_ERROR: u16 = 0x4000;
pub const EV_EOF: u16 = 0x8000;
pub const NOTE_TRIGGER: u32 = 0x0100_0000;
/// The `ident` of the wakeup event. Never a file descriptor, because it is
/// registered with `EVFILT_USER`, whose identifiers are separate.
pub const WAKE_IDENT: usize = 0;

/// The handle other threads use to wake a sleeping core. On macOS it is
/// the core's kqueue itself, with a user event registered on it: the
/// driver sleeps in `kevent` on the same queue, so a wakeup costs one
/// `kevent` call and no extra descriptor.
pub fn notifier() -> io::Result<i32> {
    // SAFETY: `kqueue` takes no arguments.
    let kq = check(unsafe { c_kqueue() })?;
    let ev = kevent::new(WAKE_IDENT, EVFILT_USER, EV_ADD | EV_CLEAR, 0);
    let setup = set_cloexec(kq).and_then(|_| kevent_change(kq, &[ev]));
    if let Err(e) = setup {
        close(kq);
        return Err(e);
    }
    Ok(kq)
}

/// Wake the core that sleeps on `notifier`.
#[inline]
pub fn notify(notifier: i32) {
    let ev = kevent::new(WAKE_IDENT, EVFILT_USER, 0, NOTE_TRIGGER);
    let _ = kevent_change(notifier, &[ev]);
}

pub fn close_notifier(notifier: i32) {
    close(notifier);
}

/// Whether `fd` has a file offset: true for regular files, false for
/// sockets, pipes and kqueues.
pub fn is_seekable(fd: i32) -> bool {
    const SEEK_CUR: c_int = 1;
    // SAFETY: `lseek` only reads the descriptor's offset; a bad fd fails.
    unsafe { lseek(fd, 0, SEEK_CUR) >= 0 }
}

/// Apply `changes` to the kqueue `kq`, without collecting events.
pub fn kevent_change(kq: i32, changes: &[kevent]) -> io::Result<()> {
    // SAFETY: `changes` is a live slice of `changes.len()` entries; no events are returned.
    let r = unsafe {
        c_kevent(
            kq,
            changes.as_ptr(),
            changes.len() as c_int,
            std::ptr::null_mut(),
            0,
            std::ptr::null(),
        )
    };
    check(r).map(|_| ())
}

/// Wait for events on `kq`, up to `timeout` (`None` blocks).
pub fn kevent_wait(
    kq: i32,
    events: &mut [kevent],
    timeout: Option<std::time::Duration>,
) -> io::Result<usize> {
    let ts;
    let tsp = match timeout {
        Some(d) => {
            ts = timespec {
                tv_sec: d.as_secs().min(i64::MAX as u64) as i64,
                tv_nsec: d.subsec_nanos() as i64,
            };
            &ts as *const timespec
        }
        None => std::ptr::null(),
    };
    // SAFETY: `events` is a live, exclusive slice of `events.len()` entries, and `tsp` is null
    // or points to `ts`, which lives until the call returns.
    let r = unsafe {
        c_kevent(
            kq,
            std::ptr::null(),
            0,
            events.as_mut_ptr(),
            events.len() as c_int,
            tsp,
        )
    };
    check(r).map(|n| n as usize)
}

// ---------------------------------------------------------------------------
// CPUs and CPU time
// ---------------------------------------------------------------------------

/// macOS has no way to tie a thread to CPUs (its affinity API is only a
/// hint, and Apple silicon ignores it), so cores run where the scheduler
/// puts them.
#[cfg(target_os = "macos")]
pub fn run_on(_cpus: &[usize]) -> io::Result<()> {
    Err(io::ErrorKind::Unsupported.into())
}

/// Let the calling thread, and the threads it starts from now on, run on
/// these CPUs only, with `cpuset_setaffinity`.
#[cfg(target_os = "freebsd")]
pub fn run_on(cpus: &[usize]) -> io::Result<()> {
    const CPU_LEVEL_WHICH: c_int = 3;
    const CPU_WHICH_TID: c_int = 1;
    // `cpuset_t` is 1024 bits since FreeBSD 14 and 256 bits before; the
    // kernel wants at least its own size, and at most its maximum, so try
    // the larger first.
    let mut mask = [0u64; 16];
    for &cpu in cpus {
        let Some(word) = mask.get_mut(cpu / 64) else {
            return Err(io::ErrorKind::InvalidInput.into());
        };
        *word |= 1 << (cpu % 64);
    }
    let most = cpus.iter().copied().max().unwrap_or(0);
    let mut last = io::Error::from(io::ErrorKind::Unsupported);
    for bytes in [128usize, 32] {
        if most >= bytes * 8 {
            continue;
        }
        // SAFETY: `mask` is a live buffer of at least `bytes` bytes; id -1 means the calling
        // thread.
        let r = unsafe {
            cpuset_setaffinity(
                CPU_LEVEL_WHICH,
                CPU_WHICH_TID,
                -1,
                bytes,
                mask.as_ptr().cast(),
            )
        };
        match check(r) {
            Ok(_) => return Ok(()),
            Err(e) => last = e,
        }
    }
    Err(last)
}

/// macOS and FreeBSD do not tell a thread which CPU it runs on.
pub fn getcpu() -> io::Result<(usize, usize)> {
    Err(io::ErrorKind::Unsupported.into())
}

/// Every CPU the system has.
pub fn allowed_cpus() -> Vec<usize> {
    let n = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    (0..n).collect()
}

pub const RUSAGE_SELF: i32 = 0;
pub const RUSAGE_THREAD: i32 = 1;
#[cfg(target_os = "macos")]
const CLOCK_PROCESS_CPUTIME_ID: u32 = 12;
#[cfg(target_os = "macos")]
const CLOCK_THREAD_CPUTIME_ID: u32 = 16;
#[cfg(target_os = "freebsd")]
const CLOCK_PROCESS_CPUTIME_ID: u32 = 15;
#[cfg(target_os = "freebsd")]
const CLOCK_THREAD_CPUTIME_ID: u32 = 14;

/// CPU time (user + system) consumed by the process or the calling thread.
pub fn cpu_time(who: i32) -> std::time::Duration {
    let clock = if who == RUSAGE_THREAD {
        CLOCK_THREAD_CPUTIME_ID
    } else {
        CLOCK_PROCESS_CPUTIME_ID
    };
    let mut ts = timespec::default();
    // SAFETY: `ts` is a live local `timespec`.
    unsafe { clock_gettime(clock, &mut ts) };
    std::time::Duration::new(ts.tv_sec as u64, ts.tv_nsec as u32)
}

/// CPU time that the calling thread has used so far, to compare with an
/// earlier value; what it counts differs from system to system.
pub(crate) fn thread_cpu() -> u64 {
    cpu_time(RUSAGE_THREAD).as_nanos() as u64
}

// ---------------------------------------------------------------------------
// Sockets
// ---------------------------------------------------------------------------

pub const AF_UNIX: u16 = 1;
pub const AF_INET: u16 = 2;
#[cfg(target_os = "macos")]
pub const AF_INET6: u16 = 30;
#[cfg(target_os = "freebsd")]
pub const AF_INET6: u16 = 28;
pub const SOCK_STREAM: usize = 1;
pub const SOCK_DGRAM: usize = 2;
/// Not a macOS flag: `socket` and `raw_accept4` below set `FD_CLOEXEC`
/// themselves when they see it.
pub const SOCK_CLOEXEC: usize = 1 << 28;
/// Not a macOS flag either: `socket` and `raw_accept4` set `O_NONBLOCK`.
pub const SOCK_NONBLOCK: usize = 1 << 29;
pub const SOL_SOCKET: usize = 0xffff;
pub const SO_REUSEADDR: usize = 0x4;
pub const SO_BROADCAST: usize = 0x20;
pub const SO_REUSEPORT: usize = 0x200;
/// `SO_REUSEPORT` that also spreads connections over the sockets sharing the
/// port, which on FreeBSD is an option of its own (12.0).
#[cfg(target_os = "freebsd")]
pub const SO_REUSEPORT_LB: usize = 0x10000;
pub const SO_ERROR: usize = 0x1007;
#[cfg(target_os = "macos")]
pub const SO_NOSIGPIPE: usize = 0x1022;
#[cfg(target_os = "freebsd")]
pub const SO_NOSIGPIPE: usize = 0x0800;
pub const IPPROTO_TCP: usize = 6;
pub const IPPROTO_IPV6: usize = 41;
pub const TCP_NODELAY: usize = 1;
pub const IPV6_V6ONLY: usize = 27;
/// macOS has no `MSG_NOSIGNAL`; every socket kinetio makes or accepts has
/// `SO_NOSIGPIPE` set instead.
pub const MSG_NOSIGNAL: u32 = 0;
pub const MSG_DONTWAIT: u32 = 0x80;
/// Only io_uring acts on it for sends (it keeps sending until all is
/// taken); a partial send is resent by the caller anyway, so it is not set.
pub const MSG_WAITALL: u32 = 0;
pub const MSG_PEEK: u32 = 0x2;
pub const SHUT_RD: usize = 0;
pub const SHUT_WR: usize = 1;
pub const SHUT_RDWR: usize = 2;

/// Length of `sun_path` in `struct sockaddr_un`.
const SUN_PATH: usize = 104;

#[repr(C)]
#[derive(Clone, Copy)]
pub struct sockaddr_in {
    pub sin_len: u8,
    pub sin_family: u8,
    pub sin_port: u16,
    pub sin_addr: [u8; 4],
    pub sin_zero: [u8; 8],
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct sockaddr_in6 {
    pub sin6_len: u8,
    pub sin6_family: u8,
    pub sin6_port: u16,
    pub sin6_flowinfo: u32,
    pub sin6_addr: [u8; 16],
    pub sin6_scope_id: u32,
}

/// Storage large enough for any socket address kinetio uses.
#[repr(C, align(8))]
#[derive(Clone, Copy)]
pub struct SockAddrBuf {
    pub bytes: [u8; 128],
}

impl SockAddrBuf {
    pub fn zeroed() -> Self {
        SockAddrBuf { bytes: [0; 128] }
    }

    /// Encode a `SocketAddr`, returning the buffer and the address length.
    pub fn from_std(addr: &std::net::SocketAddr) -> (Self, u32) {
        let mut buf = Self::zeroed();
        let len = match addr {
            std::net::SocketAddr::V4(a) => {
                let sa = sockaddr_in {
                    sin_len: std::mem::size_of::<sockaddr_in>() as u8,
                    sin_family: AF_INET as u8,
                    sin_port: a.port().to_be(),
                    sin_addr: a.ip().octets(),
                    sin_zero: [0; 8],
                };
                // SAFETY: `bytes` is 128 bytes and 8-aligned, enough for a `sockaddr_in`.
                unsafe { std::ptr::write(buf.bytes.as_mut_ptr() as *mut sockaddr_in, sa) };
                std::mem::size_of::<sockaddr_in>()
            }
            std::net::SocketAddr::V6(a) => {
                let sa = sockaddr_in6 {
                    sin6_len: std::mem::size_of::<sockaddr_in6>() as u8,
                    sin6_family: AF_INET6 as u8,
                    sin6_port: a.port().to_be(),
                    sin6_flowinfo: a.flowinfo(),
                    sin6_addr: a.ip().octets(),
                    sin6_scope_id: a.scope_id(),
                };
                // SAFETY: `bytes` is 128 bytes and 8-aligned, enough for a `sockaddr_in6`.
                unsafe { std::ptr::write(buf.bytes.as_mut_ptr() as *mut sockaddr_in6, sa) };
                std::mem::size_of::<sockaddr_in6>()
            }
        };
        (buf, len as u32)
    }

    /// Decode into a `SocketAddr`.
    pub fn to_std(&self) -> io::Result<std::net::SocketAddr> {
        match self.bytes[1] as u16 {
            AF_INET => {
                // SAFETY: `bytes` is 128 bytes and 8-aligned, and `sockaddr_in` is plain old
                // data, so any bit pattern is a valid value.
                let sa = unsafe { std::ptr::read(self.bytes.as_ptr() as *const sockaddr_in) };
                Ok(std::net::SocketAddr::V4(std::net::SocketAddrV4::new(
                    sa.sin_addr.into(),
                    u16::from_be(sa.sin_port),
                )))
            }
            AF_INET6 => {
                // SAFETY: as above, for `sockaddr_in6`.
                let sa = unsafe { std::ptr::read(self.bytes.as_ptr() as *const sockaddr_in6) };
                Ok(std::net::SocketAddr::V6(std::net::SocketAddrV6::new(
                    sa.sin6_addr.into(),
                    u16::from_be(sa.sin6_port),
                    sa.sin6_flowinfo,
                    sa.sin6_scope_id,
                )))
            }
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "unsupported address family",
            )),
        }
    }

    /// Encode a Unix socket path. Returns the buffer and the address length.
    pub fn from_path(path: &std::path::Path) -> io::Result<(Self, u32)> {
        use std::os::unix::ffi::OsStrExt;
        let bytes = path.as_os_str().as_bytes();
        // sun_path needs a terminating NUL.
        if bytes.len() >= SUN_PATH {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Unix socket path longer than 103 bytes",
            ));
        }
        let mut buf = Self::zeroed();
        let len = 2 + bytes.len() + 1;
        buf.bytes[0] = len as u8;
        buf.bytes[1] = AF_UNIX as u8;
        buf.bytes[2..2 + bytes.len()].copy_from_slice(bytes);
        Ok((buf, len as u32))
    }

    /// The path of a Unix socket address of length `len`, if it has one.
    pub fn unix_path(&self, len: u32) -> Option<std::path::PathBuf> {
        self.unix_path_ref(len).map(Into::into)
    }

    /// Like [`unix_path`](Self::unix_path), borrowing instead of allocating.
    pub fn unix_path_ref(&self, len: u32) -> Option<&std::path::Path> {
        use std::os::unix::ffi::OsStrExt;
        let len = (len as usize).min(self.bytes.len());
        if len <= 2 || self.bytes[1] as u16 != AF_UNIX {
            return None;
        }
        let raw = &self.bytes[2..len];
        let end = raw.iter().position(|&b| b == 0).unwrap_or(raw.len());
        if end == 0 {
            return None;
        }
        Some(std::path::Path::new(std::ffi::OsStr::from_bytes(
            &raw[..end],
        )))
    }
}

/// `struct iovec`.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct iovec {
    pub iov_base: *mut u8,
    pub iov_len: usize,
}

/// `struct msghdr`. Unlike Linux, the lengths are `int`s.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct msghdr {
    pub msg_name: *mut u8,
    pub msg_namelen: u32,
    pub msg_iov: *mut iovec,
    pub msg_iovlen: i32,
    pub msg_control: *mut u8,
    pub msg_controllen: u32,
    pub msg_flags: i32,
}

impl msghdr {
    pub const fn zeroed() -> Self {
        msghdr {
            msg_name: std::ptr::null_mut(),
            msg_namelen: 0,
            msg_iov: std::ptr::null_mut(),
            msg_iovlen: 0,
            msg_control: std::ptr::null_mut(),
            msg_controllen: 0,
            msg_flags: 0,
        }
    }
}

/// Apply the emulated `SOCK_CLOEXEC`/`SOCK_NONBLOCK` flags to a new socket
/// and turn off `SIGPIPE` for it. Closes `fd` on failure.
fn socket_setup(fd: i32, flags: usize) -> io::Result<i32> {
    let r = (|| {
        if flags & SOCK_CLOEXEC != 0 {
            set_cloexec(fd)?;
        }
        // Always non-blocking, whatever was asked: the kqueue backend and
        // `io::PollStream` must never wait in a call, and on macOS
        // `MSG_DONTWAIT` is not a reliable substitute for a non-blocking
        // socket.
        set_nonblocking(fd)?;
        // Unix datagram and stream sockets support it as well as TCP.
        setsockopt_int(fd, SOL_SOCKET, SO_NOSIGPIPE, 1)
    })();
    match r {
        Ok(()) => Ok(fd),
        Err(e) => {
            close(fd);
            Err(e)
        }
    }
}

pub fn socket(family: u16, ty: usize) -> io::Result<i32> {
    let base = ty & !(SOCK_CLOEXEC | SOCK_NONBLOCK);
    // SAFETY: no pointer arguments.
    let fd = check(unsafe { c_socket(family as c_int, base as c_int, 0) })?;
    socket_setup(fd, ty | SOCK_CLOEXEC)
}

pub fn socketpair(family: u16, ty: usize) -> io::Result<(i32, i32)> {
    let base = ty & !(SOCK_CLOEXEC | SOCK_NONBLOCK);
    let mut fds = [0 as c_int; 2];
    // SAFETY: `fds` is a live local array of two ints, as `socketpair` expects.
    check(unsafe { c_socketpair(family as c_int, base as c_int, 0, fds.as_mut_ptr()) })?;
    let a = socket_setup(fds[0], ty | SOCK_CLOEXEC);
    let b = socket_setup(fds[1], ty | SOCK_CLOEXEC);
    match (a, b) {
        (Ok(a), Ok(b)) => Ok((a, b)),
        (Ok(fd), Err(e)) | (Err(e), Ok(fd)) => {
            close(fd);
            Err(e)
        }
        (Err(e), Err(_)) => Err(e),
    }
}

pub fn setsockopt_int(fd: i32, level: usize, name: usize, value: i32) -> io::Result<()> {
    // SAFETY: `value` is a live `i32` and its size (4) is passed with it.
    check(unsafe {
        setsockopt(
            fd,
            level as c_int,
            name as c_int,
            &value as *const i32 as *const u8,
            4,
        )
    })
    .map(|_| ())
}

pub fn getsockopt_int(fd: i32, level: usize, name: usize) -> io::Result<i32> {
    let mut value: i32 = 0;
    let mut len: socklen_t = 4;
    // SAFETY: `value` and `len` are live locals; `len` holds `value`'s size.
    check(unsafe {
        getsockopt(
            fd,
            level as c_int,
            name as c_int,
            &mut value as *mut i32 as *mut u8,
            &mut len,
        )
    })?;
    Ok(value)
}

/// Whether `fd` is a TCP socket: a stream with an internet address.
pub fn is_tcp(fd: i32) -> bool {
    const SO_TYPE: usize = 0x1008;
    matches!(getsockopt_int(fd, SOL_SOCKET, SO_TYPE), Ok(t) if t == SOCK_STREAM as i32)
        && getsockname(fd).is_ok()
}

pub fn bind_raw(fd: i32, addr: &SockAddrBuf, len: u32) -> io::Result<()> {
    // SAFETY: `addr` is a live 128-byte buffer and `len` is at most its size.
    check(unsafe { c_bind(fd, addr.bytes.as_ptr(), len) }).map(|_| ())
}

pub fn bind(fd: i32, addr: &std::net::SocketAddr) -> io::Result<()> {
    let (buf, len) = SockAddrBuf::from_std(addr);
    bind_raw(fd, &buf, len)
}

pub fn listen(fd: i32, backlog: i32) -> io::Result<()> {
    // SAFETY: no pointer arguments.
    check(unsafe { c_listen(fd, backlog) }).map(|_| ())
}

/// The raw local or peer address of a socket and its length.
pub fn sockname_raw(peer: bool, fd: i32) -> io::Result<(SockAddrBuf, u32)> {
    let mut buf = SockAddrBuf::zeroed();
    let mut len: socklen_t = buf.bytes.len() as socklen_t;
    // SAFETY: `buf` and `len` are live locals; `len` starts at the buffer's size, so the system
    // writes at most that much.
    let r = unsafe {
        if peer {
            c_getpeername(fd, buf.bytes.as_mut_ptr(), &mut len)
        } else {
            c_getsockname(fd, buf.bytes.as_mut_ptr(), &mut len)
        }
    };
    check(r)?;
    Ok((buf, len))
}

pub fn getsockname(fd: i32) -> io::Result<std::net::SocketAddr> {
    sockname_raw(false, fd)?.0.to_std()
}

pub fn getpeername(fd: i32) -> io::Result<std::net::SocketAddr> {
    sockname_raw(true, fd)?.0.to_std()
}

pub fn shutdown(fd: i32, how: usize) -> io::Result<()> {
    // SAFETY: no pointer arguments.
    check(unsafe { c_shutdown(fd, how as c_int) }).map(|_| ())
}

/// Raw result of a call: the value, or `-errno`.
#[inline(always)]
pub unsafe fn raw_recv(fd: i32, buf: *mut u8, len: usize, flags: u32) -> isize {
    #[cfg(test)]
    super::RECEIVES.with(|n| n.set(n.get() + 1));
    // SAFETY: the caller upholds this function's safety contract.
    unsafe { raw(recv(fd, buf, len, flags as c_int)) }
}

#[inline(always)]
pub unsafe fn raw_send(fd: i32, buf: *const u8, len: usize, flags: u32) -> isize {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe { raw(send(fd, buf, len, flags as c_int)) }
}

/// `send` to an address of `addr_len` bytes, or to the peer if `addr` is null.
#[inline(always)]
pub unsafe fn raw_sendto(
    fd: i32,
    buf: *const u8,
    len: usize,
    flags: u32,
    addr: *const u8,
    addr_len: u32,
) -> isize {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe { raw(sendto(fd, buf, len, flags as c_int, addr, addr_len)) }
}

/// `recv` that also writes the sender to `addr`, unless that is null. `addr_len`
/// says how much room there is and then how long the address is.
#[inline(always)]
pub unsafe fn raw_recvfrom(
    fd: i32,
    buf: *mut u8,
    len: usize,
    flags: u32,
    addr: *mut u8,
    addr_len: *mut u32,
) -> isize {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe { raw(recvfrom(fd, buf, len, flags as c_int, addr, addr_len)) }
}

#[inline(always)]
pub unsafe fn raw_sendmsg(fd: i32, msg: *const msghdr, flags: u32) -> isize {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe { raw(sendmsg(fd, msg, flags as c_int)) }
}

#[inline(always)]
pub unsafe fn raw_recvmsg(fd: i32, msg: *mut msghdr, flags: u32) -> isize {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe { raw(recvmsg(fd, msg, flags as c_int)) }
}

/// `accept4(2)`, emulated: `accept`, then the requested flags, and
/// `SO_NOSIGPIPE` on the new socket.
#[inline(always)]
pub unsafe fn raw_accept4(fd: i32, addr: *mut u8, addrlen: *mut u32, flags: u32) -> isize {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        let r = accept(fd, addr, addrlen);
        if r < 0 {
            return -(errno() as isize);
        }
        match socket_setup(r, flags as usize) {
            Ok(fd) => fd as isize,
            Err(e) => -(e.raw_os_error().unwrap_or(EINVAL) as isize),
        }
    }
}

#[inline(always)]
pub unsafe fn raw_connect(fd: i32, addr: *const u8, len: u32) -> isize {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe { raw(connect(fd, addr, len) as isize) }
}

// ---------------------------------------------------------------------------
// Signals: ignored by default action and watched with EVFILT_SIGNAL
// ---------------------------------------------------------------------------

pub const SIGHUP: i32 = 1;
pub const SIGINT: i32 = 2;
pub const SIGQUIT: i32 = 3;
pub const SIGPIPE: i32 = 13;
pub const SIGTERM: i32 = 15;
pub const SIGCHLD: i32 = 20;
pub const SIGWINCH: i32 = 28;
pub const SIGUSR1: i32 = 30;
pub const SIGUSR2: i32 = 31;

const EVFILT_SIGNAL: i16 = -6;
const SIG_IGN: usize = 1;
const SIG_ERR: usize = usize::MAX;

/// Stop `signals` from running their default action (ending the
/// process). kqueue still records every delivery of an ignored signal, so a
/// signal source sees them.
pub fn block_signals(signals: &[i32]) -> io::Result<()> {
    for &s in signals {
        if !(1..32).contains(&s) {
            return Err(io::Error::from_raw_os_error(EINVAL));
        }
        // SAFETY: `SIG_IGN` is a valid disposition and `s` a valid signal number.
        if unsafe { c_signal(s, SIG_IGN) } == SIG_ERR {
            return Err(io::Error::from_raw_os_error(errno()));
        }
    }
    Ok(())
}

/// A kqueue that becomes readable when one of `signals` is delivered.
pub fn signal_source(signals: &[i32]) -> io::Result<i32> {
    // SAFETY: `kqueue` takes no arguments.
    let kq = check(unsafe { c_kqueue() })?;
    let mut setup = set_cloexec(kq);
    for &s in signals {
        if setup.is_err() {
            break;
        }
        let ev = kevent::new(s as usize, EVFILT_SIGNAL, EV_ADD | EV_CLEAR, 0);
        setup = kevent_change(kq, &[ev]);
    }
    if let Err(e) = setup {
        close(kq);
        return Err(e);
    }
    Ok(kq)
}

/// Take one delivered signal from `source`, if any.
pub fn signal_take(source: i32) -> io::Result<Option<i32>> {
    let mut ev = [kevent::new(0, 0, 0, 0)];
    loop {
        match kevent_wait(source, &mut ev, Some(std::time::Duration::ZERO)) {
            Ok(0) => return Ok(None),
            Ok(_) => return Ok(Some(ev[0].ident as i32)),
            Err(e) if e.raw_os_error() == Some(EINTR) => continue,
            Err(e) => return Err(e),
        }
    }
}
