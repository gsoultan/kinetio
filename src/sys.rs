//! Raw Linux system calls and kernel ABI definitions.
//!
//! kinetio has no dependencies, not even `libc`: every syscall it needs is
//! issued here with inline assembly, and every kernel structure it shares
//! with io_uring is declared here with the kernel's exact layout.
//!
//! This module is public only so that kinetio's own tests and benchmarks can
//! reach it. It is hidden from the documentation and is not part of the
//! stable API: anything in it may change or disappear in any release.
//!
//! The `unsafe fn`s here are thin syscall wrappers. Their contract is the
//! kernel's: every pointer argument must be valid for the access (and the
//! length) the syscall makes, for as long as the syscall runs.

#![allow(
    dead_code,
    non_camel_case_types,
    missing_docs,
    missing_debug_implementations
)]

use std::io;

// ---------------------------------------------------------------------------
// Syscall numbers
// ---------------------------------------------------------------------------

#[cfg(target_arch = "x86_64")]
mod nr {
    pub const READ: usize = 0;
    pub const WRITE: usize = 1;
    pub const CLOSE: usize = 3;
    pub const MMAP: usize = 9;
    pub const MUNMAP: usize = 11;
    pub const SOCKET: usize = 41;
    pub const CONNECT: usize = 42;
    pub const BIND: usize = 49;
    pub const LISTEN: usize = 50;
    pub const GETSOCKNAME: usize = 51;
    pub const GETPEERNAME: usize = 52;
    pub const SETSOCKOPT: usize = 54;
    pub const GETSOCKOPT: usize = 55;
    pub const GETRUSAGE: usize = 98;
    pub const SCHED_SETAFFINITY: usize = 203;
    pub const SCHED_GETAFFINITY: usize = 204;
    pub const GETCPU: usize = 309;
    pub const EVENTFD2: usize = 290;
    pub const IO_URING_SETUP: usize = 425;
    pub const IO_URING_ENTER: usize = 426;
    pub const IO_URING_REGISTER: usize = 427;
    pub const FCNTL: usize = 72;
    pub const SENDTO: usize = 44;
    pub const RECVFROM: usize = 45;
    pub const ACCEPT4: usize = 288;
    pub const SENDMSG: usize = 46;
    pub const RECVMSG: usize = 47;
    pub const PREAD64: usize = 17;
    pub const PWRITE64: usize = 18;
    pub const OPENAT: usize = 257;
    pub const STATX: usize = 332;
    pub const FSYNC: usize = 74;
    pub const FDATASYNC: usize = 75;
    pub const SOCKETPAIR: usize = 53;
    pub const SHUTDOWN: usize = 48;
    pub const EPOLL_CREATE1: usize = 291;
    pub const EPOLL_CTL: usize = 233;
    pub const EPOLL_PWAIT: usize = 281;
    pub const EPOLL_PWAIT2: usize = 441;
}

#[cfg(target_arch = "aarch64")]
mod nr {
    pub const READ: usize = 63;
    pub const WRITE: usize = 64;
    pub const CLOSE: usize = 57;
    pub const MMAP: usize = 222;
    pub const MUNMAP: usize = 215;
    pub const SOCKET: usize = 198;
    pub const CONNECT: usize = 203;
    pub const BIND: usize = 200;
    pub const LISTEN: usize = 201;
    pub const GETSOCKNAME: usize = 204;
    pub const GETPEERNAME: usize = 205;
    pub const SETSOCKOPT: usize = 208;
    pub const GETSOCKOPT: usize = 209;
    pub const GETRUSAGE: usize = 165;
    pub const SCHED_SETAFFINITY: usize = 122;
    pub const SCHED_GETAFFINITY: usize = 123;
    pub const GETCPU: usize = 168;
    pub const EVENTFD2: usize = 19;
    pub const IO_URING_SETUP: usize = 425;
    pub const IO_URING_ENTER: usize = 426;
    pub const IO_URING_REGISTER: usize = 427;
    pub const FCNTL: usize = 25;
    pub const SENDTO: usize = 206;
    pub const RECVFROM: usize = 207;
    pub const ACCEPT4: usize = 242;
    pub const SENDMSG: usize = 211;
    pub const RECVMSG: usize = 212;
    pub const PREAD64: usize = 67;
    pub const PWRITE64: usize = 68;
    pub const OPENAT: usize = 56;
    pub const STATX: usize = 291;
    pub const FSYNC: usize = 82;
    pub const FDATASYNC: usize = 83;
    pub const SOCKETPAIR: usize = 199;
    pub const SHUTDOWN: usize = 210;
    pub const EPOLL_CREATE1: usize = 20;
    pub const EPOLL_CTL: usize = 21;
    pub const EPOLL_PWAIT: usize = 22;
    pub const EPOLL_PWAIT2: usize = 441;
}

#[cfg(not(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
)))]
compile_error!("kinetio currently supports Linux on x86_64 and aarch64 only");

// ---------------------------------------------------------------------------
// Raw syscall entry
// ---------------------------------------------------------------------------

#[cfg(target_arch = "x86_64")]
#[inline(always)]
unsafe fn raw6(
    n: usize,
    a1: usize,
    a2: usize,
    a3: usize,
    a4: usize,
    a5: usize,
    a6: usize,
) -> isize {
    let ret: isize;
    std::arch::asm!(
        "syscall",
        inlateout("rax") n as isize => ret,
        in("rdi") a1,
        in("rsi") a2,
        in("rdx") a3,
        in("r10") a4,
        in("r8") a5,
        in("r9") a6,
        lateout("rcx") _,
        lateout("r11") _,
        options(nostack),
    );
    ret
}

#[cfg(target_arch = "aarch64")]
#[inline(always)]
unsafe fn raw6(
    n: usize,
    a1: usize,
    a2: usize,
    a3: usize,
    a4: usize,
    a5: usize,
    a6: usize,
) -> isize {
    let ret: isize;
    std::arch::asm!(
        "svc 0",
        in("x8") n,
        inlateout("x0") a1 as isize => ret,
        in("x1") a2,
        in("x2") a3,
        in("x3") a4,
        in("x4") a5,
        in("x5") a6,
        options(nostack),
    );
    ret
}

/// Convert a raw kernel return value (`-errno` on failure) into a `Result`.
#[inline(always)]
fn check(ret: isize) -> io::Result<usize> {
    if ret < 0 && ret > -4096 {
        Err(io::Error::from_raw_os_error((-ret) as i32))
    } else {
        Ok(ret as usize)
    }
}

#[inline(always)]
unsafe fn syscall(
    n: usize,
    a1: usize,
    a2: usize,
    a3: usize,
    a4: usize,
    a5: usize,
    a6: usize,
) -> io::Result<usize> {
    check(raw6(n, a1, a2, a3, a4, a5, a6))
}

// ---------------------------------------------------------------------------
// errno values used by the runtime
// ---------------------------------------------------------------------------

pub const EINTR: i32 = 4;
pub const EAGAIN: i32 = 11;
pub const ENOMEM: i32 = 12;
pub const EBUSY: i32 = 16;
pub const EINVAL: i32 = 22;
pub const EOPNOTSUPP: i32 = 95;
pub const ETIME: i32 = 62;
pub const ECANCELED: i32 = 125;
pub const ENOSYS: i32 = 38;
pub const EPERM: i32 = 1;
pub const EBADF: i32 = 9;
pub const EEXIST: i32 = 17;
pub const ENOENT: i32 = 2;
pub const EINPROGRESS: i32 = 115;
pub const EALREADY: i32 = 114;
pub const ENOBUFS: i32 = 105;
pub const ESPIPE: i32 = 29;
pub const ENOTCONN: i32 = 107;

// ---------------------------------------------------------------------------
// Generic file and memory syscalls
// ---------------------------------------------------------------------------

pub const PROT_READ: usize = 1;
pub const PROT_WRITE: usize = 2;
pub const MAP_SHARED: usize = 0x01;
pub const MAP_POPULATE: usize = 0x8000;
const MAP_FAILED_MAX: usize = usize::MAX - 4095;

pub unsafe fn mmap(
    len: usize,
    prot: usize,
    flags: usize,
    fd: i32,
    off: u64,
) -> io::Result<*mut u8> {
    let p = syscall(nr::MMAP, 0, len, prot, flags, fd as usize, off as usize)?;
    if p > MAP_FAILED_MAX {
        return Err(io::Error::from_raw_os_error(ENOMEM));
    }
    Ok(p as *mut u8)
}

pub unsafe fn munmap(ptr: *mut u8, len: usize) {
    let _ = syscall(nr::MUNMAP, ptr as usize, len, 0, 0, 0, 0);
}

pub fn close(fd: i32) {
    // SAFETY: no pointer arguments, so the kernel cannot touch our memory; a bad fd only yields
    // an error. Callers only pass fds they own.
    unsafe {
        let _ = syscall(nr::CLOSE, fd as usize, 0, 0, 0, 0, 0);
    }
}

pub unsafe fn read(fd: i32, buf: *mut u8, len: usize) -> io::Result<usize> {
    syscall(nr::READ, fd as usize, buf as usize, len, 0, 0, 0)
}

pub unsafe fn write(fd: i32, buf: *const u8, len: usize) -> io::Result<usize> {
    syscall(nr::WRITE, fd as usize, buf as usize, len, 0, 0, 0)
}

pub const EFD_CLOEXEC: usize = 0o2000000;
pub const EFD_NONBLOCK: usize = 0o4000;

pub fn eventfd(flags: usize) -> io::Result<i32> {
    // SAFETY: no pointer arguments, so the kernel cannot touch our memory; a bad fd only yields
    // an error.
    unsafe { syscall(nr::EVENTFD2, 0, flags, 0, 0, 0, 0).map(|fd| fd as i32) }
}

/// Pin the calling thread to one CPU.
pub fn pin_to_cpu(cpu: usize) -> io::Result<()> {
    let mut mask = [0u64; 16]; // up to 1024 CPUs
    if cpu >= mask.len() * 64 {
        return Err(io::Error::from_raw_os_error(EINVAL));
    }
    mask[cpu / 64] |= 1 << (cpu % 64);
    // SAFETY: `mask` is a live local array and its exact size in bytes is passed with it.
    unsafe {
        syscall(
            nr::SCHED_SETAFFINITY,
            0,
            std::mem::size_of_val(&mask),
            mask.as_ptr() as usize,
            0,
            0,
            0,
        )
        .map(|_| ())
    }
}

/// The CPU and NUMA node the calling thread is running on right now.
pub fn getcpu() -> io::Result<(usize, usize)> {
    let (mut cpu, mut node) = (0u32, 0u32);
    // SAFETY: both pointers point to live local `u32`s, the types the kernel writes.
    unsafe {
        syscall(
            nr::GETCPU,
            &mut cpu as *mut u32 as usize,
            &mut node as *mut u32 as usize,
            0,
            0,
            0,
            0,
        )?;
    }
    Ok((cpu as usize, node as usize))
}

/// The CPUs this process may run on.
pub fn allowed_cpus() -> Vec<usize> {
    let mut mask = [0u64; 16];
    // SAFETY: `mask` is a live local array and its exact size in bytes is passed with it.
    let ok = unsafe {
        syscall(
            nr::SCHED_GETAFFINITY,
            0,
            std::mem::size_of_val(&mask),
            mask.as_mut_ptr() as usize,
            0,
            0,
            0,
        )
    };
    if ok.is_err() {
        let n = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1);
        return (0..n).collect();
    }
    let mut cpus = Vec::new();
    for (w, word) in mask.iter().enumerate() {
        for b in 0..64 {
            if word & (1 << b) != 0 {
                cpus.push(w * 64 + b);
            }
        }
    }
    cpus
}

#[repr(C)]
#[derive(Default, Clone, Copy)]
pub struct timeval {
    pub tv_sec: i64,
    pub tv_usec: i64,
}

#[repr(C)]
#[derive(Default, Clone, Copy)]
pub struct rusage {
    pub ru_utime: timeval,
    pub ru_stime: timeval,
    pub rest: [i64; 14],
}

pub const RUSAGE_SELF: i32 = 0;
pub const RUSAGE_THREAD: i32 = 1;

/// CPU time (user + system) consumed by the process or the calling thread.
pub fn cpu_time(who: i32) -> std::time::Duration {
    let mut ru = rusage::default();
    // SAFETY: `ru` is a live local with the kernel's `struct rusage` layout.
    unsafe {
        let _ = syscall(
            nr::GETRUSAGE,
            who as usize,
            &mut ru as *mut _ as usize,
            0,
            0,
            0,
            0,
        );
    }
    let us = |t: timeval| t.tv_sec as u64 * 1_000_000 + t.tv_usec as u64;
    std::time::Duration::from_micros(us(ru.ru_utime) + us(ru.ru_stime))
}

// ---------------------------------------------------------------------------
// Sockets
// ---------------------------------------------------------------------------

pub const AF_UNIX: u16 = 1;
pub const AF_INET: u16 = 2;
pub const SOCK_DGRAM: usize = 2;
pub const AF_INET6: u16 = 10;
pub const SOCK_STREAM: usize = 1;
pub const SOCK_CLOEXEC: usize = 0o2000000;
pub const SOL_SOCKET: usize = 1;
pub const SO_REUSEADDR: usize = 2;
pub const SO_ERROR: usize = 4;
pub const SO_REUSEPORT: usize = 15;
pub const SO_ATTACH_REUSEPORT_CBPF: usize = 51;
pub const IPPROTO_TCP: usize = 6;
pub const IPPROTO_IPV6: usize = 41;
pub const TCP_NODELAY: usize = 1;
pub const IPV6_V6ONLY: usize = 26;
pub const MSG_NOSIGNAL: u32 = 0x4000;
pub const MSG_WAITALL: u32 = 0x100;

#[repr(C)]
#[derive(Clone, Copy)]
pub struct sockaddr_in {
    pub sin_family: u16,
    pub sin_port: u16,
    pub sin_addr: [u8; 4],
    pub sin_zero: [u8; 8],
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct sockaddr_in6 {
    pub sin6_family: u16,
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
                    sin_family: AF_INET,
                    sin_port: a.port().to_be(),
                    sin_addr: a.ip().octets(),
                    sin_zero: [0; 8],
                };
                // SAFETY: `bytes` is 128 bytes and 8-aligned (`SockAddrBuf` is `align(8)`),
                // enough for a `sockaddr_in`; `write` does not read the old contents.
                unsafe { std::ptr::write(buf.bytes.as_mut_ptr() as *mut sockaddr_in, sa) };
                std::mem::size_of::<sockaddr_in>()
            }
            std::net::SocketAddr::V6(a) => {
                let sa = sockaddr_in6 {
                    sin6_family: AF_INET6,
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
        let family = u16::from_ne_bytes([self.bytes[0], self.bytes[1]]);
        match family {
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
}

impl SockAddrBuf {
    /// Encode a Unix socket path. Returns the buffer and the address length.
    pub fn from_path(path: &std::path::Path) -> io::Result<(Self, u32)> {
        use std::os::unix::ffi::OsStrExt;
        let bytes = path.as_os_str().as_bytes();
        // sun_path is 108 bytes and needs a terminating NUL.
        if bytes.len() >= 108 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Unix socket path longer than 107 bytes",
            ));
        }
        let mut buf = Self::zeroed();
        buf.bytes[..2].copy_from_slice(&AF_UNIX.to_ne_bytes());
        buf.bytes[2..2 + bytes.len()].copy_from_slice(bytes);
        Ok((buf, (2 + bytes.len() + 1) as u32))
    }

    /// The path of a Unix socket address of length `len`, if it has one.
    pub fn unix_path(&self, len: u32) -> Option<std::path::PathBuf> {
        self.unix_path_ref(len).map(Into::into)
    }

    /// Like [`unix_path`](Self::unix_path), borrowing instead of allocating.
    pub fn unix_path_ref(&self, len: u32) -> Option<&std::path::Path> {
        use std::os::unix::ffi::OsStrExt;
        let len = (len as usize).min(self.bytes.len());
        if len <= 2 || u16::from_ne_bytes([self.bytes[0], self.bytes[1]]) != AF_UNIX {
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

/// `struct msghdr`.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct msghdr {
    pub msg_name: *mut u8,
    pub msg_namelen: u32,
    pub msg_iov: *mut iovec,
    pub msg_iovlen: usize,
    pub msg_control: *mut u8,
    pub msg_controllen: usize,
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

pub fn bind_raw(fd: i32, addr: &SockAddrBuf, len: u32) -> io::Result<()> {
    // SAFETY: `addr` is a live 128-byte buffer and `len` is at most its size (callers pass the
    // length the encoder returned).
    unsafe {
        syscall(
            nr::BIND,
            fd as usize,
            addr.bytes.as_ptr() as usize,
            len as usize,
            0,
            0,
            0,
        )
        .map(|_| ())
    }
}

/// The raw local or peer address of a socket and its length.
pub fn sockname_raw(peer: bool, fd: i32) -> io::Result<(SockAddrBuf, u32)> {
    let mut buf = SockAddrBuf::zeroed();
    let mut len: u32 = buf.bytes.len() as u32;
    let n = if peer {
        nr::GETPEERNAME
    } else {
        nr::GETSOCKNAME
    };
    // SAFETY: `buf` and `len` are live locals; `len` starts at the buffer's size, so the kernel
    // writes at most that much.
    unsafe {
        syscall(
            n,
            fd as usize,
            buf.bytes.as_mut_ptr() as usize,
            &mut len as *mut u32 as usize,
            0,
            0,
            0,
        )?;
    }
    Ok((buf, len))
}

pub fn socketpair(family: u16, ty: usize) -> io::Result<(i32, i32)> {
    let mut fds = [0i32; 2];
    // SAFETY: `fds` is a live local array of two `i32`s, as `socketpair` expects.
    unsafe {
        syscall(
            nr::SOCKETPAIR,
            family as usize,
            ty | SOCK_CLOEXEC,
            0,
            fds.as_mut_ptr() as usize,
            0,
            0,
        )?;
    }
    Ok((fds[0], fds[1]))
}

pub const SHUT_RD: usize = 0;
pub const SHUT_WR: usize = 1;
pub const SHUT_RDWR: usize = 2;

pub fn shutdown(fd: i32, how: usize) -> io::Result<()> {
    // SAFETY: no pointer arguments, so the kernel cannot touch our memory; a bad fd only yields
    // an error.
    unsafe { syscall(nr::SHUTDOWN, fd as usize, how, 0, 0, 0, 0).map(|_| ()) }
}

pub const AT_FDCWD: i32 = -100;
/// Do not follow a final symlink.
pub const AT_SYMLINK_NOFOLLOW: u32 = 0x100;
/// An empty path means the `dirfd` itself.
pub const AT_EMPTY_PATH: u32 = 0x1000;
/// `statx` mask: everything `stat` returns.
pub const STATX_BASIC_STATS: u32 = 0x7ff;
/// `statx` mask: creation time.
pub const STATX_BTIME: u32 = 0x800;
pub const O_RDONLY: u32 = 0;
pub const O_WRONLY: u32 = 1;
pub const O_RDWR: u32 = 2;
pub const O_CREAT: u32 = 0o100;
pub const O_EXCL: u32 = 0o200;
pub const O_TRUNC: u32 = 0o1000;
pub const O_APPEND: u32 = 0o2000;
pub const O_CLOEXEC: u32 = 0o2000000;

pub fn socket(family: u16, ty: usize) -> io::Result<i32> {
    // SAFETY: no pointer arguments, so the kernel cannot touch our memory; a bad fd only yields
    // an error.
    unsafe {
        syscall(nr::SOCKET, family as usize, ty | SOCK_CLOEXEC, 0, 0, 0, 0).map(|fd| fd as i32)
    }
}

pub fn setsockopt_int(fd: i32, level: usize, name: usize, value: i32) -> io::Result<()> {
    // SAFETY: `value` is a live `i32` and its size (4) is passed with it.
    unsafe {
        syscall(
            nr::SETSOCKOPT,
            fd as usize,
            level,
            name,
            &value as *const i32 as usize,
            4,
            0,
        )
        .map(|_| ())
    }
}

/// One classic BPF instruction (`struct sock_filter`).
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct sock_filter {
    pub code: u16,
    pub jt: u8,
    pub jf: u8,
    pub k: u32,
}

#[repr(C)]
struct sock_fprog {
    len: u16,
    filter: *const sock_filter,
}

/// Attach a classic BPF program that picks the socket of a `SO_REUSEPORT`
/// group for each packet: its return value is the index of the socket, in
/// the order they joined the group. An index past the end falls back to the
/// kernel's hash.
pub fn attach_reuseport_cbpf(fd: i32, prog: &[sock_filter]) -> io::Result<()> {
    let len = u16::try_from(prog.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "BPF program too long"))?;
    let fprog = sock_fprog {
        len,
        filter: prog.as_ptr(),
    };
    // SAFETY: `fprog` is a live local pointing at `prog`, which outlives the call, and its size is
    // passed with it; the kernel copies the program before returning.
    unsafe {
        syscall(
            nr::SETSOCKOPT,
            fd as usize,
            SOL_SOCKET,
            SO_ATTACH_REUSEPORT_CBPF,
            &fprog as *const sock_fprog as usize,
            std::mem::size_of::<sock_fprog>(),
            0,
        )
        .map(|_| ())
    }
}

pub fn getsockopt_int(fd: i32, level: usize, name: usize) -> io::Result<i32> {
    let mut value: i32 = 0;
    let mut len: u32 = 4;
    // SAFETY: `value` and `len` are live locals; `len` holds `value`'s size.
    unsafe {
        syscall(
            nr::GETSOCKOPT,
            fd as usize,
            level,
            name,
            &mut value as *mut i32 as usize,
            &mut len as *mut u32 as usize,
            0,
        )?;
    }
    Ok(value)
}

pub fn bind(fd: i32, addr: &std::net::SocketAddr) -> io::Result<()> {
    let (buf, len) = SockAddrBuf::from_std(addr);
    // SAFETY: `buf` is a live encoded address and `len` its length.
    unsafe {
        syscall(
            nr::BIND,
            fd as usize,
            buf.bytes.as_ptr() as usize,
            len as usize,
            0,
            0,
            0,
        )
        .map(|_| ())
    }
}

pub fn listen(fd: i32, backlog: i32) -> io::Result<()> {
    // SAFETY: no pointer arguments, so the kernel cannot touch our memory; a bad fd only yields
    // an error.
    unsafe { syscall(nr::LISTEN, fd as usize, backlog as usize, 0, 0, 0, 0).map(|_| ()) }
}

fn sockname(n: usize, fd: i32) -> io::Result<std::net::SocketAddr> {
    let mut buf = SockAddrBuf::zeroed();
    let mut len: u32 = buf.bytes.len() as u32;
    // SAFETY: `buf` and `len` are live locals; `len` starts at the buffer's size.
    unsafe {
        syscall(
            n,
            fd as usize,
            buf.bytes.as_mut_ptr() as usize,
            &mut len as *mut u32 as usize,
            0,
            0,
            0,
        )?;
    }
    buf.to_std()
}

pub fn getsockname(fd: i32) -> io::Result<std::net::SocketAddr> {
    sockname(nr::GETSOCKNAME, fd)
}

pub fn getpeername(fd: i32) -> io::Result<std::net::SocketAddr> {
    sockname(nr::GETPEERNAME, fd)
}

// ---------------------------------------------------------------------------
// io_uring ABI (include/uapi/linux/io_uring.h)
// ---------------------------------------------------------------------------

pub mod uring {
    use super::*;

    pub const IORING_SETUP_CLAMP: u32 = 1 << 4;
    pub const IORING_SETUP_SUBMIT_ALL: u32 = 1 << 7;
    pub const IORING_SETUP_COOP_TASKRUN: u32 = 1 << 8;
    pub const IORING_SETUP_TASKRUN_FLAG: u32 = 1 << 9;
    pub const IORING_SETUP_SINGLE_ISSUER: u32 = 1 << 12;
    pub const IORING_SETUP_DEFER_TASKRUN: u32 = 1 << 13;

    pub const IORING_FEAT_SINGLE_MMAP: u32 = 1 << 0;
    pub const IORING_FEAT_NODROP: u32 = 1 << 1;
    pub const IORING_FEAT_EXT_ARG: u32 = 1 << 8;

    pub const IORING_ENTER_GETEVENTS: u32 = 1 << 0;
    pub const IORING_ENTER_EXT_ARG: u32 = 1 << 3;
    pub const IORING_ENTER_REGISTERED_RING: u32 = 1 << 4;

    pub const IORING_SQ_NEED_WAKEUP: u32 = 1 << 0;
    pub const IORING_SQ_CQ_OVERFLOW: u32 = 1 << 1;
    pub const IORING_SQ_TASKRUN: u32 = 1 << 2;

    pub const IORING_OFF_SQ_RING: u64 = 0;
    pub const IORING_OFF_CQ_RING: u64 = 0x8000000;
    pub const IORING_OFF_SQES: u64 = 0x10000000;

    pub const IORING_REGISTER_BUFFERS: u32 = 0;
    pub const IORING_REGISTER_RING_FDS: u32 = 20;
    pub const IORING_REGISTER_PBUF_RING: u32 = 22;
    pub const IORING_UNREGISTER_PBUF_RING: u32 = 23;

    pub const IOSQE_ASYNC: u8 = 1 << 4;
    pub const IOSQE_BUFFER_SELECT: u8 = 1 << 5;
    pub const IOSQE_CQE_SKIP_SUCCESS: u8 = 1 << 6;

    /// `sqe.ioprio` for send/recv: arm the poll before trying (5.19+).
    /// `sqe.ioprio` for `IORING_OP_SEND_ZC`: `buf_index` names a registered buffer.
    pub const IORING_RECVSEND_FIXED_BUF: u16 = 1 << 2;
    pub const IORING_RECVSEND_POLL_FIRST: u16 = 1 << 0;

    /// `sqe.ioprio` for `IORING_OP_ACCEPT`: keep accepting (5.19+).
    pub const IORING_ACCEPT_MULTISHOT: u16 = 1 << 0;
    /// `sqe.ioprio` for `IORING_OP_RECV`: keep receiving (6.0+).
    pub const IORING_RECV_MULTISHOT: u16 = 1 << 1;

    /// The CQE carries a provided-buffer id in its upper 16 flag bits.
    pub const IORING_CQE_F_BUFFER: u32 = 1 << 0;
    /// More CQEs will follow for this request.
    pub const IORING_CQE_F_MORE: u32 = 1 << 1;
    pub const IORING_CQE_BUFFER_SHIFT: u32 = 16;
    /// A zero-copy notification: the kernel no longer reads the buffer.
    pub const IORING_CQE_F_NOTIF: u32 = 1 << 3;
    /// Zero-copy send (6.0+). Posts the result, then a notification.
    pub const IORING_OP_SEND_ZC: u8 = 47;
    /// `statx` (5.6+).
    pub const IORING_OP_STATX: u8 = 21;
    /// The provided buffer is only partly used; more data will follow in it.
    pub const IORING_CQE_F_BUF_MORE: u32 = 1 << 4;
    /// Buffer ring flag: consume buffers incrementally (6.12+).
    pub const IOU_PBUF_RING_INC: u16 = 2;

    pub const IORING_OP_NOP: u8 = 0;
    pub const IORING_OP_FSYNC: u8 = 3;
    pub const IORING_OP_POLL_ADD: u8 = 6;
    pub const POLLIN: u32 = 0x001;
    pub const POLLOUT: u32 = 0x004;
    pub const IORING_OP_SENDMSG: u8 = 9;
    pub const IORING_OP_RECVMSG: u8 = 10;
    pub const IORING_OP_OPENAT: u8 = 18;
    /// `fsync` flag: data only (`fdatasync`).
    pub const IORING_FSYNC_DATASYNC: u32 = 1;
    pub const IORING_OP_READ_FIXED: u8 = 4;
    pub const IORING_OP_WRITE_FIXED: u8 = 5;
    pub const IORING_OP_TIMEOUT: u8 = 11;
    pub const IORING_OP_ACCEPT: u8 = 13;
    pub const IORING_OP_ASYNC_CANCEL: u8 = 14;
    pub const IORING_OP_CONNECT: u8 = 16;
    pub const IORING_OP_CLOSE: u8 = 19;
    pub const IORING_OP_READ: u8 = 22;
    pub const IORING_OP_WRITE: u8 = 23;
    pub const IORING_OP_SEND: u8 = 26;
    pub const IORING_OP_RECV: u8 = 27;

    #[repr(C)]
    #[derive(Default, Clone, Copy)]
    pub struct io_sqring_offsets {
        pub head: u32,
        pub tail: u32,
        pub ring_mask: u32,
        pub ring_entries: u32,
        pub flags: u32,
        pub dropped: u32,
        pub array: u32,
        pub resv1: u32,
        pub user_addr: u64,
    }

    #[repr(C)]
    #[derive(Default, Clone, Copy)]
    pub struct io_cqring_offsets {
        pub head: u32,
        pub tail: u32,
        pub ring_mask: u32,
        pub ring_entries: u32,
        pub overflow: u32,
        pub cqes: u32,
        pub flags: u32,
        pub resv1: u32,
        pub user_addr: u64,
    }

    #[repr(C)]
    #[derive(Default, Clone, Copy)]
    pub struct io_uring_params {
        pub sq_entries: u32,
        pub cq_entries: u32,
        pub flags: u32,
        pub sq_thread_cpu: u32,
        pub sq_thread_idle: u32,
        pub features: u32,
        pub wq_fd: u32,
        pub resv: [u32; 3],
        pub sq_off: io_sqring_offsets,
        pub cq_off: io_cqring_offsets,
    }

    /// Submission queue entry, 64 bytes.
    #[repr(C)]
    #[derive(Clone, Copy)]
    pub struct io_uring_sqe {
        pub opcode: u8,
        pub flags: u8,
        pub ioprio: u16,
        pub fd: i32,
        pub off: u64,
        pub addr: u64,
        pub len: u32,
        pub op_flags: u32,
        pub user_data: u64,
        pub buf_index: u16,
        pub personality: u16,
        pub file_index: u32,
        pub addr3: u64,
        pub pad2: u64,
    }

    impl io_uring_sqe {
        #[inline(always)]
        pub const fn new(opcode: u8, fd: i32) -> Self {
            io_uring_sqe {
                opcode,
                flags: 0,
                ioprio: 0,
                fd,
                off: 0,
                addr: 0,
                len: 0,
                op_flags: 0,
                user_data: 0,
                buf_index: 0,
                personality: 0,
                file_index: 0,
                addr3: 0,
                pad2: 0,
            }
        }
    }

    /// Completion queue entry, 16 bytes.
    #[repr(C)]
    #[derive(Clone, Copy)]
    pub struct io_uring_cqe {
        pub user_data: u64,
        pub res: i32,
        pub flags: u32,
    }

    #[repr(C)]
    pub struct kernel_timespec {
        pub tv_sec: i64,
        pub tv_nsec: i64,
    }

    #[repr(C)]
    pub struct io_uring_getevents_arg {
        pub sigmask: u64,
        pub sigmask_sz: u32,
        pub min_wait_usec: u32,
        pub ts: u64,
    }

    #[repr(C)]
    pub struct io_uring_rsrc_update {
        pub offset: u32,
        pub resv: u32,
        pub data: u64,
    }

    #[repr(C)]
    pub struct iovec {
        pub iov_base: *mut u8,
        pub iov_len: usize,
    }

    /// One entry of a provided-buffer ring. The ring's tail lives in the
    /// `resv` field of entry 0.
    #[repr(C)]
    #[derive(Clone, Copy)]
    pub struct io_uring_buf {
        pub addr: u64,
        pub len: u32,
        pub bid: u16,
        pub resv: u16,
    }

    #[repr(C)]
    pub struct io_uring_buf_reg {
        pub ring_addr: u64,
        pub ring_entries: u32,
        pub bgid: u16,
        pub flags: u16,
        pub resv: [u64; 3],
    }

    const _: () = assert!(std::mem::size_of::<io_uring_buf>() == 16);
    const _: () = assert!(std::mem::size_of::<io_uring_buf_reg>() == 40);
    const _: () = assert!(std::mem::size_of::<io_uring_sqe>() == 64);
    const _: () = assert!(std::mem::size_of::<io_uring_cqe>() == 16);
    const _: () = assert!(std::mem::size_of::<io_uring_params>() == 120);

    pub fn setup(entries: u32, p: &mut io_uring_params) -> io::Result<i32> {
        // SAFETY: `p` is a live, exclusive `io_uring_params` with the kernel's layout (size
        // checked at compile time above).
        unsafe {
            syscall(
                nr::IO_URING_SETUP,
                entries as usize,
                p as *mut _ as usize,
                0,
                0,
                0,
                0,
            )
            .map(|fd| fd as i32)
        }
    }

    #[inline(always)]
    pub unsafe fn enter(
        fd: i32,
        to_submit: u32,
        min_complete: u32,
        flags: u32,
        arg: *const u8,
        argsz: usize,
    ) -> io::Result<usize> {
        syscall(
            nr::IO_URING_ENTER,
            fd as usize,
            to_submit as usize,
            min_complete as usize,
            flags as usize,
            arg as usize,
            argsz,
        )
    }

    pub unsafe fn register(
        fd: i32,
        opcode: u32,
        arg: *const u8,
        nr_args: u32,
    ) -> io::Result<usize> {
        syscall(
            nr::IO_URING_REGISTER,
            fd as usize,
            opcode as usize,
            arg as usize,
            nr_args as usize,
            0,
            0,
        )
    }
}

// ---------------------------------------------------------------------------
// Readiness-based I/O (the epoll fallback driver)
// ---------------------------------------------------------------------------

pub const O_NONBLOCK: usize = 0o4000;
const F_GETFL: usize = 3;
const F_SETFL: usize = 4;
pub const SOCK_NONBLOCK: usize = 0o4000;
pub const MSG_DONTWAIT: u32 = 0x40;

pub fn set_nonblocking(fd: i32) -> io::Result<()> {
    // SAFETY: no pointer arguments, so the kernel cannot touch our memory; a bad fd only yields
    // an error.
    unsafe {
        let flags = syscall(nr::FCNTL, fd as usize, F_GETFL, 0, 0, 0, 0)?;
        if flags & O_NONBLOCK == 0 {
            syscall(nr::FCNTL, fd as usize, F_SETFL, flags | O_NONBLOCK, 0, 0, 0)?;
        }
    }
    Ok(())
}

/// Raw result of a syscall: the value, or `-errno`.
#[inline(always)]
pub unsafe fn raw_recv(fd: i32, buf: *mut u8, len: usize, flags: u32) -> isize {
    raw6(
        nr::RECVFROM,
        fd as usize,
        buf as usize,
        len,
        flags as usize,
        0,
        0,
    )
}

#[inline(always)]
pub unsafe fn raw_send(fd: i32, buf: *const u8, len: usize, flags: u32) -> isize {
    raw6(
        nr::SENDTO,
        fd as usize,
        buf as usize,
        len,
        flags as usize,
        0,
        0,
    )
}

#[inline(always)]
pub unsafe fn raw_read(fd: i32, buf: *mut u8, len: usize) -> isize {
    raw6(nr::READ, fd as usize, buf as usize, len, 0, 0, 0)
}

#[inline(always)]
pub unsafe fn raw_write(fd: i32, buf: *const u8, len: usize) -> isize {
    raw6(nr::WRITE, fd as usize, buf as usize, len, 0, 0, 0)
}

#[inline(always)]
pub unsafe fn raw_sendmsg(fd: i32, msg: *const msghdr, flags: u32) -> isize {
    raw6(
        nr::SENDMSG,
        fd as usize,
        msg as usize,
        flags as usize,
        0,
        0,
        0,
    )
}

#[inline(always)]
pub unsafe fn raw_recvmsg(fd: i32, msg: *mut msghdr, flags: u32) -> isize {
    raw6(
        nr::RECVMSG,
        fd as usize,
        msg as usize,
        flags as usize,
        0,
        0,
        0,
    )
}

#[inline(always)]
pub unsafe fn raw_pread(fd: i32, buf: *mut u8, len: usize, off: u64) -> isize {
    raw6(
        nr::PREAD64,
        fd as usize,
        buf as usize,
        len,
        off as usize,
        0,
        0,
    )
}

#[inline(always)]
pub unsafe fn raw_pwrite(fd: i32, buf: *const u8, len: usize, off: u64) -> isize {
    raw6(
        nr::PWRITE64,
        fd as usize,
        buf as usize,
        len,
        off as usize,
        0,
        0,
    )
}

#[inline(always)]
pub unsafe fn raw_openat(dirfd: i32, path: *const u8, flags: u32, mode: u32) -> isize {
    raw6(
        nr::OPENAT,
        dirfd as isize as usize,
        path as usize,
        flags as usize,
        mode as usize,
        0,
        0,
    )
}

/// `statx(2)`. `buf` must point to 256 writable bytes.
#[inline(always)]
pub unsafe fn raw_statx(dirfd: i32, path: *const u8, flags: u32, mask: u32, buf: *mut u8) -> isize {
    raw6(
        nr::STATX,
        dirfd as isize as usize,
        path as usize,
        flags as usize,
        mask as usize,
        buf as usize,
        0,
    )
}

#[inline(always)]
pub unsafe fn raw_fsync(fd: i32, datasync: bool) -> isize {
    let n = if datasync { nr::FDATASYNC } else { nr::FSYNC };
    raw6(n, fd as usize, 0, 0, 0, 0, 0)
}

#[inline(always)]
pub unsafe fn raw_accept4(fd: i32, addr: *mut u8, addrlen: *mut u32, flags: u32) -> isize {
    raw6(
        nr::ACCEPT4,
        fd as usize,
        addr as usize,
        addrlen as usize,
        flags as usize,
        0,
        0,
    )
}

#[inline(always)]
pub unsafe fn raw_connect(fd: i32, addr: *const u8, len: u32) -> isize {
    raw6(
        nr::CONNECT,
        fd as usize,
        addr as usize,
        len as usize,
        0,
        0,
        0,
    )
}

pub const EPOLLIN: u32 = 0x001;
pub const EPOLLOUT: u32 = 0x004;
pub const EPOLLERR: u32 = 0x008;
pub const EPOLLHUP: u32 = 0x010;
pub const EPOLLRDHUP: u32 = 0x2000;
pub const EPOLLET: u32 = 1 << 31;
pub const EPOLL_CTL_ADD: usize = 1;
pub const EPOLL_CTL_DEL: usize = 2;
pub const EPOLL_CTL_MOD: usize = 3;
pub const EPOLL_CLOEXEC: usize = 0o2000000;

/// `struct epoll_event`: packed on x86_64, naturally aligned elsewhere.
#[cfg(target_arch = "x86_64")]
#[repr(C, packed)]
#[derive(Clone, Copy, Default)]
pub struct epoll_event {
    pub events: u32,
    pub data: u64,
}

#[cfg(not(target_arch = "x86_64"))]
#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct epoll_event {
    pub events: u32,
    pub data: u64,
}

pub fn epoll_create() -> io::Result<i32> {
    // SAFETY: no pointer arguments, so the kernel cannot touch our memory; a bad fd only yields
    // an error.
    unsafe { syscall(nr::EPOLL_CREATE1, EPOLL_CLOEXEC, 0, 0, 0, 0, 0).map(|fd| fd as i32) }
}

pub fn epoll_ctl(epfd: i32, op: usize, fd: i32, events: u32) -> io::Result<()> {
    let ev = epoll_event {
        events,
        data: fd as u64,
    };
    // SAFETY: `ev` is a live `epoll_event` with the kernel's layout.
    unsafe {
        syscall(
            nr::EPOLL_CTL,
            epfd as usize,
            op,
            fd as usize,
            &ev as *const _ as usize,
            0,
            0,
        )
        .map(|_| ())
    }
}

/// Wait for events. `timeout` of `None` blocks; nanosecond precision when
/// the kernel has `epoll_pwait2` (5.11+), milliseconds (rounded up) otherwise.
pub fn epoll_wait(
    epfd: i32,
    events: &mut [epoll_event],
    timeout: Option<std::time::Duration>,
    have_pwait2: &mut bool,
) -> io::Result<usize> {
    let ptr = events.as_mut_ptr() as usize;
    let max = events.len();
    if *have_pwait2 {
        let ts;
        let tsp = match timeout {
            Some(d) => {
                ts = uring::kernel_timespec {
                    tv_sec: d.as_secs() as i64,
                    tv_nsec: d.subsec_nanos() as i64,
                };
                &ts as *const _ as usize
            }
            None => 0,
        };
        // SAFETY: `events` is a live, exclusive slice of `max` entries, and `tsp` is null or
        // points to `ts`, which lives until the call returns.
        match unsafe { syscall(nr::EPOLL_PWAIT2, epfd as usize, ptr, max, tsp, 0, 8) } {
            Err(e) if e.raw_os_error() == Some(ENOSYS) => *have_pwait2 = false,
            r => return r,
        }
    }
    let ms: isize = match timeout {
        None => -1,
        Some(d) => {
            let ms = d.as_nanos().div_ceil(1_000_000);
            ms.min(i32::MAX as u128) as isize
        }
    };
    // SAFETY: as above; `events` holds `max` entries.
    unsafe { syscall(nr::EPOLL_PWAIT, epfd as usize, ptr, max, ms as usize, 0, 8) }
}
