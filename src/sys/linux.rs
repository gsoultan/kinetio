//! Raw Linux system calls and kernel ABI definitions.
//!
//! (See `sys/mod.rs` for how the platform modules fit together.)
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

use super::uring;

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
    pub const CLOCK_GETTIME: usize = 228;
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
    pub const GETDENTS64: usize = 217;
    pub const MKDIRAT: usize = 258;
    pub const UNLINKAT: usize = 263;
    pub const RENAMEAT2: usize = 316;
    pub const FALLOCATE: usize = 285;
    pub const SYNC_FILE_RANGE: usize = 277;
    pub const SENDFILE: usize = 40;
    pub const SOCKETPAIR: usize = 53;
    pub const SHUTDOWN: usize = 48;
    pub const EPOLL_CREATE1: usize = 291;
    pub const EPOLL_CTL: usize = 233;
    pub const EPOLL_PWAIT: usize = 281;
    pub const EPOLL_PWAIT2: usize = 441;
    pub const RT_SIGPROCMASK: usize = 14;
    pub const SIGNALFD4: usize = 289;
    pub const INOTIFY_INIT1: usize = 294;
    pub const INOTIFY_ADD_WATCH: usize = 254;
    pub const INOTIFY_RM_WATCH: usize = 255;
}

// aarch64, riscv64 and loongarch64 all use the kernel's generic system call
// table (asm-generic/unistd.h), so they share these numbers.
#[cfg(any(
    target_arch = "aarch64",
    target_arch = "riscv64",
    target_arch = "loongarch64"
))]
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
    pub const CLOCK_GETTIME: usize = 113;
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
    pub const GETDENTS64: usize = 61;
    pub const MKDIRAT: usize = 34;
    pub const UNLINKAT: usize = 35;
    pub const RENAMEAT2: usize = 276;
    pub const FALLOCATE: usize = 47;
    pub const SYNC_FILE_RANGE: usize = 84;
    pub const SENDFILE: usize = 71;
    pub const SOCKETPAIR: usize = 199;
    pub const SHUTDOWN: usize = 210;
    pub const EPOLL_CREATE1: usize = 20;
    pub const EPOLL_CTL: usize = 21;
    pub const EPOLL_PWAIT: usize = 22;
    pub const EPOLL_PWAIT2: usize = 441;
    pub const RT_SIGPROCMASK: usize = 135;
    pub const SIGNALFD4: usize = 74;
    pub const INOTIFY_INIT1: usize = 26;
    pub const INOTIFY_ADD_WATCH: usize = 27;
    pub const INOTIFY_RM_WATCH: usize = 28;
}

#[cfg(not(any(
    target_arch = "x86_64",
    target_arch = "aarch64",
    target_arch = "riscv64",
    target_arch = "loongarch64"
)))]
compile_error!("kinetio supports Linux on x86_64, aarch64, riscv64 and loongarch64");

// ---------------------------------------------------------------------------
// Raw syscall entry
// ---------------------------------------------------------------------------

/// Miri interprets the code to find undefined behaviour in it. It cannot run
/// assembly, but it plays the part of the C library for some functions, and
/// those are enough for cores with the epoll driver. Everything else is a
/// system call the kernel does not have.
#[cfg(miri)]
unsafe fn raw6(n: usize, a1: usize, a2: usize, a3: usize, a4: usize, a5: usize, _: usize) -> isize {
    use std::ffi::c_void;
    extern "C" {
        fn __errno_location() -> *mut i32;
        fn read(fd: i32, buf: *mut c_void, len: usize) -> isize;
        fn write(fd: i32, buf: *const c_void, len: usize) -> isize;
        fn close(fd: i32) -> i32;
        fn eventfd(value: u32, flags: i32) -> i32;
        fn epoll_create1(flags: i32) -> i32;
        fn epoll_ctl(epfd: i32, op: i32, fd: i32, event: *mut epoll_event) -> i32;
        fn epoll_wait(epfd: i32, events: *mut epoll_event, max: i32, timeout: i32) -> i32;
        fn socket(family: i32, ty: i32, protocol: i32) -> i32;
        fn socketpair(family: i32, ty: i32, protocol: i32, fds: *mut i32) -> i32;
        fn bind(fd: i32, addr: *const c_void, len: u32) -> i32;
        fn listen(fd: i32, backlog: i32) -> i32;
        fn accept4(fd: i32, addr: *mut c_void, len: *mut u32, flags: i32) -> i32;
        fn connect(fd: i32, addr: *const c_void, len: u32) -> i32;
        fn getsockname(fd: i32, addr: *mut c_void, len: *mut u32) -> i32;
        fn getpeername(fd: i32, addr: *mut c_void, len: *mut u32) -> i32;
        fn setsockopt(fd: i32, level: i32, name: i32, value: *const c_void, len: u32) -> i32;
        fn getsockopt(fd: i32, level: i32, name: i32, value: *mut c_void, len: *mut u32) -> i32;
        fn shutdown(fd: i32, how: i32) -> i32;
        fn recv(fd: i32, buf: *mut c_void, len: usize, flags: i32) -> isize;
        fn send(fd: i32, buf: *const c_void, len: usize, flags: i32) -> isize;
    }
    let [i1, i2, i3, i4] = [a1, a2, a3, a4].map(|a| a as i32);
    let [p2, p3, p4] = [a2, a3, a4].map(|a| a as *mut c_void);
    // SAFETY: the caller upholds this function's safety contract, and these functions take what
    // the system calls of the same name take.
    let ret = unsafe {
        match n {
            nr::READ => read(i1, p2, a3),
            nr::WRITE => write(i1, p2, a3),
            nr::CLOSE => close(i1) as isize,
            // Nothing here ever blocks, as that cannot be changed later.
            nr::FCNTL if a2 == F_GETFL => O_NONBLOCK as isize,
            nr::EVENTFD2 => eventfd(a1 as u32, i2 | EFD_NONBLOCK as i32) as isize,
            nr::EPOLL_CREATE1 => epoll_create1(i1) as isize,
            nr::EPOLL_CTL => {
                // Miri knows no urgent data.
                let mut event = *p4.cast::<epoll_event>();
                event.events &= !EPOLLPRI;
                epoll_ctl(i1, i2, i3, &mut event) as isize
            }
            nr::EPOLL_PWAIT => epoll_wait(i1, p2.cast(), i3, i4) as isize,
            nr::SOCKET => socket(i1, i2 | SOCK_NONBLOCK as i32, i3) as isize,
            nr::SOCKETPAIR => socketpair(i1, i2 | SOCK_NONBLOCK as i32, i3, p4.cast()) as isize,
            nr::BIND => bind(i1, p2, a3 as u32) as isize,
            nr::LISTEN => listen(i1, i2) as isize,
            nr::ACCEPT4 => accept4(i1, p2, p3.cast(), i4) as isize,
            nr::CONNECT => connect(i1, p2, a3 as u32) as isize,
            nr::GETSOCKNAME => getsockname(i1, p2, p3.cast()) as isize,
            nr::GETPEERNAME => getpeername(i1, p2, p3.cast()) as isize,
            nr::SETSOCKOPT => setsockopt(i1, i2, i3, p4, a5 as u32) as isize,
            // It does not say what a socket is either.
            nr::GETSOCKOPT if (a2, a3) == (SOL_SOCKET, SO_PROTOCOL) => return -(ENOSYS as isize),
            nr::GETSOCKOPT => getsockopt(i1, i2, i3, p4, a5 as *mut u32) as isize,
            nr::SHUTDOWN => shutdown(i1, i2) as isize,
            nr::RECVFROM if a5 == 0 => recv(i1, p2, a3, i4),
            nr::SENDTO if a5 == 0 => send(i1, p2, a3, i4 & !(MSG_WAITALL as i32)),
            _ => return -(ENOSYS as isize),
        }
    };
    if ret == -1 {
        // SAFETY: a thread may always read its own `errno`.
        return -(unsafe { *__errno_location() } as isize);
    }
    ret
}

#[cfg(all(target_arch = "x86_64", not(miri)))]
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
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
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
}

#[cfg(all(target_arch = "aarch64", not(miri)))]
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
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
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
}

#[cfg(all(target_arch = "riscv64", not(miri)))]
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
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        let ret: isize;
        std::arch::asm!(
            "ecall",
            in("a7") n,
            inlateout("a0") a1 as isize => ret,
            in("a1") a2,
            in("a2") a3,
            in("a3") a4,
            in("a4") a5,
            in("a5") a6,
            options(nostack),
        );
        ret
    }
}

#[cfg(all(target_arch = "loongarch64", not(miri)))]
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
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        let ret: isize;
        // The kernel may clobber the temporaries $t0-$t8 across a system call.
        std::arch::asm!(
            "syscall 0",
            in("$a7") n,
            inlateout("$a0") a1 as isize => ret,
            in("$a1") a2,
            in("$a2") a3,
            in("$a3") a4,
            in("$a4") a5,
            in("$a5") a6,
            out("$t0") _,
            out("$t1") _,
            out("$t2") _,
            out("$t3") _,
            out("$t4") _,
            out("$t5") _,
            out("$t6") _,
            out("$t7") _,
            out("$t8") _,
            options(nostack),
        );
        ret
    }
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
    // SAFETY: the caller upholds this function's safety contract.
    unsafe { check(raw6(n, a1, a2, a3, a4, a5, a6)) }
}

// ---------------------------------------------------------------------------
// errno values used by the runtime
// ---------------------------------------------------------------------------

pub const EINTR: i32 = 4;
pub const EAGAIN: i32 = 11;
pub const ENOMEM: i32 = 12;
pub const EBUSY: i32 = 16;
pub const EINVAL: i32 = 22;
pub const EIO: i32 = 5;
pub const EMSGSIZE: i32 = 90;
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
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        let p = syscall(nr::MMAP, 0, len, prot, flags, fd as usize, off as usize)?;
        if p > MAP_FAILED_MAX {
            return Err(io::Error::from_raw_os_error(ENOMEM));
        }
        Ok(p as *mut u8)
    }
}

pub unsafe fn munmap(ptr: *mut u8, len: usize) {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        let _ = syscall(nr::MUNMAP, ptr as usize, len, 0, 0, 0, 0);
    }
}

pub fn close(fd: i32) {
    // SAFETY: no pointer arguments, so the kernel cannot touch our memory; a bad fd only yields
    // an error. Callers only pass fds they own.
    unsafe {
        let _ = syscall(nr::CLOSE, fd as usize, 0, 0, 0, 0, 0);
    }
}

pub unsafe fn read(fd: i32, buf: *mut u8, len: usize) -> io::Result<usize> {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe { syscall(nr::READ, fd as usize, buf as usize, len, 0, 0, 0) }
}

pub unsafe fn write(fd: i32, buf: *const u8, len: usize) -> io::Result<usize> {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe { syscall(nr::WRITE, fd as usize, buf as usize, len, 0, 0, 0) }
}

pub const EFD_CLOEXEC: usize = 0o2000000;
pub const EFD_NONBLOCK: usize = 0o4000;

pub fn eventfd(flags: usize) -> io::Result<i32> {
    // SAFETY: no pointer arguments, so the kernel cannot touch our memory; a bad fd only yields
    // an error.
    unsafe { syscall(nr::EVENTFD2, 0, flags, 0, 0, 0, 0).map(|fd| fd as i32) }
}

/// The handle other threads use to wake a sleeping core: an eventfd, read
/// by the core's driver (an io_uring read, or a member of the epoll set).
pub fn notifier() -> io::Result<i32> {
    eventfd(EFD_CLOEXEC)
}

/// Wake the core that sleeps on `notifier`.
#[inline]
pub fn notify(notifier: i32) {
    let one: u64 = 1;
    // SAFETY: `one` is a live 8-byte local, the size an eventfd write takes.
    unsafe {
        let _ = write(notifier, &one as *const u64 as *const u8, 8);
    }
}

pub fn close_notifier(notifier: i32) {
    close(notifier);
}

/// Let the calling thread, and the threads it starts from now on, run on
/// these CPUs only.
pub fn run_on(cpus: &[usize]) -> io::Result<()> {
    let mut mask = [0u64; 16]; // up to 1024 CPUs
    for &cpu in cpus {
        let Some(word) = mask.get_mut(cpu / 64) else {
            return Err(io::Error::from_raw_os_error(EINVAL));
        };
        *word |= 1 << (cpu % 64);
    }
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

/// CPU time that the calling thread has used so far, to compare with an
/// earlier value; what it counts differs from system to system. Exact at
/// any time, while [`cpu_time`] may lag behind by up to a timer tick.
pub(crate) fn thread_cpu() -> u64 {
    const CLOCK_THREAD_CPUTIME_ID: usize = 3;
    // Seconds and nanoseconds.
    let mut t = [0i64; 2];
    // SAFETY: `t` is a live local with the layout of a 64-bit `struct timespec`.
    unsafe {
        let _ = syscall(
            nr::CLOCK_GETTIME,
            CLOCK_THREAD_CPUTIME_ID,
            t.as_mut_ptr() as usize,
            0,
            0,
            0,
            0,
        );
    }
    t[0] as u64 * 1_000_000_000 + t[1] as u64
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
const SO_SNDTIMEO: usize = 21;
pub const SO_ERROR: usize = 4;
pub const SO_PROTOCOL: usize = 38;
pub const SO_REUSEPORT: usize = 15;
pub const SO_BROADCAST: usize = 6;
pub const SOL_UDP: usize = 17;
/// Cut a send into datagrams of this size (`u16`).
pub const UDP_SEGMENT: usize = 103;
/// Merge received datagrams; also the type of the message that tells their
/// size (`int`).
pub const UDP_GRO: usize = 104;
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

/// One control message (`struct cmsghdr`) of UDP segmentation: the datagram
/// size, on its way in (`UDP_SEGMENT`) or out (`UDP_GRO`).
#[repr(C)]
#[derive(Clone, Copy)]
pub struct UdpControl {
    /// `cmsg_len`: the header and the data, without padding.
    len: usize,
    level: i32,
    kind: i32,
    data: [u8; 8],
}

impl UdpControl {
    const HEADER: usize = 16;

    pub const fn zeroed() -> Self {
        UdpControl {
            len: 0,
            level: 0,
            kind: 0,
            data: [0; 8],
        }
    }

    /// Cut the data of a send into datagrams of `size` bytes.
    pub fn segment(size: u16) -> Self {
        let mut c = UdpControl {
            len: Self::HEADER + 2,
            level: SOL_UDP as i32,
            kind: UDP_SEGMENT as i32,
            data: [0; 8],
        };
        let [a, b] = size.to_ne_bytes();
        c.data[0] = a;
        c.data[1] = b;
        c
    }

    /// The size of each merged datagram, if the kernel merged any.
    pub fn gro_size(&self) -> Option<usize> {
        if self.level != SOL_UDP as i32
            || self.kind != UDP_GRO as i32
            || self.len < Self::HEADER + 4
        {
            return None;
        }
        let [a, b, c, d, ..] = self.data;
        usize::try_from(i32::from_ne_bytes([a, b, c, d])).ok()
    }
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
/// `unlinkat` flag: remove a directory.
pub const AT_REMOVEDIR: u32 = 0x200;
/// `fallocate` flag: leave the file's length as it is.
pub const FALLOC_FL_KEEP_SIZE: u32 = 1;
/// `sync_file_range` flag: start to write what is not being written yet.
pub const SYNC_FILE_RANGE_WRITE: u32 = 2;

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

/// Another descriptor for the same open file or socket.
pub fn dup(fd: i32) -> io::Result<i32> {
    const F_DUPFD_CLOEXEC: usize = 1030;
    // SAFETY: no pointer arguments, so the kernel cannot touch our memory; a bad fd only yields
    // an error.
    unsafe { syscall(nr::FCNTL, fd as usize, F_DUPFD_CLOEXEC, 0, 0, 0, 0).map(|fd| fd as i32) }
}

/// How long a blocking send may wait for room in the socket; zero is
/// forever.
pub fn set_send_timeout(fd: i32, micros: i64) -> io::Result<()> {
    // `struct timeval`, on every 64-bit Linux.
    let time: [i64; 2] = [micros / 1_000_000, micros % 1_000_000];
    // SAFETY: `time` is live and its size (16) is passed with it.
    unsafe {
        syscall(
            nr::SETSOCKOPT,
            fd as usize,
            SOL_SOCKET,
            SO_SNDTIMEO,
            time.as_ptr() as usize,
            16,
            0,
        )
        .map(|_| ())
    }
}

/// Send up to `len` bytes of `file` from `pos` on `socket`. Returns how
/// many; 0 is the end of the file.
pub fn sendfile(socket: i32, file: i32, pos: u64, len: usize) -> io::Result<usize> {
    let mut pos = pos as i64;
    // SAFETY: `pos` is a live `i64`, which the kernel reads and updates; the other arguments are
    // no pointers.
    unsafe {
        syscall(
            nr::SENDFILE,
            socket as usize,
            file as usize,
            &mut pos as *mut i64 as usize,
            len,
            0,
            0,
        )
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

/// Whether `fd` is a plain TCP socket (and not a multipath one, say).
pub fn is_tcp(fd: i32) -> bool {
    matches!(getsockopt_int(fd, SOL_SOCKET, SO_PROTOCOL), Ok(p) if p == IPPROTO_TCP as i32)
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
// io_uring system calls (the ABI structures are in `super::uring`)
// ---------------------------------------------------------------------------

pub mod uring_sys {
    use super::*;
    use crate::sys::uring::io_uring_params;

    pub fn setup(entries: u32, p: &mut io_uring_params) -> io::Result<i32> {
        // SAFETY: `p` is a live, exclusive `io_uring_params` with the kernel's layout (size
        // checked at compile time in `sys::uring`).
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
        // SAFETY: the caller upholds this function's safety contract.
        unsafe {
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
    }

    pub unsafe fn register(
        fd: i32,
        opcode: u32,
        arg: *const u8,
        nr_args: u32,
    ) -> io::Result<usize> {
        // SAFETY: the caller upholds this function's safety contract.
        unsafe {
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
}

// ---------------------------------------------------------------------------
// Readiness-based I/O (the epoll fallback driver)
// ---------------------------------------------------------------------------

pub const O_NONBLOCK: usize = 0o4000;
const F_GETFL: usize = 3;
const F_SETFL: usize = 4;
pub const SOCK_NONBLOCK: usize = 0o4000;
pub const MSG_DONTWAIT: u32 = 0x40;
pub const MSG_PEEK: u32 = 0x2;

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
    #[cfg(test)]
    super::RECEIVES.with(|n| n.set(n.get() + 1));
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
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
}

#[inline(always)]
pub unsafe fn raw_send(fd: i32, buf: *const u8, len: usize, flags: u32) -> isize {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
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
}

#[inline(always)]
pub unsafe fn raw_read(fd: i32, buf: *mut u8, len: usize) -> isize {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe { raw6(nr::READ, fd as usize, buf as usize, len, 0, 0, 0) }
}

#[inline(always)]
pub unsafe fn raw_write(fd: i32, buf: *const u8, len: usize) -> isize {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe { raw6(nr::WRITE, fd as usize, buf as usize, len, 0, 0, 0) }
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
    unsafe {
        raw6(
            nr::SENDTO,
            fd as usize,
            buf as usize,
            len,
            flags as usize,
            addr as usize,
            addr_len as usize,
        )
    }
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
    unsafe {
        raw6(
            nr::RECVFROM,
            fd as usize,
            buf as usize,
            len,
            flags as usize,
            addr as usize,
            addr_len as usize,
        )
    }
}

#[inline(always)]
pub unsafe fn raw_sendmsg(fd: i32, msg: *const msghdr, flags: u32) -> isize {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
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
}

#[inline(always)]
pub unsafe fn raw_recvmsg(fd: i32, msg: *mut msghdr, flags: u32) -> isize {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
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
}

#[inline(always)]
pub unsafe fn raw_pread(fd: i32, buf: *mut u8, len: usize, off: u64) -> isize {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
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
}

#[inline(always)]
pub unsafe fn raw_pwrite(fd: i32, buf: *const u8, len: usize, off: u64) -> isize {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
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
}

#[inline(always)]
pub unsafe fn raw_openat(dirfd: i32, path: *const u8, flags: u32, mode: u32) -> isize {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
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
}

/// `statx(2)`. `buf` must point to 256 writable bytes.
#[inline(always)]
pub unsafe fn raw_statx(dirfd: i32, path: *const u8, flags: u32, mask: u32, buf: *mut u8) -> isize {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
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
}

#[inline(always)]
pub unsafe fn raw_fsync(fd: i32, datasync: bool) -> isize {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        let n = if datasync { nr::FDATASYNC } else { nr::FSYNC };
        raw6(n, fd as usize, 0, 0, 0, 0, 0)
    }
}

/// `renameat2(2)` without flags, with both paths relative to the current
/// directory.
#[inline(always)]
pub unsafe fn raw_rename(from: *const u8, to: *const u8) -> isize {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        let cwd = AT_FDCWD as isize as usize;
        raw6(nr::RENAMEAT2, cwd, from as usize, cwd, to as usize, 0, 0)
    }
}

#[inline(always)]
pub unsafe fn raw_unlinkat(dirfd: i32, path: *const u8, flags: u32) -> isize {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        raw6(
            nr::UNLINKAT,
            dirfd as isize as usize,
            path as usize,
            flags as usize,
            0,
            0,
            0,
        )
    }
}

#[inline(always)]
pub unsafe fn raw_mkdirat(dirfd: i32, path: *const u8, mode: u32) -> isize {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        raw6(
            nr::MKDIRAT,
            dirfd as isize as usize,
            path as usize,
            mode as usize,
            0,
            0,
            0,
        )
    }
}

#[inline(always)]
pub unsafe fn raw_fallocate(fd: i32, mode: u32, off: u64, len: u64) -> isize {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        raw6(
            nr::FALLOCATE,
            fd as usize,
            mode as usize,
            off as usize,
            len as usize,
            0,
            0,
        )
    }
}

#[inline(always)]
pub unsafe fn raw_sync_file_range(fd: i32, off: u64, len: u64, flags: u32) -> isize {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        raw6(
            nr::SYNC_FILE_RANGE,
            fd as usize,
            off as usize,
            len as usize,
            flags as usize,
            0,
            0,
        )
    }
}

/// `getdents64(2)`: fills `buf` with directory entries. Zero is the end.
#[inline(always)]
pub unsafe fn raw_getdents64(fd: i32, buf: *mut u8, len: usize) -> isize {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe { raw6(nr::GETDENTS64, fd as usize, buf as usize, len, 0, 0, 0) }
}

#[inline(always)]
pub unsafe fn raw_accept4(fd: i32, addr: *mut u8, addrlen: *mut u32, flags: u32) -> isize {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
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
}

#[inline(always)]
pub unsafe fn raw_connect(fd: i32, addr: *const u8, len: u32) -> isize {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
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
}

pub const EPOLLIN: u32 = 0x001;
pub const EPOLLPRI: u32 = 0x002;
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

// ---------------------------------------------------------------------------
// Signals: blocked on every thread and read from a signalfd
// ---------------------------------------------------------------------------

pub const SIGHUP: i32 = 1;
pub const SIGINT: i32 = 2;
pub const SIGQUIT: i32 = 3;
pub const SIGUSR1: i32 = 10;
pub const SIGUSR2: i32 = 12;
pub const SIGPIPE: i32 = 13;
pub const SIGTERM: i32 = 15;
pub const SIGCHLD: i32 = 17;
pub const SIGWINCH: i32 = 28;

const SIG_BLOCK: usize = 0;
const SFD_NONBLOCK: usize = 0o4000;
const SFD_CLOEXEC: usize = 0o2000000;

/// The kernel's signal set: one bit per signal, signal `n` at bit `n - 1`.
fn sigset(signals: &[i32]) -> io::Result<u64> {
    let mut set = 0u64;
    for &s in signals {
        if !(1..=64).contains(&s) {
            return Err(io::Error::from_raw_os_error(EINVAL));
        }
        set |= 1 << (s - 1);
    }
    Ok(set)
}

/// Block `signals` on the calling thread; threads it starts afterwards
/// inherit the mask. Blocked signals stay pending for a signalfd to read.
pub fn block_signals(signals: &[i32]) -> io::Result<()> {
    let set = sigset(signals)?;
    // SAFETY: `set` is a live 8-byte signal set, the size passed; the old mask is not asked
    // for.
    unsafe {
        syscall(
            nr::RT_SIGPROCMASK,
            SIG_BLOCK,
            &set as *const u64 as usize,
            0,
            8,
            0,
            0,
        )
    }
    .map(|_| ())
}

/// A non-blocking descriptor that becomes readable when one of `signals`
/// is pending.
pub fn signal_source(signals: &[i32]) -> io::Result<i32> {
    let set = sigset(signals)?;
    // SAFETY: `set` is a live 8-byte signal set, the size passed.
    unsafe {
        syscall(
            nr::SIGNALFD4,
            usize::MAX, // -1: a new signalfd
            &set as *const u64 as usize,
            8,
            SFD_NONBLOCK | SFD_CLOEXEC,
            0,
            0,
        )
    }
    .map(|fd| fd as i32)
}

/// Take one pending signal from `source`, if any.
pub fn signal_take(source: i32) -> io::Result<Option<i32>> {
    // `struct signalfd_siginfo` is 128 bytes; `ssi_signo` is its first field.
    let mut info = [0u8; 128];
    loop {
        // SAFETY: `info` is a live, writable 128-byte buffer, the length passed.
        match unsafe { read(source, info.as_mut_ptr(), info.len()) } {
            Ok(n) if n >= 4 => {
                return Ok(Some(i32::from_ne_bytes([
                    info[0], info[1], info[2], info[3],
                ])));
            }
            Ok(_) => return Ok(None),
            Err(e) if e.raw_os_error() == Some(EINTR) => continue,
            Err(e) if e.raw_os_error() == Some(EAGAIN) => return Ok(None),
            Err(e) => return Err(e),
        }
    }
}

// ---------------------------------------------------------------------------
// File changes: inotify
// ---------------------------------------------------------------------------

const IN_CLOEXEC: usize = 0o2000000;
const IN_NONBLOCK: usize = 0o4000;

/// A non-blocking descriptor that becomes readable when a file it watches
/// changes.
pub fn inotify() -> io::Result<i32> {
    // SAFETY: no pointer arguments, so the kernel cannot touch our memory.
    unsafe { syscall(nr::INOTIFY_INIT1, IN_NONBLOCK | IN_CLOEXEC, 0, 0, 0, 0, 0) }
        .map(|fd| fd as i32)
}

/// Watch what is at `path` for the changes in `mask`. Returns the watch.
///
/// # Safety
/// `path` must point to a NUL-terminated string.
pub unsafe fn inotify_add(fd: i32, path: *const u8, mask: u32) -> io::Result<i32> {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        syscall(
            nr::INOTIFY_ADD_WATCH,
            fd as usize,
            path as usize,
            mask as usize,
            0,
            0,
            0,
        )
    }
    .map(|w| w as i32)
}

/// End the watch `watch`.
pub fn inotify_remove(fd: i32, watch: i32) -> io::Result<()> {
    // SAFETY: no pointer arguments, so the kernel cannot touch our memory.
    unsafe {
        syscall(
            nr::INOTIFY_RM_WATCH,
            fd as usize,
            watch as usize,
            0,
            0,
            0,
            0,
        )
    }
    .map(|_| ())
}

/// Read the changes there are into `buf`. Returns how many bytes they take,
/// or `None` if there are none.
pub fn inotify_take(fd: i32, buf: &mut [u8]) -> io::Result<Option<usize>> {
    loop {
        // SAFETY: `buf` is live and writable for the length passed.
        match unsafe { read(fd, buf.as_mut_ptr(), buf.len()) } {
            Ok(n) => return Ok((n > 0).then_some(n)),
            Err(e) if e.raw_os_error() == Some(EINTR) => continue,
            Err(e) if e.raw_os_error() == Some(EAGAIN) => return Ok(None),
            Err(e) => return Err(e),
        }
    }
}
