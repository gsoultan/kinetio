//! Raw system calls and OS ABI definitions, with no dependencies.
//!
//! kinetio does not use `libc`, `windows-sys` or any other crate. Each
//! platform module declares exactly what the runtime needs:
//!
//! * `linux`: system calls issued with inline assembly, and the kernel's
//!   structures with their exact layout.
//! * `macos`: the BSD socket API, `kqueue` and friends, declared with
//!   `extern "C"` against `libSystem`, which every macOS program links.
//!   (macOS has no stable system call interface, so `libSystem` is the
//!   lowest level a program may use.)
//! * `windows`: Winsock, I/O completion ports and the few `ntdll` calls
//!   needed for socket readiness, declared with `extern "system"`.
//!
//! All of them export the same names (`socket`, `bind`, `raw_recv`, the
//! errno values the runtime checks, ...), so code above this module is
//! shared. [`uring`] holds the io_uring structures, which every backend
//! uses to describe an operation.
//!
//! This module is public only so that kinetio's own tests and benchmarks can
//! reach it. It is hidden from the documentation and is not part of the
//! stable API: anything in it may change or disappear in any release.

#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "linux")]
pub use linux::*;

#[cfg(any(target_os = "macos", target_os = "freebsd"))]
mod bsd;
#[cfg(any(target_os = "macos", target_os = "freebsd"))]
pub use bsd::*;

#[cfg(windows)]
mod windows;
#[cfg(windows)]
pub use windows::*;

pub mod uring;

/// Pin the calling thread to one CPU.
pub fn pin_to_cpu(cpu: usize) -> std::io::Result<()> {
    run_on(&[cpu])
}

#[cfg(all(test, unix))]
thread_local! {
    /// How often this thread has called `raw_recv`.
    pub(crate) static RECEIVES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(not(any(
    target_os = "linux",
    target_os = "macos",
    target_os = "freebsd",
    windows
)))]
compile_error!("kinetio supports Linux, macOS, FreeBSD and Windows");

/// The standard trait for "has a raw socket": `AsRawFd` on Unix,
/// `AsRawSocket` on Windows. `io::PollStream` takes either.
#[cfg(unix)]
pub use std::os::fd::AsRawFd as AsRawSource;
#[cfg(windows)]
pub use std::os::windows::io::AsRawSocket as AsRawSource;

/// The runtime's number for `s`'s socket.
#[inline]
pub fn raw_source<S: AsRawSource + ?Sized>(s: &S) -> i32 {
    #[cfg(unix)]
    return s.as_raw_fd();
    #[cfg(windows)]
    return fd_of(s.as_raw_socket() as usize);
}
