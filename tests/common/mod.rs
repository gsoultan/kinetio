//! Helpers shared by the integration tests.

#![allow(dead_code)]

use kinetio::DriverKind;

/// How often to repeat something: `n` times, or a few times under Miri, which
/// takes hundreds of times longer for everything.
pub const fn times(n: usize) -> usize {
    match cfg!(miri) {
        true if n > 20 => 20 + n / 2_000,
        _ => n,
    }
}

/// Every I/O driver this platform has, with the name `Stats::driver`
/// reports for it.
pub fn drivers() -> Vec<(DriverKind, &'static str)> {
    #[cfg(target_os = "linux")]
    {
        // io_uring can be missing: an old kernel, a seccomp filter, or an
        // emulator such as qemu user mode. Test what is there.
        if kinetio::Builder::new()
            .workers(1)
            .driver(DriverKind::IoUring)
            .build()
            .is_ok()
        {
            return vec![
                (DriverKind::IoUring, "io_uring"),
                (DriverKind::Epoll, "epoll"),
            ];
        }
        eprintln!("io_uring is not available here; testing epoll only");
        vec![(DriverKind::Epoll, "epoll")]
    }
    #[cfg(any(target_os = "macos", target_os = "freebsd"))]
    return vec![(DriverKind::Kqueue, "kqueue")];
    #[cfg(windows)]
    return vec![(DriverKind::Iocp, "iocp")];
}

/// The driver that works everywhere on this platform: epoll on Linux
/// (io_uring can be blocked by a sandbox), kqueue on macOS, I/O completion
/// ports on Windows.
pub fn fallback() -> (DriverKind, &'static str) {
    #[cfg(target_os = "linux")]
    return (DriverKind::Epoll, "epoll");
    #[cfg(any(target_os = "macos", target_os = "freebsd"))]
    return (DriverKind::Kqueue, "kqueue");
    #[cfg(windows)]
    return (DriverKind::Iocp, "iocp");
}
