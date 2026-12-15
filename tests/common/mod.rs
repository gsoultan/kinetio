//! Helpers shared by the integration tests.

#![allow(dead_code)]

use kinetio::DriverKind;

/// Every I/O driver this platform has, with the name `Stats::driver`
/// reports for it.
pub fn drivers() -> Vec<(DriverKind, &'static str)> {
    #[cfg(target_os = "linux")]
    return vec![
        (DriverKind::IoUring, "io_uring"),
        (DriverKind::Epoll, "epoll"),
    ];
    #[cfg(target_os = "macos")]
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
    #[cfg(target_os = "macos")]
    return (DriverKind::Kqueue, "kqueue");
    #[cfg(windows)]
    return (DriverKind::Iocp, "iocp");
}
