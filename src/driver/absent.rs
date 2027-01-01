//! Stand-ins for the backends a platform does not have.
//!
//! The driver matches on its backend in a few dozen places. Rather than
//! putting a `#[cfg]` on every arm, a backend that does not exist on this
//! platform is an uninhabited enum here: its arms still type-check, and
//! the compiler removes them, since no value of the type can exist.

/// io_uring, outside Linux.
#[cfg(not(target_os = "linux"))]
pub(crate) mod ring {
    use std::io;
    use std::time::Duration;

    use crate::sys::uring::{io_uring_cqe, io_uring_sqe, iovec};

    pub(crate) enum Ring {}

    #[allow(clippy::unused_self, dead_code)]
    impl Ring {
        pub(crate) fn fd(&self) -> i32 {
            match *self {}
        }

        pub(crate) fn uses_defer_taskrun(&self) -> bool {
            match *self {}
        }

        pub(crate) fn push(&mut self, _sqe: &io_uring_sqe) -> bool {
            match *self {}
        }

        pub(crate) fn pending(&self) -> u32 {
            match *self {}
        }

        pub(crate) fn submit(&mut self) -> io::Result<()> {
            match *self {}
        }

        pub(crate) fn submit_and_wait(&mut self, _timeout: Option<Duration>) -> io::Result<()> {
            match *self {}
        }

        pub(crate) fn reap(&mut self, _f: impl FnMut(&io_uring_cqe)) -> usize {
            match *self {}
        }

        pub(crate) fn has_completions(&self) -> bool {
            match *self {}
        }

        pub(crate) unsafe fn register_buffers(&self, _iovecs: &[iovec]) -> io::Result<()> {
            match *self {}
        }

        pub(crate) unsafe fn register_buf_ring(
            &self,
            _addr: *mut u8,
            _entries: u32,
            _bgid: u16,
            _flags: u16,
        ) -> io::Result<()> {
            match *self {}
        }
    }
}

/// The readiness backend (epoll, kqueue), on Windows.
#[cfg(windows)]
pub(crate) mod epoll {
    use std::io;
    use std::time::Duration;

    use super::super::Driver;
    use crate::sys::uring::io_uring_sqe;

    pub(crate) enum Epoll {}

    impl Epoll {
        pub(crate) fn should_poll(&mut self) -> bool {
            match *self {}
        }

        pub(crate) fn would_block(&mut self, _fd: i32, _write: bool) {
            match *self {}
        }

        pub(crate) fn emptied(&mut self, _fd: i32, _n: usize, _room: usize) -> bool {
            match *self {}
        }
    }

    impl Driver {
        // `Epoll` has no values on this platform, so the driver never has
        // this backend and these are never called.
        pub(in crate::driver) fn epoll_submit(&mut self, _sqe: &io_uring_sqe) {}

        pub(in crate::driver) fn epoll_cancel(&mut self, _idx: u32) {}

        pub(in crate::driver) fn epoll_take_up(&mut self, _idx: u32) {}

        pub(in crate::driver) fn epoll_wait(
            &mut self,
            _timeout: Option<Duration>,
        ) -> io::Result<()> {
            Ok(())
        }
    }
}
