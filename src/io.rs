//! Poll-style I/O on top of kinetio's sockets.
//!
//! kinetio's own API passes buffers by value, because io_uring owns the
//! memory while an operation runs. Most of the Rust ecosystem (hyper, axum,
//! tonic, codecs) instead expects `poll_read(&mut [u8])` and
//! `poll_write(&[u8])` on borrowed slices. [`PollStream`] serves those
//! directly from the caller's memory: it tries the non-blocking `recv` or
//! `send` right away and, only when the socket is not ready, waits for
//! readiness with an io_uring poll request (or the epoll driver's
//! equivalent). It keeps no buffers of its own and copies nothing, so a
//! connection costs no more memory than the library above it uses.
//!
//! The adapter needs no dependencies. With the `tokio-io` feature it also
//! implements `tokio::io::AsyncRead`/`AsyncWrite`, and with the `hyper`
//! feature `hyper::rt::Read`/`Write` (see [`crate::compat`]).

use crate::sys::AsRawSource;
use std::future::Future;
use std::io;
use std::mem::MaybeUninit;
use std::pin::Pin;
use std::task::{ready, Context, Poll};

use crate::driver::Op;
use crate::sys::{self, uring::*};

/// A stream socket with poll-style `read`/`write`. Build one with
/// [`PollStream::new`] from a [`TcpStream`](crate::net::TcpStream) or
/// [`UnixStream`](crate::net::UnixStream). Like the socket inside it, a
/// `PollStream` stays on the core that made it.
pub struct PollStream<S: AsRawSource> {
    inner: S,
    /// Waits for the socket to become readable / writable.
    rpoll: Option<Op<()>>,
    wpoll: Option<Op<()>>,
    /// The last read came back short, so the socket is most likely empty:
    /// wait for readiness before trying again, instead of making a `recv`
    /// that would fail. (Tokio does the same.)
    drained: bool,
}

impl<S: AsRawSource + std::fmt::Debug> std::fmt::Debug for PollStream<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PollStream")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

impl<S: AsRawSource> PollStream<S> {
    /// Wrap a connected stream socket.
    pub fn new(inner: S) -> Self {
        PollStream {
            inner,
            rpoll: None,
            wpoll: None,
            drained: false,
        }
    }

    /// The wrapped socket.
    pub fn get_ref(&self) -> &S {
        &self.inner
    }

    /// Unwrap the socket. A readiness wait still in flight is cancelled.
    pub fn into_inner(self) -> S {
        self.inner
    }

    /// Wait for readiness in `events`. Ready once the poll request
    /// completed; the caller then retries its syscall.
    fn poll_ready(
        fd: i32,
        slot: &mut Option<Op<()>>,
        events: u32,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<()>> {
        let op = slot.get_or_insert_with(|| {
            Op::submit((), |_, _| {
                let mut sqe = io_uring_sqe::new(IORING_OP_POLL_ADD, fd);
                sqe.op_flags = events;
                sqe
            })
        });
        let (c, ()) = ready!(Pin::new(op).poll(cx));
        *slot = None;
        c.result().map(|_| ()).into()
    }

    /// Read into `dst`. `Ok(0)` means end of stream (or an empty `dst`).
    pub fn poll_read(&mut self, cx: &mut Context<'_>, dst: &mut [u8]) -> Poll<io::Result<usize>> {
        let len = dst.len();
        // Safety: an initialised slice is a valid uninitialised one too, and
        // the reader only writes to it.
        let dst = unsafe {
            std::slice::from_raw_parts_mut(dst.as_mut_ptr() as *mut MaybeUninit<u8>, len)
        };
        self.poll_read_uninit(cx, dst)
    }

    /// Read into possibly uninitialised memory. The first `n` bytes of
    /// `dst` are initialised when `Ok(n)` returns.
    pub fn poll_read_uninit(
        &mut self,
        cx: &mut Context<'_>,
        dst: &mut [MaybeUninit<u8>],
    ) -> Poll<io::Result<usize>> {
        let fd = sys::raw_source(&self.inner);
        loop {
            if self.rpoll.is_none() && !self.drained {
                // SAFETY: `dst` is a live, exclusive slice of `dst.len()` bytes; `recv` writes
                // at most that many.
                let r = unsafe {
                    sys::raw_recv(
                        fd,
                        dst.as_mut_ptr() as *mut u8,
                        dst.len(),
                        sys::MSG_DONTWAIT,
                    )
                };
                match r {
                    r if r >= 0 => {
                        // A short read means the socket is empty now. When
                        // the poll reports live state, wait on it next time
                        // instead of paying for a recv that returns EAGAIN.
                        self.drained = r > 0
                            && (r as usize) < dst.len()
                            && crate::runtime::with_driver(|d| d.level_poll());
                        return Poll::Ready(Ok(r as usize));
                    }
                    r if r == -(sys::EINTR as isize) => continue,
                    r if r != -(sys::EAGAIN as isize) => {
                        return Poll::Ready(Err(io::Error::from_raw_os_error(-r as i32)))
                    }
                    _ => {}
                }
            }
            ready!(Self::poll_ready(fd, &mut self.rpoll, POLLIN, cx))?;
            self.drained = false;
        }
    }

    /// Send from `src`. Returns how much the kernel took.
    pub fn poll_write(&mut self, cx: &mut Context<'_>, src: &[u8]) -> Poll<io::Result<usize>> {
        let fd = sys::raw_source(&self.inner);
        loop {
            if self.wpoll.is_none() {
                // SAFETY: `src` is a live slice of `src.len()` bytes; `send` only reads it.
                let r = unsafe {
                    sys::raw_send(
                        fd,
                        src.as_ptr(),
                        src.len(),
                        sys::MSG_DONTWAIT | sys::MSG_NOSIGNAL,
                    )
                };
                match r {
                    r if r >= 0 => return Poll::Ready(Ok(r as usize)),
                    r if r == -(sys::EINTR as isize) => continue,
                    r if r != -(sys::EAGAIN as isize) => {
                        return Poll::Ready(Err(io::Error::from_raw_os_error(-r as i32)))
                    }
                    _ => {}
                }
            }
            ready!(Self::poll_ready(fd, &mut self.wpoll, POLLOUT, cx))?;
        }
    }

    /// Send several slices with one `sendmsg`.
    pub fn poll_write_vectored(
        &mut self,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let fd = sys::raw_source(&self.inner);
        loop {
            if self.wpoll.is_none() {
                let mut msg = sys::msghdr::zeroed();
                // IoSlice has the layout of `struct iovec`.
                msg.msg_iov = bufs.as_ptr() as *mut sys::iovec;
                msg.msg_iovlen = bufs.len().min(1024) as _;
                let r =
                    // SAFETY: `msg` is a live local whose iovec array is `bufs`, which outlives
                    // the call; `IoSlice` is guaranteed to have the layout of `struct iovec` on
                    // Unix.
                    unsafe { sys::raw_sendmsg(fd, &msg, sys::MSG_DONTWAIT | sys::MSG_NOSIGNAL) };
                match r {
                    r if r >= 0 => return Poll::Ready(Ok(r as usize)),
                    r if r == -(sys::EINTR as isize) => continue,
                    r if r != -(sys::EAGAIN as isize) => {
                        return Poll::Ready(Err(io::Error::from_raw_os_error(-r as i32)))
                    }
                    _ => {}
                }
            }
            ready!(Self::poll_ready(fd, &mut self.wpoll, POLLOUT, cx))?;
        }
    }

    /// Nothing is buffered here, so there is nothing to flush.
    pub fn poll_flush(&mut self, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    /// Shut down the write half.
    pub fn poll_shutdown(&mut self, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match sys::shutdown(sys::raw_source(&self.inner), sys::SHUT_WR) {
            // Not connected (any more): nothing to shut down.
            Err(e) if e.raw_os_error() == Some(sys::ENOTCONN) => Poll::Ready(Ok(())),
            r => Poll::Ready(r),
        }
    }

    /// Read into `dst`, as an async fn.
    pub async fn read(&mut self, dst: &mut [u8]) -> io::Result<usize> {
        std::future::poll_fn(|cx| self.poll_read(cx, dst)).await
    }

    /// Write all of `src`.
    pub async fn write_all(&mut self, mut src: &[u8]) -> io::Result<()> {
        while !src.is_empty() {
            let n = std::future::poll_fn(|cx| self.poll_write(cx, src)).await?;
            if n == 0 {
                return Err(io::ErrorKind::WriteZero.into());
            }
            src = &src[n..];
        }
        Ok(())
    }
}

impl<S: AsRawSource> Unpin for PollStream<S> {}
