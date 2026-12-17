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

use crate::buf_ring::RingBuf;
use crate::driver::Op;
use crate::net::RecvCore;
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
                            && crate::runtime::try_with_driver(|d| d.level_poll()).unwrap_or(false);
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

/// Above this many unsent bytes, [`RingStream`] writes wait for the kernel
/// to catch up instead of buffering more.
const RING_HIGH_WATER: usize = 256 * 1024;

/// A stream socket with poll-style `read`/`write` whose I/O goes through
/// the io_uring queue instead of one system call per operation.
///
/// Reads come from the core's buffer pool (see
/// [`Builder::buffer_ring`](crate::Builder::buffer_ring)): with io_uring one
/// multishot receive stays armed for the connection, so a request costs no
/// receive call at all. Writes are copied into a per-connection buffer
/// that is reused, and handed to the kernel as one send request. Requests
/// from every connection that became ready in the same turn of the event
/// loop reach the kernel in a single `io_uring_enter`, where
/// [`PollStream`] makes two system calls per request.
///
/// Prefer `RingStream` for servers with many connections; prefer
/// [`PollStream`] where memory per connection matters most (it keeps no
/// buffers) or the runtime has no buffer pool.
///
/// End a connection with `shutdown`, which waits until the kernel took
/// everything written. Dropping a `RingStream` cancels a send the socket
/// has not accepted yet.
pub struct RingStream<S: AsRawSource> {
    recv: RecvCore,
    /// A received chunk not fully handed out yet, and how much of it was.
    cur: Option<RingBuf>,
    cur_off: usize,
    /// Written but not yet handed to the kernel.
    wbuf: Vec<u8>,
    /// The send in flight and how much of its buffer earlier sends took.
    sending: Option<Op<Vec<u8>>>,
    sent: usize,
    /// The other of the two write buffers, kept for reuse.
    spare: Vec<u8>,
    /// Flush need not wait for a send in flight (see `poll_flush`).
    lazy: bool,
    // Last, so every request above is cancelled before the socket closes.
    inner: S,
}

impl<S: AsRawSource + std::fmt::Debug> std::fmt::Debug for RingStream<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RingStream")
            .field("inner", &self.inner)
            .field("unsent", &self.wbuf.len())
            .finish_non_exhaustive()
    }
}

impl<S: AsRawSource> RingStream<S> {
    /// Wrap a connected stream socket. Fails if the runtime was built
    /// without [`Builder::buffer_ring`](crate::Builder::buffer_ring).
    pub fn new(inner: S) -> io::Result<Self> {
        Ok(RingStream {
            recv: RecvCore::new()?,
            cur: None,
            cur_off: 0,
            wbuf: Vec::new(),
            sending: None,
            sent: 0,
            spare: Vec::new(),
            lazy: crate::runtime::try_with_driver(|d| d.is_uring()).unwrap_or(false),
            inner,
        })
    }

    /// The wrapped socket.
    pub fn get_ref(&self) -> &S {
        &self.inner
    }

    /// Read into `dst`. `Ok(0)` means end of stream (or an empty `dst`).
    pub fn poll_read(&mut self, cx: &mut Context<'_>, dst: &mut [u8]) -> Poll<io::Result<usize>> {
        let len = dst.len();
        // SAFETY: an initialised slice is a valid uninitialised one too, and the reader only
        // writes to it.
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
        if dst.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let buf = match self.cur.take() {
            Some(buf) => buf,
            None => match ready!(self.recv.poll_next(cx, sys::raw_source(&self.inner))) {
                None => return Poll::Ready(Ok(0)),
                Some(Err(e)) => return Poll::Ready(Err(e)),
                Some(Ok(buf)) => {
                    self.cur_off = 0;
                    buf
                }
            },
        };
        let rest = buf.get(self.cur_off..).unwrap_or_default();
        let n = rest.len().min(dst.len());
        // SAFETY: `rest` holds at least `n` initialised bytes, `dst` has room for `n`, and the
        // pool's memory never overlaps the caller's slice.
        unsafe { std::ptr::copy_nonoverlapping(rest.as_ptr(), dst.as_mut_ptr() as *mut u8, n) };
        self.cur_off += n;
        // Hand the pool its buffer back as soon as it is empty.
        if self.cur_off < buf.len() {
            self.cur = Some(buf);
        }
        Poll::Ready(Ok(n))
    }

    /// Queue a send of `buf` from `from` on.
    fn submit(&mut self, buf: Vec<u8>, from: usize) {
        let fd = sys::raw_source(&self.inner);
        self.sent = from;
        self.sending = Some(Op::submit(buf, |buf, _| {
            let mut sqe = io_uring_sqe::new(IORING_OP_SEND, fd);
            // SAFETY: `from < buf.len()`, so the pointer stays inside the buffer.
            sqe.addr = unsafe { buf.as_ptr().add(from) } as u64;
            sqe.len = (buf.len() - from).min(u32::MAX as usize) as u32;
            // WAITALL: io_uring keeps sending until the socket took all of
            // it, so one request carries the whole buffer.
            sqe.op_flags = sys::MSG_NOSIGNAL | sys::MSG_WAITALL;
            sqe
        }));
    }

    /// Start sending what is buffered, unless a send is already in flight.
    fn kick(&mut self) {
        if self.sending.is_none() && !self.wbuf.is_empty() {
            let buf = std::mem::replace(&mut self.wbuf, std::mem::take(&mut self.spare));
            self.submit(buf, 0);
        }
    }

    /// Account for a finished send: send the rest if it came up short,
    /// otherwise keep its buffer for reuse.
    fn finished(&mut self, c: crate::driver::Completion, mut buf: Vec<u8>) -> io::Result<()> {
        self.sending = None;
        let n = c.result()? as usize;
        if n == 0 {
            return Err(io::ErrorKind::WriteZero.into());
        }
        let done = self.sent + n;
        if done < buf.len() {
            self.submit(buf, done);
        } else {
            buf.clear();
            self.spare = buf;
        }
        Ok(())
    }

    /// Pick up the send in flight if it has completed, without waiting for
    /// it or asking to be woken.
    fn reap(&mut self) -> io::Result<()> {
        if let Some((c, buf)) = self.sending.as_mut().and_then(Op::try_take) {
            self.finished(c, buf)?;
        }
        Ok(())
    }

    /// Wait for the send in flight, then start the next one. Ready once no
    /// send is in flight and nothing is buffered.
    fn poll_drain(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        loop {
            let Some(op) = self.sending.as_mut() else {
                if self.wbuf.is_empty() {
                    return Poll::Ready(Ok(()));
                }
                self.kick();
                continue;
            };
            let (c, buf) = ready!(Pin::new(op).poll(cx));
            self.finished(c, buf)?;
        }
    }

    /// Buffer `src` for sending and start a send if none is in flight.
    /// Waits only when more than 256 KiB are unsent. An error of an earlier
    /// send is reported here.
    pub fn poll_write(&mut self, cx: &mut Context<'_>, src: &[u8]) -> Poll<io::Result<usize>> {
        self.reap()?;
        if self.wbuf.len() >= RING_HIGH_WATER {
            ready!(self.poll_drain(cx))?;
        }
        self.wbuf.extend_from_slice(src);
        self.kick();
        Poll::Ready(Ok(src.len()))
    }

    /// Buffer several slices, as [`poll_write`](Self::poll_write) does.
    pub fn poll_write_vectored(
        &mut self,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.reap()?;
        if self.wbuf.len() >= RING_HIGH_WATER {
            ready!(self.poll_drain(cx))?;
        }
        let mut n = 0;
        for b in bufs {
            self.wbuf.extend_from_slice(b);
            n += b.len();
        }
        self.kick();
        Poll::Ready(Ok(n))
    }

    /// Make sure everything written so far is on its way.
    ///
    /// With io_uring this is ready as soon as all of it is in one send
    /// request: the kernel finishes that request by itself, and waiting
    /// for its result would wake the task once more per response for
    /// nothing. An error of that send is reported by the next write, flush
    /// or shutdown. Only when more was written while a send was in flight
    /// (or on the epoll driver) does flush wait for the kernel.
    pub fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.reap()?;
        self.kick();
        if self.lazy && self.wbuf.is_empty() {
            return Poll::Ready(Ok(()));
        }
        self.poll_drain(cx)
    }

    /// Flush, then shut down the write half.
    pub fn poll_shutdown(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        ready!(self.poll_drain(cx))?;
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

    /// Write all of `src` and wait until the kernel took it.
    pub async fn write_all(&mut self, src: &[u8]) -> io::Result<()> {
        std::future::poll_fn(|cx| self.poll_write(cx, src)).await?;
        std::future::poll_fn(|cx| self.poll_drain(cx)).await
    }
}

impl<S: AsRawSource> Unpin for RingStream<S> {}
