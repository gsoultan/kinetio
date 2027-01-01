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
    /// completed; the caller then retries its syscall. `failed` says that
    /// the last one would have blocked.
    fn poll_ready(
        fd: i32,
        slot: &mut Option<Op<()>>,
        events: u32,
        failed: bool,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<()>> {
        let op = slot.get_or_insert_with(|| {
            if failed {
                crate::runtime::try_with_driver(|d| d.would_block(fd, events == POLLOUT));
            }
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
                let turn = ready!(crate::runtime::poll_turn(cx));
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
                        // After a short read the socket is empty. Wait next
                        // time, instead of paying for a recv that returns
                        // EAGAIN.
                        let (n, room) = (r as usize, dst.len());
                        self.drained = n < room
                            && crate::runtime::try_with_driver(|d| d.emptied(fd, n, room))
                                .unwrap_or(false);
                        turn.moved(r as usize);
                        return Poll::Ready(Ok(r as usize));
                    }
                    r if r == -(sys::EINTR as isize) => continue,
                    r if r != -(sys::EAGAIN as isize) => {
                        return Poll::Ready(Err(io::Error::from_raw_os_error(-r as i32)))
                    }
                    _ => {}
                }
            }
            let failed = !std::mem::take(&mut self.drained);
            ready!(Self::poll_ready(fd, &mut self.rpoll, POLLIN, failed, cx))?;
        }
    }

    /// Send from `src`. Returns how much the kernel took.
    pub fn poll_write(&mut self, cx: &mut Context<'_>, src: &[u8]) -> Poll<io::Result<usize>> {
        let fd = sys::raw_source(&self.inner);
        loop {
            if self.wpoll.is_none() {
                let turn = ready!(crate::runtime::poll_turn(cx));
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
                    r if r >= 0 => {
                        turn.moved(r as usize);
                        return Poll::Ready(Ok(r as usize));
                    }
                    r if r == -(sys::EINTR as isize) => continue,
                    r if r != -(sys::EAGAIN as isize) => {
                        return Poll::Ready(Err(io::Error::from_raw_os_error(-r as i32)))
                    }
                    _ => {}
                }
            }
            ready!(Self::poll_ready(fd, &mut self.wpoll, POLLOUT, true, cx))?;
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
                let turn = ready!(crate::runtime::poll_turn(cx));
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
                    r if r >= 0 => {
                        turn.moved(r as usize);
                        return Poll::Ready(Ok(r as usize));
                    }
                    r if r == -(sys::EINTR as isize) => continue,
                    r if r != -(sys::EAGAIN as isize) => {
                        return Poll::Ready(Err(io::Error::from_raw_os_error(-r as i32)))
                    }
                    _ => {}
                }
            }
            ready!(Self::poll_ready(fd, &mut self.wpoll, POLLOUT, true, cx))?;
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

/// A [`RingStream`] waiting for input frees write buffers larger than this,
/// so a connection that once sent a large reply does not hold on to its
/// memory while idle.
const RING_KEEP: usize = 64 * 1024;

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
    /// A writer waits for the send in flight, so its waker must stay.
    draining: bool,
    /// A send failed while its result was collected on the read side; the
    /// next write, flush or shutdown reports it.
    error: Option<io::Error>,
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
        RingStream::try_new(inner).map_err(|(e, _)| e)
    }

    /// Like [`new`](RingStream::new), but hands the socket back on
    /// failure so the caller can fall back to a [`PollStream`]:
    ///
    /// ```no_run
    /// # use kinetio::io::{PollStream, RingStream};
    /// # fn f(tcp: kinetio::net::TcpStream) {
    /// match RingStream::try_new(tcp) {
    ///     Ok(ring) => { /* io_uring receive queue */ }
    ///     Err((_, tcp)) => { let _poll = PollStream::new(tcp); }
    /// }
    /// # }
    /// ```
    pub fn try_new(inner: S) -> Result<Self, (io::Error, S)> {
        match RecvCore::new() {
            Ok(recv) => Ok(RingStream {
                recv,
                cur: None,
                cur_off: 0,
                wbuf: Vec::new(),
                sending: None,
                sent: 0,
                spare: Vec::new(),
                lazy: crate::runtime::try_with_driver(|d| d.is_uring()).unwrap_or(false),
                draining: false,
                error: None,
                inner,
            }),
            Err(e) => Err((e, inner)),
        }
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
            None => match self.recv.poll_next(cx, sys::raw_source(&self.inner)) {
                Poll::Pending => {
                    self.trim(cx);
                    return Poll::Pending;
                }
                Poll::Ready(None) => return Poll::Ready(Ok(0)),
                Poll::Ready(Some(Err(e))) => return Poll::Ready(Err(e)),
                Poll::Ready(Some(Ok(buf))) => {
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

    /// The connection waits for input: free write buffers that a large
    /// reply left behind. If one is still being sent, `cx`'s task is woken
    /// when it is done and gets here again.
    fn trim(&mut self, cx: &mut Context<'_>) {
        // The common case, small replies: nothing to do.
        let large = |b: &Vec<u8>| b.capacity() > RING_KEEP;
        let sending = self.sending.as_ref().and_then(Op::data).is_some_and(large);
        if !sending && !large(&self.spare) && !large(&self.wbuf) {
            return;
        }
        // While a writer waits for the send, it picks up the result itself;
        // taking over its waker here would leave it asleep.
        while sending && !self.draining {
            let Some(Poll::Ready((c, buf))) = self.sending.as_mut().map(|op| Pin::new(op).poll(cx))
            else {
                break;
            };
            if let Err(e) = self.finished(c, buf) {
                self.error = Some(e);
            }
        }
        for b in [&mut self.spare, &mut self.wbuf] {
            if b.is_empty() && large(b) {
                *b = Vec::new();
            }
        }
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
        self.draining = false;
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
        if let Some(e) = self.error.take() {
            return Err(e);
        }
        if let Some((c, buf)) = self.sending.as_mut().and_then(Op::try_take) {
            self.finished(c, buf)?;
        }
        Ok(())
    }

    /// Wait for the send in flight, then start the next one. Ready once no
    /// send is in flight and nothing is buffered.
    fn poll_drain(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        loop {
            if let Some(e) = self.error.take() {
                return Poll::Ready(Err(e));
            }
            let Some(op) = self.sending.as_mut() else {
                if self.wbuf.is_empty() {
                    return Poll::Ready(Ok(()));
                }
                self.kick();
                continue;
            };
            self.draining = true;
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

/// Poll-style reading, implemented by kinetio's stream adapters and by
/// [`BufStream`], so protocol code can be written once over any of them.
pub trait AsyncRead {
    /// Read into `dst`. `Ok(0)` means end of stream (or an empty `dst`).
    fn poll_read(&mut self, cx: &mut Context<'_>, dst: &mut [u8]) -> Poll<io::Result<usize>>;
}

/// Poll-style writing; see [`AsyncRead`].
pub trait AsyncWrite {
    /// Write some of `src`; returns how much was taken.
    fn poll_write(&mut self, cx: &mut Context<'_>, src: &[u8]) -> Poll<io::Result<usize>>;
    /// Push buffered bytes to the socket.
    fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>>;
    /// Flush, then shut down the write half.
    fn poll_shutdown(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>>;
}

macro_rules! adapter_traits {
    ($t:ident) => {
        impl<S: AsRawSource> AsyncRead for $t<S> {
            fn poll_read(
                &mut self,
                cx: &mut Context<'_>,
                dst: &mut [u8],
            ) -> Poll<io::Result<usize>> {
                $t::poll_read(self, cx, dst)
            }
        }
        impl<S: AsRawSource> AsyncWrite for $t<S> {
            fn poll_write(&mut self, cx: &mut Context<'_>, src: &[u8]) -> Poll<io::Result<usize>> {
                $t::poll_write(self, cx, src)
            }
            fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                $t::poll_flush(self, cx)
            }
            fn poll_shutdown(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                $t::poll_shutdown(self, cx)
            }
        }
    };
}
adapter_traits!(PollStream);
adapter_traits!(RingStream);

/// Default size of each [`BufStream`] buffer.
const BUF_DEFAULT: usize = 8 * 1024;

/// Buffered reading and writing over any [`AsyncRead`] + [`AsyncWrite`]
/// stream, with line reads for text protocols (SMTP, IMAP, POP3).
///
/// Writes collect in a buffer until it fills or [`flush`](Self::flush) is
/// called, so a pipelined batch of commands leaves in one send. Both
/// buffers are allocated once and reused.
#[derive(Debug)]
pub struct BufStream<S> {
    inner: S,
    rbuf: Vec<u8>,
    rpos: usize,
    wbuf: Vec<u8>,
    cap: usize,
}

impl<S: AsyncRead + AsyncWrite> BufStream<S> {
    /// Wrap `inner` with 8 KiB buffers.
    pub fn new(inner: S) -> Self {
        Self::with_capacity(BUF_DEFAULT, inner)
    }

    /// Wrap `inner` with buffers of `cap` bytes each (at least 64).
    pub fn with_capacity(cap: usize, inner: S) -> Self {
        let cap = cap.max(64);
        BufStream {
            inner,
            rbuf: Vec::with_capacity(cap),
            rpos: 0,
            wbuf: Vec::with_capacity(cap),
            cap,
        }
    }

    /// The wrapped stream.
    pub fn get_ref(&self) -> &S {
        &self.inner
    }

    /// The wrapped stream, mutably. Reading or writing it directly skips
    /// whatever is buffered here.
    pub fn get_mut(&mut self) -> &mut S {
        &mut self.inner
    }

    /// Unwrap, discarding buffered input and unflushed output.
    pub fn into_inner(self) -> S {
        self.inner
    }

    /// Bytes read from the stream but not consumed yet.
    pub fn buffer(&self) -> &[u8] {
        self.rbuf.get(self.rpos..).unwrap_or_default()
    }

    /// Poll until some input is buffered; returns it (empty at end of
    /// stream).
    pub fn poll_fill_buf(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<&[u8]>> {
        if self.rpos >= self.rbuf.len() {
            self.rbuf.clear();
            self.rpos = 0;
            self.rbuf.resize(self.cap, 0);
            let r = self.inner.poll_read(cx, &mut self.rbuf);
            let n = match r {
                Poll::Ready(Ok(n)) => n,
                Poll::Ready(Err(e)) => {
                    self.rbuf.clear();
                    return Poll::Ready(Err(e));
                }
                Poll::Pending => {
                    self.rbuf.clear();
                    return Poll::Pending;
                }
            };
            self.rbuf.truncate(n);
        }
        Poll::Ready(Ok(self.buffer()))
    }

    /// Mark `n` buffered bytes as used.
    pub fn consume(&mut self, n: usize) {
        self.rpos = usize::min(self.rpos + n, self.rbuf.len());
    }

    /// Append bytes up to and including `delim` to `out`. Returns how many
    /// were appended; 0 means end of stream. Fails with `InvalidData` if
    /// `limit` bytes pass without `delim`, so a peer cannot make the line
    /// grow without bound.
    pub async fn read_until(
        &mut self,
        delim: u8,
        out: &mut Vec<u8>,
        limit: usize,
    ) -> io::Result<usize> {
        let mut total = 0usize;
        loop {
            std::future::poll_fn(|cx| self.poll_fill_buf(cx).map(|r| r.map(|_| ()))).await?;
            let buf = self.buffer();
            if buf.is_empty() {
                return Ok(total);
            }
            let (take, done) = match buf.iter().position(|&c| c == delim) {
                Some(i) => (i + 1, true),
                None => (buf.len(), false),
            };
            if total + take > limit {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "line too long"));
            }
            out.extend_from_slice(buf.get(..take).unwrap_or_default());
            total += take;
            self.consume(take);
            if done {
                return Ok(total);
            }
        }
    }

    /// Append one line, including its `\n`, to `out`; see
    /// [`read_until`](Self::read_until).
    pub async fn read_line(&mut self, out: &mut Vec<u8>, limit: usize) -> io::Result<usize> {
        self.read_until(b'\n', out, limit).await
    }

    /// Read into `dst`, from the buffer first.
    pub async fn read(&mut self, dst: &mut [u8]) -> io::Result<usize> {
        std::future::poll_fn(|cx| AsyncRead::poll_read(self, cx, dst)).await
    }

    /// Fill all of `dst`; `UnexpectedEof` if the stream ends first.
    pub async fn read_exact(&mut self, mut dst: &mut [u8]) -> io::Result<()> {
        while !dst.is_empty() {
            let n = self.read(dst).await?;
            if n == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            dst = dst.get_mut(n..).unwrap_or_default();
        }
        Ok(())
    }

    /// Buffer all of `src`, sending full buffers as they fill.
    pub async fn write_all(&mut self, mut src: &[u8]) -> io::Result<()> {
        while !src.is_empty() {
            let n = std::future::poll_fn(|cx| AsyncWrite::poll_write(self, cx, src)).await?;
            if n == 0 {
                return Err(io::ErrorKind::WriteZero.into());
            }
            src = src.get(n..).unwrap_or_default();
        }
        Ok(())
    }

    /// Send everything buffered.
    pub async fn flush(&mut self) -> io::Result<()> {
        std::future::poll_fn(|cx| AsyncWrite::poll_flush(self, cx)).await
    }

    /// Flush and shut down the write half.
    pub async fn shutdown(&mut self) -> io::Result<()> {
        std::future::poll_fn(|cx| AsyncWrite::poll_shutdown(self, cx)).await
    }

    fn poll_drain(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let mut sent = 0;
        let r = loop {
            let Some(rest) = self.wbuf.get(sent..).filter(|r| !r.is_empty()) else {
                break Poll::Ready(Ok(()));
            };
            match self.inner.poll_write(cx, rest) {
                Poll::Ready(Ok(0)) => break Poll::Ready(Err(io::ErrorKind::WriteZero.into())),
                Poll::Ready(Ok(n)) => sent += n,
                Poll::Ready(Err(e)) => break Poll::Ready(Err(e)),
                Poll::Pending => break Poll::Pending,
            }
        };
        self.wbuf.drain(..sent);
        r
    }
}

impl<S: AsyncRead + AsyncWrite> AsyncRead for BufStream<S> {
    fn poll_read(&mut self, cx: &mut Context<'_>, dst: &mut [u8]) -> Poll<io::Result<usize>> {
        // A large read with nothing buffered skips the copy.
        if self.rpos >= self.rbuf.len() && dst.len() >= self.cap {
            return self.inner.poll_read(cx, dst);
        }
        let buf = ready!(self.poll_fill_buf(cx))?;
        let n = usize::min(buf.len(), dst.len());
        if let (Some(d), Some(s)) = (dst.get_mut(..n), buf.get(..n)) {
            d.copy_from_slice(s);
        }
        self.consume(n);
        Poll::Ready(Ok(n))
    }
}

impl<S: AsyncRead + AsyncWrite> AsyncWrite for BufStream<S> {
    fn poll_write(&mut self, cx: &mut Context<'_>, src: &[u8]) -> Poll<io::Result<usize>> {
        if self.wbuf.len() + src.len() > self.cap {
            ready!(self.poll_drain(cx))?;
        }
        if src.len() >= self.cap {
            return self.inner.poll_write(cx, src);
        }
        self.wbuf.extend_from_slice(src);
        Poll::Ready(Ok(src.len()))
    }

    fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        ready!(self.poll_drain(cx))?;
        self.inner.poll_flush(cx)
    }

    fn poll_shutdown(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        ready!(self.poll_flush(cx))?;
        self.inner.poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::net::{TcpListener, TcpStream};
    use crate::spawn;

    /// An idle connection does not keep the memory of a large reply, with
    /// the flush that waits for nothing (as hyper does) or without, and
    /// goes on working.
    #[test]
    fn ring_stream_frees_large_write_buffers_when_idle() {
        const BIG: usize = 1 << 20;
        let rt = crate::Builder::new().buffer_ring(64, 4096).build().unwrap();
        rt.block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let client = spawn(async move {
                let c = TcpStream::connect(addr).await.unwrap();
                let mut buf = Vec::with_capacity(64 * 1024);
                for _ in 0..3 {
                    c.write_all(b"go".to_vec()).await.0.unwrap();
                    let mut left = 2 * BIG;
                    while left > 0 {
                        buf.clear();
                        let (r, b) = c.read(buf).await;
                        left -= r.unwrap();
                        buf = b;
                    }
                    // Leave the server waiting for a while.
                    crate::time::sleep(std::time::Duration::from_millis(30)).await;
                }
            });
            let (s, _) = listener.accept().await.unwrap();
            let mut s = RingStream::new(s).unwrap();
            let body = vec![7u8; BIG];
            let mut req = [0u8; 8];
            let mut idle_capacity = Vec::new();
            loop {
                let n = std::future::poll_fn(|cx| {
                    let r = s.poll_read(cx, &mut req);
                    if r.is_pending() {
                        let sending = s.sending.as_ref().and_then(Op::data);
                        idle_capacity.push(
                            s.wbuf.capacity()
                                + s.spare.capacity()
                                + sending.map_or(0, Vec::capacity),
                        );
                    }
                    r
                })
                .await
                .unwrap();
                if n == 0 {
                    break;
                }
                assert!(
                    idle_capacity.last().is_none_or(|&c| c <= 2 * RING_KEEP),
                    "{idle_capacity:?}"
                );
                for _ in 0..2 {
                    std::future::poll_fn(|cx| s.poll_write(cx, &body))
                        .await
                        .unwrap();
                    std::future::poll_fn(|cx| s.poll_flush(cx)).await.unwrap();
                }
            }
            client.await.unwrap();
        });
    }

    /// A send that fails while only the read side is polled is still
    /// reported to the writer.
    #[test]
    fn ring_stream_reports_a_send_error_found_while_reading() {
        let rt = crate::Builder::new().buffer_ring(64, 4096).build().unwrap();
        rt.block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let c = spawn(async move { TcpStream::connect(addr).await.unwrap() });
            let (s, _) = listener.accept().await.unwrap();
            let c = c.await.unwrap();
            let mut s = RingStream::new(s).unwrap();
            if !s.lazy {
                return; // a flush waits for the send itself there
            }
            let body = vec![7u8; 32 << 20];
            std::future::poll_fn(|cx| s.poll_write(cx, &body))
                .await
                .unwrap();
            std::future::poll_fn(|cx| s.poll_flush(cx)).await.unwrap();
            let mut req = [0u8; 8];
            // Waiting for input asks for the send's result as well.
            std::future::poll_fn(|cx| {
                assert!(s.poll_read(cx, &mut req).is_pending());
                Poll::Ready(())
            })
            .await;
            // Closing with unread data resets the connection.
            drop(c);
            let _ = s.read(&mut req).await;
            assert!(s.write_all(b"x").await.is_err());
        });
    }
}
