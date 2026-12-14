use std::cell::Cell;
use std::io;
use std::net::{SocketAddr, ToSocketAddrs};
use std::os::fd::{AsRawFd, FromRawFd, IntoRawFd, RawFd};

use crate::buf::{IoBuf, IoBufMut};
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use crate::buf_ring::{BufPool, Lent, RingBuf, BGID};
use crate::driver::{close_fd, MultiOp, Op};
use crate::sys::{self, uring::*, SockAddrBuf};
use crate::BufResult;

/// An owned socket fd, closed through the ring when dropped.
struct Fd(i32);

impl Drop for Fd {
    fn drop(&mut self) {
        if self.0 >= 0 {
            close_fd(self.0);
        }
    }
}

fn new_socket(addr: &SocketAddr) -> io::Result<Fd> {
    let family = if addr.is_ipv4() {
        sys::AF_INET
    } else {
        sys::AF_INET6
    };
    Ok(Fd(sys::socket(family, sys::SOCK_STREAM)?))
}

/// A TCP listening socket.
pub struct TcpListener {
    fd: Fd,
}

impl TcpListener {
    /// Bind to `addr` and listen.
    pub fn bind(addr: impl ToSocketAddrs) -> io::Result<TcpListener> {
        Self::bind_with(addr, false)
    }

    /// Bind with `SO_REUSEPORT`, so every core can own a listener on the same
    /// port and the kernel spreads connections between them. This is the
    /// thread-per-core way to accept: no shared accept queue, no locks.
    pub fn bind_reuseport(addr: impl ToSocketAddrs) -> io::Result<TcpListener> {
        Self::bind_with(addr, true)
    }

    fn bind_with(addr: impl ToSocketAddrs, reuseport: bool) -> io::Result<TcpListener> {
        let addr = super::first_addr(addr)?;
        let fd = new_socket(&addr)?;
        sys::setsockopt_int(fd.0, sys::SOL_SOCKET, sys::SO_REUSEADDR, 1)?;
        if reuseport {
            sys::setsockopt_int(fd.0, sys::SOL_SOCKET, sys::SO_REUSEPORT, 1)?;
        }
        sys::bind(fd.0, &addr)?;
        sys::listen(fd.0, 4096)?;
        Ok(TcpListener { fd })
    }

    /// Accept a connection.
    pub async fn accept(&self) -> io::Result<(TcpStream, SocketAddr)> {
        let fd = self.fd.0;
        let op = Op::submit((), |_, slot| {
            let scratch = slot.scratch();
            unsafe { *scratch.addrlen.get() = std::mem::size_of::<SockAddrBuf>() as u32 };
            let (addr, addrlen) = (scratch.addr.get(), scratch.addrlen.get());
            slot.result_is_fd = true;
            let mut sqe = io_uring_sqe::new(IORING_OP_ACCEPT, fd);
            sqe.addr = addr as u64;
            sqe.off = addrlen as u64;
            sqe.op_flags = sys::SOCK_CLOEXEC as u32;
            sqe
        });
        let idx_addr = AddrReader::new(&op);
        let (c, ()) = op.await;
        let new_fd = c.result()? as i32;
        let stream = TcpStream::from_fd(Fd(new_fd));
        let peer = idx_addr.read().or_else(|_| stream.peer_addr())?;
        Ok((stream, peer))
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        sys::getsockname(self.fd.0)
    }
}

/// Reads the peer address an accept wrote into its slot's scratch space.
///
/// The slot is freed when the op completes, but its scratch memory is only
/// overwritten by a later submission, and nothing else runs on this core
/// between the completion and this read.
struct AddrReader {
    addr: *const SockAddrBuf,
}

impl AddrReader {
    fn new<T>(op: &Op<T>) -> AddrReader {
        AddrReader {
            addr: op.scratch_addr(),
        }
    }

    fn read(&self) -> io::Result<SocketAddr> {
        unsafe { (*self.addr).to_std() }
    }
}

impl AsRawFd for TcpListener {
    fn as_raw_fd(&self) -> RawFd {
        self.fd.0
    }
}

impl IntoRawFd for TcpListener {
    fn into_raw_fd(mut self) -> RawFd {
        std::mem::replace(&mut self.fd.0, -1)
    }
}

impl FromRawFd for TcpListener {
    unsafe fn from_raw_fd(fd: RawFd) -> Self {
        TcpListener { fd: Fd(fd) }
    }
}

impl From<std::net::TcpListener> for TcpListener {
    fn from(l: std::net::TcpListener) -> Self {
        TcpListener {
            fd: Fd(l.into_raw_fd()),
        }
    }
}

/// A TCP connection.
///
/// Reads and writes take buffers by value and return them with the result,
/// because io_uring owns the memory until the operation completes.
pub struct TcpStream {
    fd: Fd,
    /// The last read left the socket empty, so the next one will most
    /// likely have to wait: ask io_uring to arm its poll first instead of
    /// trying a receive that fails.
    drained: Cell<bool>,
}

impl TcpStream {
    fn from_fd(fd: Fd) -> TcpStream {
        TcpStream {
            fd,
            drained: Cell::new(false),
        }
    }

    /// Open a connection to `addr`.
    pub async fn connect(addr: impl ToSocketAddrs) -> io::Result<TcpStream> {
        let addr = super::first_addr(addr)?;
        let stream = TcpStream::from_fd(new_socket(&addr)?);
        let fd = stream.fd.0;
        let op = Op::submit((), |_, slot| {
            let (buf, len) = SockAddrBuf::from_std(&addr);
            let addr = slot.scratch().addr.get();
            unsafe { *addr = buf };
            let mut sqe = io_uring_sqe::new(IORING_OP_CONNECT, fd);
            sqe.addr = addr as u64;
            sqe.off = len as u64;
            sqe
        });
        let (c, ()) = op.await;
        c.result()?;
        Ok(stream)
    }

    /// Read into the uninitialised tail of `buf` (for a `Vec`, from `len()` up
    /// to `capacity()`). Returns the bytes read; 0 means end of stream.
    pub async fn read<B: IoBufMut>(&self, buf: B) -> BufResult<usize, B> {
        let fd = self.fd.0;
        let poll_first = if self.drained.get() {
            IORING_RECVSEND_POLL_FIRST
        } else {
            0
        };
        let mut want = 0usize;
        let op = Op::submit(buf, |buf, _| {
            let init = buf.bytes_init();
            let ptr = unsafe { buf.stable_mut_ptr().add(init) };
            let len = (buf.bytes_total() - init).min(u32::MAX as usize) as u32;
            want = len as usize;
            match buf.fixed_index() {
                Some(index) => {
                    let mut sqe = io_uring_sqe::new(IORING_OP_READ_FIXED, fd);
                    sqe.addr = ptr as u64;
                    sqe.len = len;
                    sqe.buf_index = index;
                    sqe
                }
                None => {
                    let mut sqe = io_uring_sqe::new(IORING_OP_RECV, fd);
                    sqe.addr = ptr as u64;
                    sqe.len = len;
                    sqe.ioprio = poll_first;
                    sqe
                }
            }
        });
        let (c, mut buf) = op.await;
        match c.result() {
            Ok(n) => {
                // A short read means the socket is (very likely) empty now.
                self.drained.set((n as usize) < want);
                let init = buf.bytes_init();
                unsafe { buf.set_init(init + n as usize) };
                (Ok(n as usize), buf)
            }
            Err(e) => (Err(e), buf),
        }
    }

    /// Write the initialised part of `buf` once. Returns the bytes written,
    /// which may be fewer than offered.
    pub async fn write<B: IoBuf>(&self, buf: B) -> BufResult<usize, B> {
        self.write_at(buf, 0).await
    }

    async fn write_at<B: IoBuf>(&self, buf: B, offset: usize) -> BufResult<usize, B> {
        let fd = self.fd.0;
        let op = Op::submit(buf, |buf, _| {
            let ptr = unsafe { buf.stable_ptr().add(offset) };
            let len = (buf.bytes_init() - offset).min(u32::MAX as usize) as u32;
            match buf.fixed_index() {
                Some(index) => {
                    let mut sqe = io_uring_sqe::new(IORING_OP_WRITE_FIXED, fd);
                    sqe.addr = ptr as u64;
                    sqe.len = len;
                    sqe.buf_index = index;
                    sqe
                }
                None => {
                    let mut sqe = io_uring_sqe::new(IORING_OP_SEND, fd);
                    sqe.addr = ptr as u64;
                    sqe.len = len;
                    sqe.op_flags = sys::MSG_NOSIGNAL;
                    sqe
                }
            }
        });
        let (c, buf) = op.await;
        (c.result().map(|n| n as usize), buf)
    }

    /// Write all of the initialised part of `buf`.
    pub async fn write_all<B: IoBuf>(&self, mut buf: B) -> BufResult<(), B> {
        let total = buf.bytes_init();
        let mut done = 0;
        while done < total {
            let (r, b) = self.write_at(buf, done).await;
            buf = b;
            match r {
                Ok(0) => return (Err(io::ErrorKind::WriteZero.into()), buf),
                Ok(n) => done += n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return (Err(e), buf),
            }
        }
        (Ok(()), buf)
    }

    /// Disable Nagle's algorithm.
    pub fn set_nodelay(&self, nodelay: bool) -> io::Result<()> {
        sys::setsockopt_int(
            self.fd.0,
            sys::IPPROTO_TCP,
            sys::TCP_NODELAY,
            nodelay as i32,
        )
    }

    pub fn nodelay(&self) -> io::Result<bool> {
        Ok(sys::getsockopt_int(self.fd.0, sys::IPPROTO_TCP, sys::TCP_NODELAY)? != 0)
    }

    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        sys::getpeername(self.fd.0)
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        sys::getsockname(self.fd.0)
    }
}

impl AsRawFd for TcpStream {
    fn as_raw_fd(&self) -> RawFd {
        self.fd.0
    }
}

impl FromRawFd for TcpStream {
    unsafe fn from_raw_fd(fd: RawFd) -> Self {
        TcpStream::from_fd(Fd(fd))
    }
}

impl IntoRawFd for TcpStream {
    fn into_raw_fd(mut self) -> RawFd {
        std::mem::replace(&mut self.fd.0, -1)
    }
}

impl From<std::net::TcpStream> for TcpStream {
    fn from(s: std::net::TcpStream) -> Self {
        TcpStream::from_fd(Fd(s.into_raw_fd()))
    }
}

// ---------------------------------------------------------------------------
// Multishot accept and receive
// ---------------------------------------------------------------------------

impl TcpListener {
    /// A stream of accepted connections. With io_uring it is one multishot
    /// accept that stays armed (Linux 5.19+), so a busy listener costs no
    /// submission per connection; elsewhere it falls back to [`accept`].
    ///
    /// [`accept`]: TcpListener::accept
    pub fn incoming(&self) -> Incoming<'_> {
        Incoming {
            listener: self,
            op: None,
            multishot: crate::runtime::with_driver(|d| d.is_uring()),
            delivered: 0,
        }
    }
}

/// Connections accepted by [`TcpListener::incoming`].
pub struct Incoming<'a> {
    listener: &'a TcpListener,
    op: Option<MultiOp>,
    multishot: bool,
    delivered: u64,
}

impl Incoming<'_> {
    /// The next accepted connection.
    pub async fn next(&mut self) -> io::Result<TcpStream> {
        loop {
            if !self.multishot {
                return self.listener.accept().await.map(|(s, _)| s);
            }
            if self.op.is_none() {
                let fd = self.listener.fd.0;
                self.op = Some(MultiOp::submit(true, |_| {
                    let mut sqe = io_uring_sqe::new(IORING_OP_ACCEPT, fd);
                    sqe.op_flags = sys::SOCK_CLOEXEC as u32;
                    sqe.ioprio = IORING_ACCEPT_MULTISHOT;
                    sqe
                }));
            }
            let op = self.op.as_mut().unwrap();
            match std::future::poll_fn(|cx| op.poll_next(cx)).await {
                // The request ended (after an error, or a kernel limit):
                // arm a new one.
                None => self.op = None,
                Some((res, _, _)) if res >= 0 => {
                    self.delivered += 1;
                    return Ok(TcpStream::from_fd(Fd(res)));
                }
                Some((res, _, _)) => {
                    if res == -sys::EINVAL && self.delivered == 0 {
                        // Kernel without multishot accept.
                        self.multishot = false;
                        self.op = None;
                        continue;
                    }
                    return Err(io::Error::from_raw_os_error(-res));
                }
            }
        }
    }
}

impl TcpStream {
    /// A stream of received data in buffers from the core's shared pool
    /// (see [`Builder::buffer_ring`](crate::Builder::buffer_ring)), so a
    /// connection holds no buffer while it waits.
    ///
    /// With io_uring and a registered buffer ring this is one multishot
    /// receive that stays armed (Linux 6.0+); the kernel picks a free
    /// buffer as data arrives. Otherwise each [`RecvStream::next`] borrows a
    /// buffer from the pool only for the receive itself.
    ///
    /// When every buffer of the pool is in use, receivers wait for one to
    /// be dropped (the data stays in the socket meanwhile), so a task that
    /// holds on to all of the pool's buffers and then waits for more data
    /// waits forever. Size the pool for the buffers held at once, not for
    /// the number of connections.
    ///
    /// Fails if the runtime was built without a buffer pool.
    pub fn recv_stream(&self) -> io::Result<RecvStream<'_>> {
        let pool = crate::runtime::with_driver(|d| d.pool().cloned()).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::Unsupported,
                "no buffer pool: build the runtime with Builder::buffer_ring",
            )
        })?;
        Ok(RecvStream {
            stream: self,
            uring: crate::runtime::with_driver(|d| d.is_uring()),
            multishot: pool.kernel_mode(),
            pool,
            op: None,
            user_op: None,
            delivered: 0,
            eof: false,
        })
    }
}

/// Data received by [`TcpStream::recv_stream`].
pub struct RecvStream<'a> {
    stream: &'a TcpStream,
    pool: Rc<BufPool>,
    op: Option<MultiOp>,
    user_op: Option<Op<Lent>>,
    multishot: bool,
    uring: bool,
    delivered: u64,
    eof: bool,
}

impl RecvStream<'_> {
    /// The next chunk of data, `None` at end of stream.
    pub async fn next(&mut self) -> Option<io::Result<RingBuf>> {
        std::future::poll_fn(|cx| self.poll_next(cx)).await
    }

    /// Poll for the next chunk of data; `None` at end of stream.
    pub fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<io::Result<RingBuf>>> {
        let fd = self.stream.fd.0;
        loop {
            if self.eof {
                return Poll::Ready(None);
            }
            // The epoll backend emulates buffer selection; only io_uring
            // without a registered ring has to lend a buffer per receive.
            if !self.pool.kernel_mode() && self.uring {
                return self.poll_user(cx, fd);
            }
            if self.op.is_none() {
                let multishot = self.multishot;
                self.op = Some(MultiOp::submit(false, |_| {
                    let mut sqe = io_uring_sqe::new(IORING_OP_RECV, fd);
                    sqe.flags = IOSQE_BUFFER_SELECT;
                    sqe.buf_index = BGID;
                    sqe.ioprio = if multishot { IORING_RECV_MULTISHOT } else { 0 };
                    sqe
                }));
                self.delivered = 0;
            }
            let item = match self.op.as_mut().unwrap().poll_next(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(item) => item,
            };
            match item {
                None => self.op = None,
                Some((res, flags, placed)) if res > 0 && flags & IORING_CQE_F_BUFFER != 0 => {
                    let bid = (flags >> IORING_CQE_BUFFER_SHIFT) as u16;
                    let more = flags & IORING_CQE_F_BUF_MORE != 0;
                    let off = self.pool.consume(bid, res as u32, more, placed);
                    self.delivered += 1;
                    return Poll::Ready(Some(Ok(RingBuf::new(
                        self.pool.clone(),
                        bid,
                        off,
                        res as u32,
                    ))));
                }
                Some((res, flags, placed)) if res >= 0 => {
                    if flags & IORING_CQE_F_BUFFER != 0 {
                        let bid = (flags >> IORING_CQE_BUFFER_SHIFT) as u16;
                        let more = flags & IORING_CQE_F_BUF_MORE != 0;
                        self.pool.consume(bid, 0, more, placed);
                        self.pool.release(bid);
                    }
                    self.eof = true;
                    return Poll::Ready(None);
                }
                Some((res, _, _)) => {
                    let err = -res;
                    if err == sys::EINVAL && self.multishot && self.delivered == 0 {
                        // Kernel without multishot receive: one at a time.
                        self.multishot = false;
                        continue;
                    }
                    if err == sys::ENOBUFS {
                        // The pool ran dry. That is backpressure, not an
                        // error: re-arm once a buffer comes back. The data
                        // waits in the socket meanwhile.
                        self.op = None;
                        self.pool.wait_for_buffer(cx.waker());
                        return Poll::Pending;
                    }
                    return Poll::Ready(Some(Err(io::Error::from_raw_os_error(err))));
                }
            }
        }
    }

    fn poll_user(&mut self, cx: &mut Context<'_>, fd: i32) -> Poll<Option<io::Result<RingBuf>>> {
        if self.user_op.is_none() {
            let Some(bid) = self.pool.take() else {
                self.pool.wait_for_buffer(cx.waker());
                return Poll::Pending;
            };
            let lent = Lent {
                pool: self.pool.clone(),
                bid,
            };
            let ptr = self.pool.ptr(bid);
            let len = self.pool.buf_size() as u32;
            self.user_op = Some(Op::submit(lent, |_, _| {
                let mut sqe = io_uring_sqe::new(IORING_OP_RECV, fd);
                sqe.addr = ptr as u64;
                sqe.len = len;
                sqe
            }));
        }
        let (c, mut lent) = match Pin::new(self.user_op.as_mut().unwrap()).poll(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(r) => r,
        };
        self.user_op = None;
        match c.result() {
            Ok(0) => {
                self.eof = true;
                Poll::Ready(None)
            }
            Ok(n) => {
                let bid = std::mem::replace(&mut lent.bid, u16::MAX);
                let off = self.pool.consume(bid, n, false, 0);
                Poll::Ready(Some(Ok(RingBuf::new(self.pool.clone(), bid, off, n))))
            }
            Err(e) => Poll::Ready(Some(Err(e))),
        }
    }
}
