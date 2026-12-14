use std::cell::Cell;
use std::io;
use std::net::{SocketAddr, ToSocketAddrs};
use std::os::fd::{AsRawFd, FromRawFd, IntoRawFd, RawFd};

use crate::buf::{IoBuf, IoBufMut};
use crate::driver::{close_fd, Op};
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
            unsafe { *slot.addrlen.get() = std::mem::size_of::<SockAddrBuf>() as u32 };
            slot.result_is_fd = true;
            let mut sqe = io_uring_sqe::new(IORING_OP_ACCEPT, fd);
            sqe.addr = slot.addr.get() as u64;
            sqe.off = slot.addrlen.get() as u64;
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
            unsafe { *slot.addr.get() = buf };
            let mut sqe = io_uring_sqe::new(IORING_OP_CONNECT, fd);
            sqe.addr = slot.addr.get() as u64;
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
