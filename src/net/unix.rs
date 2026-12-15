use std::cell::Cell;
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, IntoRawFd, RawFd};
use std::path::{Path, PathBuf};

use crate::buf::{IoBuf, IoBufMut};
use crate::driver::Op;
use crate::sys::{self, uring::*, SockAddrBuf};
use crate::BufResult;

use super::Fd;

/// A Unix domain socket listener.
#[derive(Debug)]
pub struct UnixListener {
    fd: Fd,
}

impl UnixListener {
    /// Bind to the socket file at `path` and listen. The file must not exist.
    pub fn bind(path: impl AsRef<Path>) -> io::Result<UnixListener> {
        let (addr, len) = SockAddrBuf::from_path(path.as_ref())?;
        let fd = Fd(sys::socket(sys::AF_UNIX, sys::SOCK_STREAM)?);
        sys::bind_raw(fd.0, &addr, len)?;
        sys::listen(fd.0, 4096)?;
        Ok(UnixListener { fd })
    }

    /// Accept a connection.
    pub async fn accept(&self) -> io::Result<UnixStream> {
        let fd = self.fd.0;
        let op = Op::submit((), |_, slot| {
            slot.result_is_fd = true;
            let mut sqe = io_uring_sqe::new(IORING_OP_ACCEPT, fd);
            sqe.op_flags = sys::SOCK_CLOEXEC as u32;
            sqe
        });
        let (c, ()) = op.await;
        Ok(UnixStream::from_fd(Fd(c.result()? as i32)))
    }

    /// The path this listener is bound to.
    pub fn local_path(&self) -> io::Result<Option<PathBuf>> {
        let (a, len) = sys::sockname_raw(false, self.fd.0)?;
        Ok(a.unix_path(len))
    }
}

impl AsRawFd for UnixListener {
    fn as_raw_fd(&self) -> RawFd {
        self.fd.0
    }
}

impl FromRawFd for UnixListener {
    unsafe fn from_raw_fd(fd: RawFd) -> Self {
        UnixListener { fd: Fd(fd) }
    }
}

impl IntoRawFd for UnixListener {
    fn into_raw_fd(mut self) -> RawFd {
        std::mem::replace(&mut self.fd.0, -1)
    }
}

impl From<std::os::unix::net::UnixListener> for UnixListener {
    fn from(l: std::os::unix::net::UnixListener) -> Self {
        UnixListener {
            fd: Fd(l.into_raw_fd()),
        }
    }
}

/// A Unix domain stream connection.
#[derive(Debug)]
pub struct UnixStream {
    fd: Fd,
    drained: Cell<bool>,
}

impl UnixStream {
    fn from_fd(fd: Fd) -> UnixStream {
        UnixStream {
            fd,
            drained: Cell::new(false),
        }
    }

    /// Connect to the socket file at `path`.
    pub async fn connect(path: impl AsRef<Path>) -> io::Result<UnixStream> {
        let (addr, len) = SockAddrBuf::from_path(path.as_ref())?;
        let stream = UnixStream::from_fd(Fd(sys::socket(sys::AF_UNIX, sys::SOCK_STREAM)?));
        let fd = stream.fd.0;
        let op = Op::submit((), |_, slot| {
            let a = slot.scratch().addr.get();
            // SAFETY: the scratch cell belongs to this op's slot, which nothing else uses until
            // the op completes.
            unsafe { *a = addr };
            let mut sqe = io_uring_sqe::new(IORING_OP_CONNECT, fd);
            sqe.addr = a as u64;
            sqe.off = len as u64;
            sqe
        });
        let (c, ()) = op.await;
        c.result()?;
        Ok(stream)
    }

    /// A connected pair of sockets.
    pub fn pair() -> io::Result<(UnixStream, UnixStream)> {
        let (a, b) = sys::socketpair(sys::AF_UNIX, sys::SOCK_STREAM)?;
        Ok((UnixStream::from_fd(Fd(a)), UnixStream::from_fd(Fd(b))))
    }

    /// Read into the uninitialised tail of `buf`. 0 means end of stream.
    pub async fn read<B: IoBufMut>(&self, buf: B) -> BufResult<usize, B> {
        super::stream::read(self.fd.0, &self.drained, buf).await
    }

    /// Write the initialised part of `buf` once.
    pub async fn write<B: IoBuf>(&self, buf: B) -> BufResult<usize, B> {
        super::stream::write_at(self.fd.0, buf, 0).await
    }

    /// Write all of the initialised part of `buf`.
    pub async fn write_all<B: IoBuf>(&self, buf: B) -> BufResult<(), B> {
        super::stream::write_all(self.fd.0, buf).await
    }

    /// Shut down the read half, the write half, or both.
    pub fn shutdown(&self, how: std::net::Shutdown) -> io::Result<()> {
        super::stream::shutdown(self.fd.0, how)
    }

    /// The path of the peer's socket, if it is bound to one.
    pub fn peer_path(&self) -> io::Result<Option<PathBuf>> {
        let (a, len) = sys::sockname_raw(true, self.fd.0)?;
        Ok(a.unix_path(len))
    }
}

impl AsRawFd for UnixStream {
    fn as_raw_fd(&self) -> RawFd {
        self.fd.0
    }
}

impl FromRawFd for UnixStream {
    unsafe fn from_raw_fd(fd: RawFd) -> Self {
        UnixStream::from_fd(Fd(fd))
    }
}

impl IntoRawFd for UnixStream {
    fn into_raw_fd(mut self) -> RawFd {
        std::mem::replace(&mut self.fd.0, -1)
    }
}

impl From<std::os::unix::net::UnixStream> for UnixStream {
    fn from(s: std::os::unix::net::UnixStream) -> Self {
        UnixStream::from_fd(Fd(s.into_raw_fd()))
    }
}
