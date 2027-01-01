use std::cell::Cell;
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, IntoRawFd, RawFd};
use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::buf::{IoBuf, IoBufMut};
use crate::driver::{Op, Slot};
use crate::runtime::count_messages;
use crate::sys::{self, uring::*, SockAddrBuf};
use crate::BufResult;

use super::datagram::{self, Tries};
use super::{writable, Fd};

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
        let fd = std::mem::replace(&mut self.fd.0, -1);
        crate::driver::forget_fd(fd);
        fd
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
        let fd = std::mem::replace(&mut self.fd.0, -1);
        crate::driver::forget_fd(fd);
        fd
    }
}

/// The socket leaves this core, and may be given to another one. It stays in
/// whatever blocking mode kinetio had it in.
impl From<UnixStream> for std::os::unix::net::UnixStream {
    fn from(s: UnixStream) -> Self {
        // SAFETY: the fd is open, and nothing else owns it now.
        unsafe { Self::from_raw_fd(s.into_raw_fd()) }
    }
}

impl From<std::os::unix::net::UnixStream> for UnixStream {
    fn from(s: std::os::unix::net::UnixStream) -> Self {
        UnixStream::from_fd(Fd(s.into_raw_fd()))
    }
}

/// The address of a Unix socket peer, as returned by
/// [`UnixDatagram::recv_from`]. Stored inline, so receiving one does not
/// allocate.
#[derive(Clone, Copy)]
pub struct UnixAddr {
    addr: SockAddrBuf,
    len: u32,
}

impl UnixAddr {
    /// The peer's socket path, or `None` if it is unbound.
    pub fn as_pathname(&self) -> Option<&Path> {
        self.addr.unix_path_ref(self.len)
    }

    /// Whether the peer has no address (an unbound socket).
    pub fn is_unnamed(&self) -> bool {
        self.as_pathname().is_none()
    }
}

impl std::fmt::Debug for UnixAddr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.as_pathname() {
            Some(p) => write!(f, "{p:?} (pathname)"),
            None => f.write_str("(unnamed)"),
        }
    }
}

/// A Unix datagram socket.
///
/// Message boundaries are kept, delivery is reliable and ordered, and the
/// kernel never splits a datagram. Buffers are passed by value and handed
/// back with the result, as with [`UdpSocket`](super::UdpSocket).
#[derive(Debug)]
pub struct UnixDatagram {
    fd: Fd,
    tries: Tries,
}

impl UnixDatagram {
    /// Bind a socket to the file at `path`. The file must not exist.
    pub fn bind(path: impl AsRef<Path>) -> io::Result<UnixDatagram> {
        let (addr, len) = SockAddrBuf::from_path(path.as_ref())?;
        let sock = UnixDatagram::unbound()?;
        sys::bind_raw(sock.fd.0, &addr, len)?;
        Ok(sock)
    }

    /// A socket with no address. It can send, and receive replies only from
    /// a peer it is connected to.
    pub fn unbound() -> io::Result<UnixDatagram> {
        let fd = sys::socket(sys::AF_UNIX, sys::SOCK_DGRAM)?;
        Ok(UnixDatagram::from_fd(fd))
    }

    /// A connected pair of sockets.
    pub fn pair() -> io::Result<(UnixDatagram, UnixDatagram)> {
        let (a, b) = sys::socketpair(sys::AF_UNIX, sys::SOCK_DGRAM)?;
        Ok((UnixDatagram::from_fd(a), UnixDatagram::from_fd(b)))
    }

    fn from_fd(fd: RawFd) -> UnixDatagram {
        UnixDatagram {
            fd: Fd(fd),
            tries: Tries::default(),
        }
    }

    /// Set the default destination for [`send`](Self::send) and only accept
    /// datagrams from the socket at `path`.
    pub fn connect(&self, path: impl AsRef<Path>) -> io::Result<()> {
        self.connect_to(&SockAddrBuf::from_path(path.as_ref())?)
    }

    fn connect_to(&self, (addr, len): &(SockAddrBuf, u32)) -> io::Result<()> {
        // SAFETY: `addr` is a valid `sockaddr_un` of `len` bytes that lives
        // for the whole call.
        let r = unsafe { sys::raw_connect(self.fd.0, addr.bytes.as_ptr(), *len) };
        if r < 0 {
            return Err(io::Error::from_raw_os_error(-r as i32));
        }
        Ok(())
    }

    /// Send the initialised part of `buf` as one datagram to the socket at
    /// `path`.
    pub async fn send_to<B: IoBuf>(&self, buf: B, path: impl AsRef<Path>) -> BufResult<usize, B> {
        match SockAddrBuf::from_path(path.as_ref()) {
            Ok(to) => self.send_msg(buf, Some(to)).await,
            Err(e) => (Err(e), buf),
        }
    }

    /// The driver must not wait for room with the datagram in its hands. With
    /// io_uring it would arrive empty (seen on Linux 6.18): the first attempt has
    /// used up the buffer when it finds that there is no room, and the next one
    /// goes on from there.
    async fn send_msg<B: IoBuf>(
        &self,
        mut buf: B,
        to: Option<(SockAddrBuf, u32)>,
    ) -> BufResult<usize, B> {
        let mut tries = 0;
        loop {
            let (op, _) = Op::submit_message(buf, true, |buf, slot| {
                send_request(self.fd.0, buf, slot, to.as_ref())
            });
            let c;
            (c, buf) = op.await;
            match c.result() {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                Err(e) => return (Err(e), buf),
                Ok(n) => {
                    count_messages(1);
                    return (Ok(n as usize), buf);
                }
            }
            if tries >= 2 {
                // Others take the room each time, or nothing tells when there is some.
                crate::time::sleep(Duration::from_millis(1)).await;
            }
            tries += 1;
            if let Err(e) = self.room(to.as_ref()).await {
                return (Err(e), buf);
            }
        }
    }

    /// Wait until there may be room for a datagram to this address, or else to the
    /// peer.
    async fn room(&self, to: Option<&(SockAddrBuf, u32)>) -> io::Result<()> {
        let Some(to) = to else {
            return writable(self.fd.0).await;
        };
        // That only tells about the peer and what this socket has sent so far.
        if sys::sockname_raw(true, self.fd.0).is_err() {
            writable(self.fd.0).await?;
        }
        // Another one with this address as its peer tells about the rest. If there
        // can be none, the next attempt fails for the same reason or is made later.
        match UnixDatagram::unbound() {
            Ok(other) if other.connect_to(to).is_ok() => writable(other.fd.0).await,
            _ => Ok(()),
        }
    }

    /// Receive one datagram into the uninitialised tail of `buf`. Returns
    /// its length and sender. A datagram longer than the room left is cut.
    pub async fn recv_from<B: IoBufMut>(&self, buf: B) -> BufResult<(usize, UnixAddr), B> {
        let fd = self.fd.0;
        let op = self.tries.receive(|tried| {
            Op::submit_message(buf, tried, |buf, slot| {
                let init = buf.bytes_init();
                let sc = slot.scratch();
                // SAFETY: as in `send_to`; the iovec covers only the buffer's
                // uninitialised tail, which `bytes_total` bounds.
                unsafe {
                    *sc.iov.get() = sys::iovec {
                        iov_base: buf.stable_mut_ptr().add(init),
                        iov_len: buf.bytes_total() - init,
                    };
                    let msg = &mut *sc.msg.get();
                    *msg = sys::msghdr::zeroed();
                    msg.msg_name = sc.addr.get() as *mut u8;
                    msg.msg_namelen = std::mem::size_of::<SockAddrBuf>() as u32;
                    msg.msg_iov = sc.iov.get();
                    msg.msg_iovlen = 1;
                }
                let mut sqe = io_uring_sqe::new(IORING_OP_RECVMSG, fd);
                sqe.addr = sc.msg.get() as u64;
                sqe.len = 1;
                sqe
            })
        });
        let scratch = op.scratch_ptr();
        let (c, mut buf) = op.await;
        match c.result() {
            Ok(n) => {
                count_messages(1);
                // SAFETY: the slot is not reused until this task submits
                // again, and the kernel finished writing it with the CQE.
                let from = unsafe {
                    let sc = &*scratch;
                    UnixAddr {
                        addr: *sc.addr.get(),
                        len: (*sc.msg.get()).msg_namelen,
                    }
                };
                let init = buf.bytes_init();
                // SAFETY: the kernel wrote `n` bytes after `init`.
                unsafe { buf.set_init(init + n as usize) };
                (Ok((n as usize, from)), buf)
            }
            Err(e) => (Err(e), buf),
        }
    }

    /// Send to the connected peer.
    pub async fn send<B: IoBuf>(&self, buf: B) -> BufResult<usize, B> {
        self.send_msg(buf, None).await
    }

    /// Receive one datagram from the connected peer.
    pub async fn recv<B: IoBufMut>(&self, buf: B) -> BufResult<usize, B> {
        datagram::recv(self.fd.0, &self.tries, buf).await
    }

    /// Shut down the read half, the write half, or both.
    pub fn shutdown(&self, how: std::net::Shutdown) -> io::Result<()> {
        super::stream::shutdown(self.fd.0, how)
    }

    /// The path this socket is bound to.
    pub fn local_path(&self) -> io::Result<Option<PathBuf>> {
        let (a, len) = sys::sockname_raw(false, self.fd.0)?;
        Ok(a.unix_path(len))
    }

    /// The path of the connected peer, if it is bound to one.
    pub fn peer_path(&self) -> io::Result<Option<PathBuf>> {
        let (a, len) = sys::sockname_raw(true, self.fd.0)?;
        Ok(a.unix_path(len))
    }
}

/// A request to send the initialised part of `buf` as one datagram, to the peer of
/// `fd` or to an address, that fails if there is no room.
fn send_request<B: IoBuf>(
    fd: i32,
    buf: &B,
    slot: &mut Slot,
    to: Option<&(SockAddrBuf, u32)>,
) -> io_uring_sqe {
    let (data, len) = (buf.stable_ptr(), buf.bytes_init());
    let mut sqe = io_uring_sqe::new(IORING_OP_SEND, fd);
    sqe.addr = data as u64;
    sqe.len = len.min(u32::MAX as usize) as u32;
    sqe.op_flags = sys::MSG_NOSIGNAL | sys::MSG_DONTWAIT;
    let Some((addr, addr_len)) = to else {
        return sqe;
    };
    let sc = slot.scratch();
    // SAFETY: the slot's scratch space is ours until this op
    // completes, and it outlives the request, as does `buf`.
    unsafe {
        *sc.addr.get() = *addr;
        *sc.iov.get() = sys::iovec {
            iov_base: data as *mut u8,
            iov_len: len,
        };
        let msg = &mut *sc.msg.get();
        *msg = sys::msghdr::zeroed();
        msg.msg_name = sc.addr.get() as *mut u8;
        msg.msg_namelen = *addr_len;
        msg.msg_iov = sc.iov.get();
        msg.msg_iovlen = 1;
    }
    sqe.opcode = IORING_OP_SENDMSG;
    sqe.addr = sc.msg.get() as u64;
    sqe.len = 1;
    sqe
}

impl AsRawFd for UnixDatagram {
    fn as_raw_fd(&self) -> RawFd {
        self.fd.0
    }
}

impl FromRawFd for UnixDatagram {
    unsafe fn from_raw_fd(fd: RawFd) -> Self {
        UnixDatagram::from_fd(fd)
    }
}

impl IntoRawFd for UnixDatagram {
    fn into_raw_fd(mut self) -> RawFd {
        let fd = std::mem::replace(&mut self.fd.0, -1);
        crate::driver::forget_fd(fd);
        fd
    }
}

impl From<std::os::unix::net::UnixDatagram> for UnixDatagram {
    fn from(s: std::os::unix::net::UnixDatagram) -> Self {
        UnixDatagram::from_fd(s.into_raw_fd())
    }
}
