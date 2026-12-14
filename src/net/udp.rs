use std::io;
use std::net::{SocketAddr, ToSocketAddrs};
use std::os::fd::{AsRawFd, FromRawFd, IntoRawFd, RawFd};

use crate::buf::{IoBuf, IoBufMut};
use crate::driver::{close_fd, Op};
use crate::sys::{self, uring::*, SockAddrBuf};
use crate::BufResult;

/// A UDP socket.
///
/// Like [`TcpStream`](super::TcpStream), sends and receives take buffers by
/// value and hand them back with the result. A receive fills the
/// uninitialised tail of the buffer with one datagram.
pub struct UdpSocket {
    fd: i32,
}

impl Drop for UdpSocket {
    fn drop(&mut self) {
        if self.fd >= 0 {
            close_fd(self.fd);
        }
    }
}

impl UdpSocket {
    /// Bind a socket to `addr`.
    pub fn bind(addr: impl ToSocketAddrs) -> io::Result<UdpSocket> {
        let addr = super::first_addr(addr)?;
        let family = if addr.is_ipv4() {
            sys::AF_INET
        } else {
            sys::AF_INET6
        };
        let sock = UdpSocket {
            fd: sys::socket(family, sys::SOCK_DGRAM)?,
        };
        sys::bind(sock.fd, &addr)?;
        Ok(sock)
    }

    /// Set the default destination for [`send`](Self::send) and only accept
    /// datagrams from `addr`. UDP has no handshake, so this returns at once.
    pub fn connect(&self, addr: impl ToSocketAddrs) -> io::Result<()> {
        let addr = super::first_addr(addr)?;
        let (buf, len) = SockAddrBuf::from_std(&addr);
        let r = unsafe { sys::raw_connect(self.fd, buf.bytes.as_ptr(), len) };
        if r < 0 {
            return Err(io::Error::from_raw_os_error(-r as i32));
        }
        Ok(())
    }

    /// Send the initialised part of `buf` as one datagram to `target`.
    pub async fn send_to<B: IoBuf>(
        &self,
        buf: B,
        target: impl ToSocketAddrs,
    ) -> BufResult<usize, B> {
        let target = match super::first_addr(target) {
            Ok(a) => a,
            Err(e) => return (Err(e), buf),
        };
        let fd = self.fd;
        let op = Op::submit(buf, |buf, slot| {
            let (addr, len) = SockAddrBuf::from_std(&target);
            let sc = slot.scratch();
            unsafe {
                *sc.addr.get() = addr;
                *sc.iov.get() = sys::iovec {
                    iov_base: buf.stable_ptr() as *mut u8,
                    iov_len: buf.bytes_init(),
                };
                let msg = &mut *sc.msg.get();
                *msg = sys::msghdr::zeroed();
                msg.msg_name = sc.addr.get() as *mut u8;
                msg.msg_namelen = len;
                msg.msg_iov = sc.iov.get();
                msg.msg_iovlen = 1;
            }
            let mut sqe = io_uring_sqe::new(IORING_OP_SENDMSG, fd);
            sqe.addr = sc.msg.get() as u64;
            sqe.len = 1;
            sqe.op_flags = sys::MSG_NOSIGNAL;
            sqe
        });
        let (c, buf) = op.await;
        (c.result().map(|n| n as usize), buf)
    }

    /// Receive one datagram into the uninitialised tail of `buf`. Returns
    /// its length and sender. A datagram longer than the room left is cut.
    pub async fn recv_from<B: IoBufMut>(&self, buf: B) -> BufResult<(usize, SocketAddr), B> {
        let fd = self.fd;
        let op = Op::submit(buf, |buf, slot| {
            let init = buf.bytes_init();
            let sc = slot.scratch();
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
        });
        let scratch = op.scratch_ptr();
        let (c, mut buf) = op.await;
        match c.result() {
            Ok(n) => {
                // Read before anything else can submit on this core.
                let from = unsafe { (*(*scratch).addr.get()).to_std() };
                let init = buf.bytes_init();
                unsafe { buf.set_init(init + n as usize) };
                match from {
                    Ok(a) => (Ok((n as usize, a)), buf),
                    Err(e) => (Err(e), buf),
                }
            }
            Err(e) => (Err(e), buf),
        }
    }

    /// Send to the connected peer.
    pub async fn send<B: IoBuf>(&self, buf: B) -> BufResult<usize, B> {
        let fd = self.fd;
        let op = Op::submit(buf, |buf, _| {
            let mut sqe = io_uring_sqe::new(IORING_OP_SEND, fd);
            sqe.addr = buf.stable_ptr() as u64;
            sqe.len = buf.bytes_init().min(u32::MAX as usize) as u32;
            sqe.op_flags = sys::MSG_NOSIGNAL;
            sqe
        });
        let (c, buf) = op.await;
        (c.result().map(|n| n as usize), buf)
    }

    /// Receive one datagram from the connected peer.
    pub async fn recv<B: IoBufMut>(&self, buf: B) -> BufResult<usize, B> {
        let fd = self.fd;
        let op = Op::submit(buf, |buf, _| {
            let init = buf.bytes_init();
            let mut sqe = io_uring_sqe::new(IORING_OP_RECV, fd);
            sqe.addr = unsafe { buf.stable_mut_ptr().add(init) } as u64;
            sqe.len = (buf.bytes_total() - init).min(u32::MAX as usize) as u32;
            sqe
        });
        let (c, mut buf) = op.await;
        match c.result() {
            Ok(n) => {
                let init = buf.bytes_init();
                unsafe { buf.set_init(init + n as usize) };
                (Ok(n as usize), buf)
            }
            Err(e) => (Err(e), buf),
        }
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        sys::getsockname(self.fd)
    }

    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        sys::getpeername(self.fd)
    }

    /// Allow sending to broadcast addresses.
    pub fn set_broadcast(&self, on: bool) -> io::Result<()> {
        const SO_BROADCAST: usize = 6;
        sys::setsockopt_int(self.fd, sys::SOL_SOCKET, SO_BROADCAST, on as i32)
    }
}

impl AsRawFd for UdpSocket {
    fn as_raw_fd(&self) -> RawFd {
        self.fd
    }
}

impl FromRawFd for UdpSocket {
    unsafe fn from_raw_fd(fd: RawFd) -> Self {
        UdpSocket { fd }
    }
}

impl IntoRawFd for UdpSocket {
    fn into_raw_fd(mut self) -> RawFd {
        std::mem::replace(&mut self.fd, -1)
    }
}

impl From<std::net::UdpSocket> for UdpSocket {
    fn from(s: std::net::UdpSocket) -> Self {
        UdpSocket {
            fd: s.into_raw_fd(),
        }
    }
}
