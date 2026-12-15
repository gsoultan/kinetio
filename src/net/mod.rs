//! Networking: TCP, UDP and Unix sockets over io_uring (or epoll).

mod stream;
mod tcp;
mod udp;
mod unix;

pub(crate) use tcp::RecvCore;
pub use tcp::{Incoming, RecvStream, TcpListener, TcpStream};
pub use udp::{UdpGroup, UdpSocket};
pub use unix::{UnixAddr, UnixDatagram, UnixListener, UnixStream};

use std::io;
use std::net::{SocketAddr, ToSocketAddrs};

use crate::driver::close_fd;

/// An owned socket fd, closed through the ring when dropped. `-1` once the
/// fd has been handed out with `into_raw_fd`.
#[derive(Debug)]
pub(crate) struct Fd(pub(crate) i32);

impl Drop for Fd {
    fn drop(&mut self) {
        if self.0 >= 0 {
            close_fd(self.0);
        }
    }
}

pub(crate) fn first_addr(addr: impl ToSocketAddrs) -> io::Result<SocketAddr> {
    addr.to_socket_addrs()?
        .next()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "no socket address"))
}
