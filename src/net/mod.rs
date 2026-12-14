//! Networking: TCP over io_uring.

mod tcp;

pub use tcp::{Incoming, RecvStream, TcpListener, TcpStream};

use std::io;
use std::net::{SocketAddr, ToSocketAddrs};

pub(crate) fn first_addr(addr: impl ToSocketAddrs) -> io::Result<SocketAddr> {
    addr.to_socket_addrs()?
        .next()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "no socket address"))
}
