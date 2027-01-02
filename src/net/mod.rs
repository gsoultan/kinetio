//! Networking: TCP, UDP and Unix sockets over io_uring (or epoll).

mod datagram;
pub mod dns;
#[cfg(target_os = "linux")]
mod group;
mod send_file;
#[cfg(target_os = "macos")]
mod share;
mod stream;
mod tcp;
mod tries;
mod udp;
#[cfg(unix)]
mod unix;

pub use dns::{lookup_host, lookup_mx, lookup_txt, Mx, Resolver, Txt, TxtStrings};
pub(crate) use tcp::RecvCore;
#[cfg(target_os = "linux")]
pub use tcp::TcpGroup;
pub use tcp::{Incoming, RecvStream, TcpListener, TcpStream};
#[cfg(target_os = "linux")]
pub use udp::UdpGroup;
pub use udp::{Segments, UdpSocket};
#[cfg(unix)]
pub use unix::{UnixAddr, UnixDatagram, UnixListener, UnixStream};

use std::io;
use std::net::{SocketAddr, ToSocketAddrs};

use crate::driver::close_fd;
#[cfg(unix)]
use crate::driver::Op;
#[cfg(unix)]
use crate::sys::uring::*;

/// Wait until `fd` takes more to send, or has an error to report.
#[cfg(unix)]
async fn writable(fd: i32) -> io::Result<()> {
    let op = Op::submit((), |_, _| {
        let mut sqe = io_uring_sqe::new(IORING_OP_POLL_ADD, fd);
        sqe.op_flags = POLLOUT;
        sqe
    });
    op.await.0.result().map(|_| ())
}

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

/// The standard raw-handle traits for a socket type: `AsRawFd`,
/// `FromRawFd`, `IntoRawFd` and `From` the std type on Unix, their
/// `*RawSocket` counterparts on Windows. `get` reads the socket's number,
/// `take` takes it out (leaving `-1`), `make` builds the type from one.
macro_rules! raw_socket_impls {
    ($t:ty, $std:ty, get: |$g:ident| $get:expr, take: |$k:ident| $take:expr, make: |$m:ident| $make:expr) => {
        #[cfg(unix)]
        const _: () = {
            use std::os::fd::{AsRawFd, FromRawFd, IntoRawFd, RawFd};
            impl AsRawFd for $t {
                fn as_raw_fd(&self) -> RawFd {
                    let $g = self;
                    $get
                }
            }
            impl IntoRawFd for $t {
                fn into_raw_fd(mut self) -> RawFd {
                    let $k = &mut self;
                    let fd = $take;
                    crate::driver::forget_fd(fd);
                    fd
                }
            }
            /// The socket leaves this core, and may be given to another one.
            /// It stays in whatever blocking mode kinetio had it in.
            impl From<$t> for $std {
                fn from(s: $t) -> Self {
                    // SAFETY: the fd is open, and nothing else owns it now.
                    unsafe { <$std>::from_raw_fd(s.into_raw_fd()) }
                }
            }
            impl FromRawFd for $t {
                unsafe fn from_raw_fd(fd: RawFd) -> Self {
                    let $m = fd;
                    $make
                }
            }
            impl From<$std> for $t {
                fn from(s: $std) -> Self {
                    let $m = s.into_raw_fd();
                    $make
                }
            }
        };
        #[cfg(windows)]
        const _: () = {
            use std::os::windows::io::{AsRawSocket, FromRawSocket, IntoRawSocket, RawSocket};
            impl AsRawSocket for $t {
                fn as_raw_socket(&self) -> RawSocket {
                    let $g = self;
                    crate::sys::sock($get) as RawSocket
                }
            }
            impl IntoRawSocket for $t {
                fn into_raw_socket(mut self) -> RawSocket {
                    let $k = &mut self;
                    let fd = $take;
                    crate::sys::handles::forget(fd);
                    crate::sys::sock(fd) as RawSocket
                }
            }
            impl FromRawSocket for $t {
                unsafe fn from_raw_socket(s: RawSocket) -> Self {
                    let $m = crate::sys::fd_of(s as usize);
                    // Sockets made elsewhere start blocking; the runtime
                    // never waits in a call.
                    let _ = crate::sys::set_nonblocking($m);
                    $make
                }
            }
            impl From<$std> for $t {
                fn from(s: $std) -> Self {
                    let $m = crate::sys::fd_of(s.into_raw_socket() as usize);
                    let _ = crate::sys::set_nonblocking($m);
                    $make
                }
            }
        };
    };
}
pub(crate) use raw_socket_impls;
