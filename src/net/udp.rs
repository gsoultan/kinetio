use std::io;
use std::net::{SocketAddr, ToSocketAddrs};
#[cfg(target_os = "linux")]
use std::sync::atomic::{AtomicU8, Ordering::Relaxed};

use crate::buf::{IoBuf, IoBufMut};
use crate::driver::{close_fd, Op};
use crate::sys::{self, uring::*, SockAddrBuf};
use crate::BufResult;

#[cfg(target_os = "linux")]
use super::group::FdGroup;

/// A UDP socket.
///
/// Like [`TcpStream`](super::TcpStream), sends and receives take buffers by
/// value and hand them back with the result. A receive fills the
/// uninitialised tail of the buffer with one datagram.
#[derive(Debug)]
pub struct UdpSocket {
    fd: i32,
    /// Whether [`send_segments`](UdpSocket::send_segments) can leave the
    /// cutting to the kernel: one of the `GSO_*` states.
    #[cfg(target_os = "linux")]
    gso: AtomicU8,
}

#[cfg(target_os = "linux")]
const GSO_UNKNOWN: u8 = 0;
#[cfg(target_os = "linux")]
const GSO_YES: u8 = 1;
#[cfg(target_os = "linux")]
const GSO_NO: u8 = 2;

/// Most datagrams one segmented send may hold (the limit of kernels before
/// 6.9; later ones take 128).
#[cfg(target_os = "linux")]
const MAX_SEGMENTS: usize = 64;
/// Most bytes one segmented send may hold: an IPv4 packet without its headers.
#[cfg(target_os = "linux")]
const MAX_BATCH: usize = 65_535 - 20 - 8;

/// What [`UdpSocket::recv_segments`] received: `len` bytes from one sender,
/// which are datagrams of `segment` bytes each, the last one possibly shorter.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Segments {
    /// Bytes received, all datagrams together.
    pub len: usize,
    /// Bytes per datagram. Never 0, so it can be passed to
    /// [`chunks`](slice::chunks).
    pub segment: usize,
    /// Who sent them.
    pub from: SocketAddr,
}

impl Drop for UdpSocket {
    fn drop(&mut self) {
        if self.fd >= 0 {
            close_fd(self.fd);
        }
    }
}

impl UdpSocket {
    fn from_fd(fd: i32) -> UdpSocket {
        UdpSocket {
            fd,
            #[cfg(target_os = "linux")]
            gso: AtomicU8::new(GSO_UNKNOWN),
        }
    }

    /// Bind a socket to `addr`.
    pub fn bind(addr: impl ToSocketAddrs) -> io::Result<UdpSocket> {
        Self::bind_with(&super::first_addr(addr)?, false)
    }

    /// Bind with `SO_REUSEPORT`, so every core can own a socket on the same
    /// port. The kernel hashes each datagram's source and destination to
    /// pick a socket, so one peer always reaches the same core. To deliver
    /// each datagram to the core whose CPU received it instead, use
    /// `UdpGroup` (Linux only).
    ///
    /// macOS and FreeBSD accept the option but do not spread unicast
    /// datagrams: on macOS the most recently bound socket receives them all. Windows has no such
    /// option, and there this returns [`io::ErrorKind::Unsupported`].
    pub fn bind_reuseport(addr: impl ToSocketAddrs) -> io::Result<UdpSocket> {
        Self::bind_with(&super::first_addr(addr)?, true)
    }

    fn bind_with(addr: &SocketAddr, reuseport: bool) -> io::Result<UdpSocket> {
        let family = if addr.is_ipv4() {
            sys::AF_INET
        } else {
            sys::AF_INET6
        };
        let sock = UdpSocket::from_fd(sys::socket(family, sys::SOCK_DGRAM)?);
        #[cfg(unix)]
        if reuseport {
            sys::setsockopt_int(sock.fd, sys::SOL_SOCKET, sys::SO_REUSEPORT, 1)?;
        }
        #[cfg(windows)]
        if reuseport {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "Windows cannot share a UDP port between sockets",
            ));
        }
        sys::bind(sock.fd, addr)?;
        Ok(sock)
    }

    /// Set the default destination for [`send`](Self::send) and only accept
    /// datagrams from `addr`. UDP has no handshake, so this returns at once.
    pub fn connect(&self, addr: impl ToSocketAddrs) -> io::Result<()> {
        let addr = super::first_addr(addr)?;
        let (buf, len) = SockAddrBuf::from_std(&addr);
        // SAFETY: `buf` is a live encoded address and `len` its length.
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
        let len = buf.bytes_init();
        self.send_part(buf, 0, len, &target, None).await
    }

    /// Send the initialised part of `buf` to `target` as many datagrams of
    /// `segment` bytes each; the last one may be shorter.
    ///
    /// On Linux the kernel cuts the data into datagrams itself (UDP
    /// segmentation offload, `UDP_SEGMENT`), so up to 64 of them cost one
    /// trip through the kernel. That takes several times less CPU than
    /// [`send_to`](Self::send_to) for each. Where the system or the network
    /// device cannot do it, the datagrams are sent one by one. The receiver
    /// sees no difference.
    ///
    /// Keep `segment` within what the path carries in one packet (1200 is
    /// safe on the internet). It must not be 0. After an error, some of the
    /// datagrams may have been sent.
    pub async fn send_segments<B: IoBuf>(
        &self,
        mut buf: B,
        segment: usize,
        target: impl ToSocketAddrs,
    ) -> BufResult<(), B> {
        let target = match super::first_addr(target) {
            Ok(a) => a,
            Err(e) => return (Err(e), buf),
        };
        if segment == 0 {
            return (Err(io::ErrorKind::InvalidInput.into()), buf);
        }
        let total = buf.bytes_init();
        let mut at = 0;
        // An empty buffer is one empty datagram, as with `send_to`.
        loop {
            #[cfg(target_os = "linux")]
            if total - at > segment && segment <= MAX_BATCH / 2 && self.can_segment() {
                let count = (MAX_BATCH / segment).min(MAX_SEGMENTS);
                let len = (total - at).min(count * segment);
                let r;
                (r, buf) = self
                    .send_part(buf, at, len, &target, Some(segment as u16))
                    .await;
                match r {
                    Ok(_) => {
                        at += len;
                        if at == total {
                            return (Ok(()), buf);
                        }
                        continue;
                    }
                    // The network device cannot take segmented sends, now or
                    // later.
                    Err(e) if e.raw_os_error() == Some(sys::EIO) => {
                        self.gso.store(GSO_NO, Relaxed);
                    }
                    // Also what a segment above the device's packet size gets,
                    // which a plain send splits into fragments. If something
                    // else is wrong, the plain send reports it.
                    Err(e)
                        if matches!(e.raw_os_error(), Some(sys::EINVAL) | Some(sys::EMSGSIZE)) => {}
                    Err(e) => return (Err(e), buf),
                }
                // Nothing of this batch was sent: send it one by one.
                let end = at + len;
                while at < end {
                    let one = (end - at).min(segment);
                    let r;
                    (r, buf) = self.send_part(buf, at, one, &target, None).await;
                    if let Err(e) = r {
                        return (Err(e), buf);
                    }
                    at += one;
                }
                if at == total {
                    return (Ok(()), buf);
                }
                continue;
            }
            let one = (total - at).min(segment);
            let r;
            (r, buf) = self.send_part(buf, at, one, &target, None).await;
            if let Err(e) = r {
                return (Err(e), buf);
            }
            at += one;
            if at == total {
                return (Ok(()), buf);
            }
        }
    }

    /// Whether the kernel knows `UDP_SEGMENT` (Linux 4.18). Asked once per
    /// socket: older kernels ignore the request and would send one large
    /// datagram.
    #[cfg(target_os = "linux")]
    fn can_segment(&self) -> bool {
        match self.gso.load(Relaxed) {
            GSO_UNKNOWN => {
                // 0 is the default: no segmentation unless a send asks for it.
                let ok = sys::setsockopt_int(self.fd, sys::SOL_UDP, sys::UDP_SEGMENT, 0).is_ok();
                self.gso.store(if ok { GSO_YES } else { GSO_NO }, Relaxed);
                ok
            }
            state => state == GSO_YES,
        }
    }

    /// Send `len` bytes of `buf` from `at`: one datagram, or, with
    /// `segment`, datagrams of that size cut by the kernel (Linux only).
    async fn send_part<B: IoBuf>(
        &self,
        buf: B,
        at: usize,
        len: usize,
        target: &SocketAddr,
        segment: Option<u16>,
    ) -> BufResult<usize, B> {
        debug_assert!(at + len <= buf.bytes_init());
        let fd = self.fd;
        let op = Op::submit(buf, |buf, slot| {
            let (addr, addr_len) = SockAddrBuf::from_std(target);
            let sc = slot.scratch();
            // SAFETY: the scratch cells belong to this op's slot, which nothing else uses until
            // the op completes; the buffer pointer stays valid because the op owns `buf` until
            // then, and callers keep `at + len` within its initialised part.
            unsafe {
                *sc.addr.get() = addr;
                *sc.iov.get() = sys::iovec {
                    iov_base: (buf.stable_ptr() as *mut u8).add(at),
                    iov_len: len,
                };
                let msg = &mut *sc.msg.get();
                *msg = sys::msghdr::zeroed();
                msg.msg_name = sc.addr.get() as *mut u8;
                msg.msg_namelen = addr_len;
                msg.msg_iov = sc.iov.get();
                msg.msg_iovlen = 1;
                #[cfg(target_os = "linux")]
                if let Some(size) = segment {
                    *sc.control.get() = sys::UdpControl::segment(size);
                    msg.msg_control = sc.control.get() as *mut u8;
                    msg.msg_controllen = std::mem::size_of::<sys::UdpControl>();
                }
                #[cfg(not(target_os = "linux"))]
                let _ = segment;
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
    ///
    /// Do not use this after [`set_gro`](Self::set_gro): it cannot tell
    /// where one merged datagram ends and the next begins.
    pub async fn recv_from<B: IoBufMut>(&self, buf: B) -> BufResult<(usize, SocketAddr), B> {
        let (r, buf) = self.recv_msg(buf, false).await;
        (r.map(|s| (s.len, s.from)), buf)
    }

    /// Let the kernel merge datagrams of one sender that arrive together
    /// (UDP generic receive offload, `UDP_GRO`, Linux 5.0). They must then be
    /// received with [`recv_segments`](Self::recv_segments), which tells them
    /// apart again; the other receive calls would see them as one.
    ///
    /// Returns [`io::ErrorKind::Unsupported`] on other systems.
    /// `recv_segments` works there too, one datagram at a time.
    pub fn set_gro(&self, on: bool) -> io::Result<()> {
        #[cfg(target_os = "linux")]
        return sys::setsockopt_int(self.fd, sys::SOL_UDP, sys::UDP_GRO, on as i32);
        #[cfg(not(target_os = "linux"))]
        {
            let _ = on;
            Err(io::ErrorKind::Unsupported.into())
        }
    }

    /// Receive one datagram, or several merged ones of the same sender, into
    /// the uninitialised tail of `buf`.
    ///
    /// Datagrams are merged only after [`set_gro`](Self::set_gro). Leave room
    /// for 64 KiB then: what does not fit is lost.
    ///
    /// ```no_run
    /// # async fn f() -> std::io::Result<()> {
    /// let socket = kinetio::net::UdpSocket::bind("0.0.0.0:9000")?;
    /// // Without it, every call returns a single datagram.
    /// let _ = socket.set_gro(true);
    /// let mut buf = Vec::with_capacity(64 * 1024);
    /// loop {
    ///     buf.clear();
    ///     let (received, b) = socket.recv_segments(buf).await;
    ///     buf = b;
    ///     let received = received?;
    ///     for datagram in buf.chunks(received.segment) {
    ///         println!("{} bytes from {}", datagram.len(), received.from);
    ///     }
    /// }
    /// # }
    /// ```
    pub async fn recv_segments<B: IoBufMut>(&self, buf: B) -> BufResult<Segments, B> {
        self.recv_msg(buf, true).await
    }

    async fn recv_msg<B: IoBufMut>(&self, buf: B, merged: bool) -> BufResult<Segments, B> {
        let fd = self.fd;
        let op = Op::submit(buf, |buf, slot| {
            let init = buf.bytes_init();
            let sc = slot.scratch();
            // SAFETY: as in `send_part`; `init <= bytes_total`, so the iovec covers only the
            // buffer's unused tail.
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
                #[cfg(target_os = "linux")]
                if merged {
                    // Cleared, so that no old value is taken for a new one.
                    *sc.control.get() = sys::UdpControl::zeroed();
                    msg.msg_control = sc.control.get() as *mut u8;
                    msg.msg_controllen = std::mem::size_of::<sys::UdpControl>();
                }
                #[cfg(not(target_os = "linux"))]
                let _ = merged;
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
                let len = n as usize;
                // Read before anything else can submit on this core.
                // SAFETY: `scratch` points into this op's slot, which is never freed and is
                // only overwritten by a later submission; nothing has submitted on this core
                // since the completion.
                let from = unsafe { (*(*scratch).addr.get()).to_std() };
                #[cfg(target_os = "linux")]
                let segment = if merged {
                    // SAFETY: as above. The kernel wrote at most the whole control buffer,
                    // which is plain integers.
                    unsafe { (*(*scratch).control.get()).gro_size() }.unwrap_or(len)
                } else {
                    len
                };
                #[cfg(not(target_os = "linux"))]
                let segment = len;
                let init = buf.bytes_init();
                // SAFETY: the kernel wrote `n` bytes right after the initialised part, and `n`
                // is at most the room we offered.
                unsafe { buf.set_init(init + len) };
                match from {
                    Ok(from) => {
                        let segment = segment.max(1);
                        (Ok(Segments { len, segment, from }), buf)
                    }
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
            // SAFETY: `init <= bytes_total`, so the pointer stays within (or one past) the
            // buffer.
            sqe.addr = unsafe { buf.stable_mut_ptr().add(init) } as u64;
            sqe.len = (buf.bytes_total() - init).min(u32::MAX as usize) as u32;
            sqe
        });
        let (c, mut buf) = op.await;
        match c.result() {
            Ok(n) => {
                let init = buf.bytes_init();
                // SAFETY: the kernel wrote `n` bytes right after the initialised part, and `n`
                // is at most the room we offered.
                unsafe { buf.set_init(init + n as usize) };
                (Ok(n as usize), buf)
            }
            Err(e) => (Err(e), buf),
        }
    }

    /// The address the socket is bound to.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        sys::getsockname(self.fd)
    }

    /// The address set with [`connect`](Self::connect).
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        sys::getpeername(self.fd)
    }

    /// Allow sending to broadcast addresses.
    pub fn set_broadcast(&self, on: bool) -> io::Result<()> {
        sys::setsockopt_int(self.fd, sys::SOL_SOCKET, sys::SO_BROADCAST, on as i32)
    }
}

super::raw_socket_impls!(UdpSocket, std::net::UdpSocket,
    get: |s| s.fd,
    take: |s| std::mem::replace(&mut s.fd, -1),
    make: |fd| UdpSocket::from_fd(fd));

/// One UDP socket per core, all on the same port, with each datagram
/// delivered to the core running on the CPU that received it.
///
/// [`UdpSocket::bind_reuseport`] on every core already shares a port, but
/// the kernel then picks a socket by hashing the datagram's addresses, so
/// most datagrams are received on one CPU and handled by a core on
/// another: a cross-CPU wakeup and a cache miss for each. A group attaches
/// a small classic BPF program to its sockets that returns the receiving
/// CPU's socket instead. With the NIC's queues (RSS) spread over the same
/// CPUs as the cores, each datagram stays on one CPU from interrupt to
/// reply. A datagram received on a CPU that no core runs on falls back to
/// the hash.
///
/// The group is built before the cores start, because the kernel numbers
/// the sockets in the order they bind; each core then takes its own:
///
/// ```no_run
/// use kinetio::net::UdpGroup;
///
/// let builder = kinetio::Builder::new();
/// let group = UdpGroup::bind("0.0.0.0:9000", &builder.core_cpus())?;
/// builder.run(|core| {
///     let socket = group.take(core).unwrap();
///     async move {
///         let mut buf = Vec::with_capacity(2048);
///         loop {
///             buf.clear();
///             let (res, b) = socket.recv_from(buf).await;
///             let Ok((_, peer)) = res else { break };
///             let (_, b) = socket.send_to(b, peer).await;
///             buf = b;
///         }
///     }
/// })?;
/// # Ok::<(), std::io::Error>(())
/// ```
///
/// Closing a socket of the group renumbers the others (the kernel moves
/// the last one into the gap), so keep every socket open while the group
/// serves.
#[cfg(target_os = "linux")]
#[derive(Debug)]
pub struct UdpGroup {
    group: FdGroup,
}

#[cfg(target_os = "linux")]
impl UdpGroup {
    /// Bind one socket per entry of `cpus` to `addr`, all with
    /// `SO_REUSEPORT`, and steer datagrams received on `cpus[i]` to socket
    /// `i`. Pass [`Builder::core_cpus`](crate::Builder::core_cpus) so that
    /// socket `i` belongs to core `i`. With port 0 every socket gets the
    /// same port, chosen by the kernel.
    pub fn bind(addr: impl ToSocketAddrs, cpus: &[usize]) -> io::Result<UdpGroup> {
        FdGroup::bind(addr, cpus, |addr| {
            let mut s = UdpSocket::bind_with(addr, true)?;
            Ok(std::mem::replace(&mut s.fd, -1))
        })
        .map(|group| UdpGroup { group })
    }

    /// Take socket `index`, the one that receives the datagrams of the
    /// group's `cpus[index]`. Each socket can be taken once.
    pub fn take(&self, index: usize) -> io::Result<UdpSocket> {
        self.group.take(index).map(UdpSocket::from_fd)
    }

    /// How many sockets the group has.
    pub fn len(&self) -> usize {
        self.group.len()
    }

    /// Always false: a group has at least one socket.
    pub fn is_empty(&self) -> bool {
        self.group.len() == 0
    }

    /// The address every socket of the group is bound to.
    pub fn local_addr(&self) -> SocketAddr {
        self.group.local_addr()
    }
}
