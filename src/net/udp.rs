use std::io;
use std::net::{SocketAddr, ToSocketAddrs};
#[cfg(target_os = "linux")]
use std::sync::atomic::{AtomicI32, Ordering};

use crate::buf::{IoBuf, IoBufMut};
use crate::driver::{close_fd, Op};
use crate::sys::{self, uring::*, SockAddrBuf};
use crate::BufResult;

/// A UDP socket.
///
/// Like [`TcpStream`](super::TcpStream), sends and receives take buffers by
/// value and hand them back with the result. A receive fills the
/// uninitialised tail of the buffer with one datagram.
#[derive(Debug)]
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
        Self::bind_with(&super::first_addr(addr)?, false)
    }

    /// Bind with `SO_REUSEPORT`, so every core can own a socket on the same
    /// port. The kernel hashes each datagram's source and destination to
    /// pick a socket, so one peer always reaches the same core. To deliver
    /// each datagram to the core whose CPU received it instead, use
    /// `UdpGroup` (Linux only).
    ///
    /// macOS accepts the option but does not spread unicast datagrams: the
    /// most recently bound socket receives them all. Windows has no such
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
        let sock = UdpSocket {
            fd: sys::socket(family, sys::SOCK_DGRAM)?,
        };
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
        let fd = self.fd;
        let op = Op::submit(buf, |buf, slot| {
            let (addr, len) = SockAddrBuf::from_std(&target);
            let sc = slot.scratch();
            // SAFETY: the scratch cells belong to this op's slot, which nothing else uses until
            // the op completes; the buffer pointer stays valid because the op owns `buf` until
            // then.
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
            // SAFETY: as in `send_to`; `init <= bytes_total`, so the iovec covers only the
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
                // SAFETY: `scratch` points into this op's slot, which is never freed and is
                // only overwritten by a later submission; nothing has submitted on this core
                // since the completion.
                let from = unsafe { (*(*scratch).addr.get()).to_std() };
                let init = buf.bytes_init();
                // SAFETY: the kernel wrote `n` bytes right after the initialised part, and `n`
                // is at most the room we offered.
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
    make: |fd| UdpSocket { fd });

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
    addr: SocketAddr,
    fds: Box<[AtomicI32]>,
}

#[cfg(target_os = "linux")]
impl UdpGroup {
    /// Bind one socket per entry of `cpus` to `addr`, all with
    /// `SO_REUSEPORT`, and steer datagrams received on `cpus[i]` to socket
    /// `i`. Pass [`Builder::core_cpus`](crate::Builder::core_cpus) so that
    /// socket `i` belongs to core `i`. With port 0 every socket gets the
    /// same port, chosen by the kernel.
    pub fn bind(addr: impl ToSocketAddrs, cpus: &[usize]) -> io::Result<UdpGroup> {
        if cpus.is_empty() {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "no CPUs"));
        }
        let mut addr = super::first_addr(addr)?;
        let mut socks = Vec::with_capacity(cpus.len());
        for _ in cpus {
            let s = UdpSocket::bind_with(&addr, true)?;
            if addr.port() == 0 {
                addr = s.local_addr()?;
            }
            socks.push(s);
        }
        // Attaching to one socket applies the program to the whole group.
        sys::attach_reuseport_cbpf(socks[0].fd, &steer_by_cpu(cpus))?;
        // The sockets are only closed through the ring once a runtime owns
        // them; until then they are plain fds the group closes itself.
        let fds = socks
            .into_iter()
            .map(|mut s| AtomicI32::new(std::mem::replace(&mut s.fd, -1)))
            .collect();
        Ok(UdpGroup { addr, fds })
    }

    /// Take socket `index`, the one that receives the datagrams of the
    /// group's `cpus[index]`. Each socket can be taken once.
    pub fn take(&self, index: usize) -> io::Result<UdpSocket> {
        let slot = self.fds.get(index).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "no such socket in the group")
        })?;
        match slot.swap(-1, Ordering::AcqRel) {
            -1 => Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "socket already taken",
            )),
            fd => Ok(UdpSocket { fd }),
        }
    }

    /// How many sockets the group has.
    pub fn len(&self) -> usize {
        self.fds.len()
    }

    /// Always false: a group has at least one socket.
    pub fn is_empty(&self) -> bool {
        self.fds.is_empty()
    }

    /// The address every socket of the group is bound to.
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }
}

#[cfg(target_os = "linux")]
impl Drop for UdpGroup {
    fn drop(&mut self) {
        for slot in self.fds.iter() {
            let fd = slot.swap(-1, Ordering::AcqRel);
            if fd >= 0 {
                sys::close(fd);
            }
        }
    }
}

/// A classic BPF program returning `i` for a datagram received on
/// `cpus[i]`, and an out-of-range index (hash fallback) otherwise.
#[cfg(target_os = "linux")]
fn steer_by_cpu(cpus: &[usize]) -> Vec<sys::sock_filter> {
    const LD_W_ABS: u16 = 0x20; // BPF_LD | BPF_W | BPF_ABS
    const ALU_SUB_K: u16 = 0x14; // BPF_ALU | BPF_SUB | BPF_K
    const JEQ_K: u16 = 0x15; // BPF_JMP | BPF_JEQ | BPF_K
    const RET_K: u16 = 0x06; // BPF_RET | BPF_K
    const RET_A: u16 = 0x16; // BPF_RET | BPF_A
                             // SKF_AD_OFF + SKF_AD_CPU: the CPU handling the packet.
    const AD_CPU: u32 = (-0x1000i32 + 36) as u32;
    let ins = |code, jt, jf, k| sys::sock_filter { code, jt, jf, k };
    let mut prog = vec![ins(LD_W_ABS, 0, 0, AD_CPU)];
    let base = cpus[0];
    let consecutive = cpus.iter().enumerate().all(|(i, &c)| c == base + i);
    if consecutive {
        // cpu - base is the index; a CPU below `base` wraps to a huge
        // index, and one past the end is out of range: both hash.
        if base != 0 {
            prog.push(ins(ALU_SUB_K, 0, 0, base as u32));
        }
        prog.push(ins(RET_A, 0, 0, 0));
    } else {
        for (i, &cpu) in cpus.iter().enumerate() {
            // Equal: fall through to the return; otherwise skip it. The
            // first core of a CPU listed twice wins.
            prog.push(ins(JEQ_K, 0, 1, cpu as u32));
            prog.push(ins(RET_K, 0, 0, i as u32));
        }
        prog.push(ins(RET_K, 0, 0, u32::MAX));
    }
    prog
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::steer_by_cpu;

    #[test]
    fn steering_programs() {
        assert_eq!(steer_by_cpu(&[0, 1, 2, 3]).len(), 2);
        assert_eq!(steer_by_cpu(&[4, 5]).len(), 3);
        let p = steer_by_cpu(&[0, 2, 4]);
        assert_eq!(p.len(), 1 + 2 * 3 + 1);
        assert_eq!(p[3].k, 2);
        assert_eq!(p[4].k, 1);
    }
}
