use std::cell::Cell;
use std::io;
use std::net::{SocketAddr, ToSocketAddrs};

use crate::buf::{IoBuf, IoBufMut};
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use crate::buf_ring::{BufPool, Lent, RingBuf, BGID};
use crate::driver::{MultiOp, Op};
use crate::fs::File;
use crate::runtime::Home;
use crate::sys::{self, uring::*, SockAddrBuf};
use crate::wait_list::{Fate, Ticket};
use crate::BufResult;

use super::Fd;

/// The option that lets listeners share a port. FreeBSD spreads connections
/// over them only with one of its own; for macOS see `net::share`.
#[cfg(all(unix, not(target_os = "freebsd")))]
const SPREAD: usize = sys::SO_REUSEPORT;
#[cfg(target_os = "freebsd")]
const SPREAD: usize = sys::SO_REUSEPORT_LB;

fn new_socket(addr: &SocketAddr) -> io::Result<Fd> {
    let family = if addr.is_ipv4() {
        sys::AF_INET
    } else {
        sys::AF_INET6
    };
    Ok(Fd(sys::socket(family, sys::SOCK_STREAM)?))
}

/// A TCP listening socket.
#[derive(Debug)]
pub struct TcpListener {
    fd: Fd,
    /// Set by `bind_reuseport`.
    #[cfg(target_os = "macos")]
    share: Option<super::share::Share>,
}

impl TcpListener {
    /// Bind to `addr` and listen.
    pub fn bind(addr: impl ToSocketAddrs) -> io::Result<TcpListener> {
        Self::bind_with(addr, false)
    }

    /// Bind with `SO_REUSEPORT`, so every core can own a listener on the same
    /// port and the kernel spreads connections between them. This is the
    /// thread-per-core way to accept: no shared accept queue, no locks.
    ///
    /// macOS lets sockets share a port, but gives every connection to one
    /// of them. There kinetio does the spreading: the listeners this
    /// process binds to one address share a socket, and each connection
    /// goes to one of them, evenly, as it opens. A listener takes part from
    /// its first [`accept`](TcpListener::accept) until it is dropped or
    /// turned into a raw descriptor. Listeners of different processes are
    /// not spread over: the process that bound last gets every connection.
    ///
    /// Windows has no such option: there this returns
    /// [`io::ErrorKind::Unsupported`]. Bind one listener and accept on one
    /// core (accepted connections can be handed to other cores), or use
    /// [`TcpListener::bind`].
    pub fn bind_reuseport(addr: impl ToSocketAddrs) -> io::Result<TcpListener> {
        #[cfg(target_os = "macos")]
        {
            let addr = super::first_addr(addr)?;
            let open = || Self::bind_with(addr, true).map(|l| l.fd);
            let (fd, share) = super::share::Share::bind(addr, open)?;
            Ok(TcpListener {
                fd,
                share: Some(share),
            })
        }
        #[cfg(not(target_os = "macos"))]
        Self::bind_with(addr, true)
    }

    fn from_fd(fd: Fd) -> TcpListener {
        TcpListener {
            fd,
            #[cfg(target_os = "macos")]
            share: None,
        }
    }

    fn bind_with(addr: impl ToSocketAddrs, reuseport: bool) -> io::Result<TcpListener> {
        let addr = super::first_addr(addr)?;
        let fd = new_socket(&addr)?;
        // On Windows `SO_REUSEADDR` would let another socket steal the port
        // (Windows sockets already allow a quick rebind), and there is no
        // load-balancing `SO_REUSEPORT`.
        #[cfg(unix)]
        {
            sys::setsockopt_int(fd.0, sys::SOL_SOCKET, sys::SO_REUSEADDR, 1)?;
            if reuseport {
                sys::setsockopt_int(fd.0, sys::SOL_SOCKET, SPREAD, 1)?;
            }
        }
        #[cfg(windows)]
        if reuseport {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "Windows cannot share a listening port between sockets",
            ));
        }
        sys::bind(fd.0, &addr)?;
        sys::listen(fd.0, 4096)?;
        Ok(TcpListener::from_fd(fd))
    }

    /// Accept a connection.
    pub async fn accept(&self) -> io::Result<(TcpStream, SocketAddr)> {
        #[cfg(target_os = "macos")]
        if let Some(share) = &self.share {
            return share.accept(|| self.accept_from_socket()).await;
        }
        self.accept_from_socket().await
    }

    async fn accept_from_socket(&self) -> io::Result<(TcpStream, SocketAddr)> {
        let fd = self.fd.0;
        let op = Op::submit((), |_, slot| {
            let scratch = slot.scratch();
            // SAFETY: the scratch cells belong to this op's slot, which nothing else uses until
            // the op completes.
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

    /// The address the listener is bound to.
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
        // SAFETY: `addr` points into the accept op's slot, which is never freed and is only
        // overwritten by a later submission; `accept` reads it right after the op completes,
        // with nothing submitted in between.
        unsafe { (*self.addr).to_std() }
    }
}

super::raw_socket_impls!(TcpListener, std::net::TcpListener,
    get: |l| l.fd.0,
    take: |l| std::mem::replace(&mut l.fd.0, -1),
    make: |fd| TcpListener::from_fd(Fd(fd)));

/// One TCP listener per core, all on the same port, with each connection
/// accepted by the core running on the CPU that received it.
///
/// [`TcpListener::bind_reuseport`] on every core already shares a port, but
/// the kernel then picks a listener by hashing the connection's addresses,
/// so most connections are received on one CPU and served by a core on
/// another. A group attaches a small classic BPF program that picks the
/// receiving CPU's listener instead. The choice is made once, when the
/// connection opens, and lasts for its lifetime.
///
/// This helps when a connection's packets keep arriving on one CPU, and
/// that CPU runs a core: the network card's queues (RSS) must be spread
/// over the same CPUs as the cores. It can hurt when they are not: if all
/// packets arrive on one CPU, that core gets every connection, where the
/// hash would spread them. Connections received on a CPU that no core runs
/// on fall back to the hash. Measure before adopting it.
///
/// The group is built before the cores start, because the kernel numbers
/// the listeners in the order they start listening; each core then takes
/// its own:
///
/// ```no_run
/// use kinetio::net::TcpGroup;
///
/// let builder = kinetio::Builder::new();
/// let group = TcpGroup::bind("0.0.0.0:8080", &builder.core_cpus())?;
/// builder.run(|core| {
///     let listener = group.take(core).unwrap();
///     async move {
///         while let Ok((stream, _)) = listener.accept().await {
///             kinetio::spawn(async move { /* serve stream on this core */ });
///         }
///     }
/// })?;
/// # Ok::<(), std::io::Error>(())
/// ```
///
/// Closing a listener of the group renumbers the others (the kernel moves
/// the last one into the gap), so keep every listener open while the group
/// serves.
#[cfg(target_os = "linux")]
#[derive(Debug)]
pub struct TcpGroup {
    group: super::group::FdGroup,
}

#[cfg(target_os = "linux")]
impl TcpGroup {
    /// Start one listener per entry of `cpus` on `addr`, all with
    /// `SO_REUSEPORT`, and steer connections received on `cpus[i]` to
    /// listener `i`. Pass [`Builder::core_cpus`](crate::Builder::core_cpus)
    /// so that listener `i` belongs to core `i`. With port 0 every listener
    /// gets the same port, chosen by the kernel.
    pub fn bind(addr: impl ToSocketAddrs, cpus: &[usize]) -> io::Result<TcpGroup> {
        super::group::FdGroup::bind(addr, cpus, |addr| {
            let mut l = TcpListener::bind_with(addr, true)?;
            Ok(std::mem::replace(&mut l.fd.0, -1))
        })
        .map(|group| TcpGroup { group })
    }

    /// Take listener `index`, the one that gets the connections received on
    /// the group's `cpus[index]`. Each listener can be taken once.
    pub fn take(&self, index: usize) -> io::Result<TcpListener> {
        self.group
            .take(index)
            .map(|fd| TcpListener::from_fd(Fd(fd)))
    }

    /// How many listeners the group has.
    pub fn len(&self) -> usize {
        self.group.len()
    }

    /// Always false: a group has at least one listener.
    pub fn is_empty(&self) -> bool {
        self.group.len() == 0
    }

    /// The address every listener of the group is bound to.
    pub fn local_addr(&self) -> SocketAddr {
        self.group.local_addr()
    }
}

/// A TCP connection.
///
/// Reads and writes take buffers by value and return them with the result,
/// because io_uring owns the memory until the operation completes.
#[derive(Debug)]
pub struct TcpStream {
    pub(super) fd: Fd,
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
        TcpStream::from_fd(new_socket(&addr)?)
            .connect_to(addr)
            .await
    }

    /// Open a connection to `addr` from the local address `local`, bound
    /// before the connect: for a server that tells connections apart by
    /// the client's port, such as ScyllaDB's shard-aware port, which hands
    /// a connection to the CPU shard its source port names.
    ///
    /// On Unix the socket is bound with `SO_REUSEADDR`, so a port whose
    /// last connection is in `TIME_WAIT` can be used again. A port another
    /// socket holds fails with [`io::ErrorKind::AddrInUse`] from the bind,
    /// or [`io::ErrorKind::AddrNotAvailable`] from the connect when the
    /// same four-tuple is taken: try another port.
    pub async fn connect_from(
        addr: impl ToSocketAddrs,
        local: SocketAddr,
    ) -> io::Result<TcpStream> {
        let addr = super::first_addr(addr)?;
        if addr.is_ipv4() != local.is_ipv4() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "the local and remote addresses are of different families",
            ));
        }
        let stream = TcpStream::from_fd(new_socket(&addr)?);
        #[cfg(unix)]
        sys::setsockopt_int(stream.fd.0, sys::SOL_SOCKET, sys::SO_REUSEADDR, 1)?;
        sys::bind(stream.fd.0, &local)?;
        stream.connect_to(addr).await
    }

    async fn connect_to(self, addr: SocketAddr) -> io::Result<TcpStream> {
        let fd = self.fd.0;
        let op = Op::submit((), |_, slot| {
            let (buf, len) = SockAddrBuf::from_std(&addr);
            let addr = slot.scratch().addr.get();
            // SAFETY: the scratch cell belongs to this op's slot, which nothing else uses until
            // the op completes.
            unsafe { *addr = buf };
            let mut sqe = io_uring_sqe::new(IORING_OP_CONNECT, fd);
            sqe.addr = addr as u64;
            sqe.off = len as u64;
            sqe
        });
        let (c, ()) = op.await;
        c.result()?;
        Ok(self)
    }

    /// Resolve `host` without blocking the core (see [`lookup_host`]) and
    /// connect to the first address that accepts, trying them in order.
    /// `connect` with a host name resolves on the calling thread; prefer
    /// this for names.
    ///
    /// [`lookup_host`]: crate::net::lookup_host
    pub async fn connect_host(host: &str, port: u16) -> io::Result<TcpStream> {
        let addrs = super::dns::lookup_host(host, port).await?;
        let mut last = io::Error::new(io::ErrorKind::NotFound, "no address to connect to");
        for a in addrs {
            match TcpStream::connect(a).await {
                Ok(s) => return Ok(s),
                Err(e) => last = e,
            }
        }
        Err(last)
    }

    /// Read into the uninitialised tail of `buf` (for a `Vec`, from `len()` up
    /// to `capacity()`). Returns the bytes read; 0 means end of stream.
    pub async fn read<B: IoBufMut>(&self, buf: B) -> BufResult<usize, B> {
        super::stream::read(self.fd.0, &self.drained, buf).await
    }

    /// Write the initialised part of `buf` once. Returns the bytes written,
    /// which may be fewer than offered.
    pub async fn write<B: IoBuf>(&self, buf: B) -> BufResult<usize, B> {
        super::stream::write_at(self.fd.0, buf, 0).await
    }

    /// Write all of the initialised part of `buf`.
    pub async fn write_all<B: IoBuf>(&self, buf: B) -> BufResult<(), B> {
        super::stream::write_all(self.fd.0, buf).await
    }

    /// Write the initialised part of `buf` once without copying it into the
    /// kernel (`IORING_OP_SEND_ZC`). The future resolves after the kernel has
    /// released the buffer, so it is safe to reuse.
    ///
    /// Zero-copy pays off for large writes (tens of KiB and up); for small
    /// ones the page pinning costs more than the copy it saves, so use
    /// [`write`](Self::write). Falls back to a copying send on the epoll
    /// driver and on kernels without zero-copy support.
    pub async fn write_zc<B: IoBuf>(&self, buf: B) -> BufResult<usize, B> {
        super::stream::write_zc_at(self.fd.0, buf, 0).await
    }

    /// Write all of the initialised part of `buf` with zero-copy sends. See
    /// [`write_zc`](Self::write_zc).
    pub async fn write_all_zc<B: IoBuf>(&self, buf: B) -> BufResult<(), B> {
        super::stream::write_all_zc(self.fd.0, buf).await
    }

    /// Send up to `len` bytes of `file` from offset `pos`, without copying
    /// them through this process (`sendfile`). Returns the bytes sent once
    /// the socket takes no more for now, which may be fewer than `len`; 0
    /// means `pos` is at or past the end of the file.
    ///
    /// The call runs on the [blocking pool](crate::spawn_blocking), because
    /// it may have to wait for the disk. That pays off from a hundred KiB or
    /// so; for less, read the file into a buffer and
    /// [`write`](Self::write) that. On systems other than Linux, and from
    /// file systems that cannot do it, this does just that.
    ///
    /// Dropping the future does not stop a call under way: more of the file
    /// may still go out, so the connection is then good for nothing but
    /// closing.
    pub async fn send_file(&self, file: File, pos: u64, len: u64) -> BufResult<u64, File> {
        super::send_file::send_file(&self.fd, file, pos, len).await
    }

    /// Shut down the read half, the write half, or both.
    pub fn shutdown(&self, how: std::net::Shutdown) -> io::Result<()> {
        super::stream::shutdown(self.fd.0, how)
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

    /// Whether Nagle's algorithm is disabled.
    pub fn nodelay(&self) -> io::Result<bool> {
        Ok(sys::getsockopt_int(self.fd.0, sys::IPPROTO_TCP, sys::TCP_NODELAY)? != 0)
    }

    /// The address of the remote end.
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        sys::getpeername(self.fd.0)
    }

    /// The local address of the connection.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        sys::getsockname(self.fd.0)
    }
}

super::raw_socket_impls!(TcpStream, std::net::TcpStream,
    get: |s| s.fd.0,
    take: |s| std::mem::replace(&mut s.fd.0, -1),
    make: |fd| TcpStream::from_fd(Fd(fd)));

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
            multishot: crate::runtime::try_with_driver(|d| d.is_uring()).unwrap_or(false),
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

impl std::fmt::Debug for Incoming<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Incoming")
            .field("listener", self.listener)
            .field("multishot", &self.multishot)
            .finish_non_exhaustive()
    }
}

impl Incoming<'_> {
    /// The next accepted connection.
    pub async fn next(&mut self) -> io::Result<TcpStream> {
        loop {
            if !self.multishot {
                return self.listener.accept().await.map(|(s, _)| s);
            }
            let fd = self.listener.fd.0;
            let op = self.op.get_or_insert_with(|| {
                MultiOp::submit(true, |_| {
                    let mut sqe = io_uring_sqe::new(IORING_OP_ACCEPT, fd);
                    sqe.op_flags = sys::SOCK_CLOEXEC as u32;
                    sqe.ioprio = IORING_ACCEPT_MULTISHOT;
                    sqe
                })
            });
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
    /// Dropping the stream cancels the receive and discards data the
    /// kernel already received for it but [`next`](RecvStream::next) did
    /// not return yet. To stop receiving for a while without losing any,
    /// use [`RecvStream::pause`].
    ///
    /// Fails if the runtime was built without a buffer pool.
    pub fn recv_stream(&self) -> io::Result<RecvStream<'_>> {
        Ok(RecvStream {
            stream: self,
            core: RecvCore::new()?,
        })
    }
}

/// Data received by [`TcpStream::recv_stream`].
pub struct RecvStream<'a> {
    stream: &'a TcpStream,
    core: RecvCore,
}

impl std::fmt::Debug for RecvStream<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RecvStream")
            .field("stream", self.stream)
            .field("multishot", &self.core.multishot)
            .field("eof", &self.core.eof)
            .finish_non_exhaustive()
    }
}

impl RecvStream<'_> {
    /// The next chunk of data, `None` at end of stream.
    pub async fn next(&mut self) -> Option<io::Result<RingBuf>> {
        std::future::poll_fn(|cx| self.poll_next(cx)).await
    }

    /// Poll for the next chunk of data; `None` at end of stream.
    pub fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<io::Result<RingBuf>>> {
        self.core.poll_next(cx, self.stream.fd.0)
    }

    /// Stop taking data from the socket, for example while replies back
    /// up, so that TCP pushes back on the peer and the connection holds no
    /// more of the core's buffers. Data the kernel received before the
    /// pause is still returned by [`next`](Self::next); once it is all
    /// out, `next` stays pending until [`resume`](Self::resume).
    pub fn pause(&mut self) {
        self.core.pause();
    }

    /// Take data from the socket again after [`pause`](Self::pause). Poll
    /// the stream afterwards: nothing wakes a paused stream.
    pub fn resume(&mut self) {
        self.core.paused = false;
    }

    /// Whether the stream is paused.
    pub fn is_paused(&self) -> bool {
        self.core.paused
    }
}

/// The receive side shared by [`RecvStream`] and
/// [`RingStream`](crate::io::RingStream): buffers from the core's pool,
/// multishot where the kernel has it.
pub(crate) struct RecvCore {
    pool: Rc<BufPool>,
    /// The core whose pool that is. No other can fill its buffers.
    home: Home,
    /// The place in the queue for a free buffer.
    ticket: Option<Ticket>,
    op: Option<MultiOp>,
    user_op: Option<UserOp>,
    multishot: bool,
    uring: bool,
    delivered: u64,
    eof: bool,
    /// Do not start new receives (see [`RecvStream::pause`]).
    pub(crate) paused: bool,
}

/// How a receive goes on io_uring without a registered buffer ring.
enum UserOp {
    /// Try to receive into this buffer, without waiting for data.
    Receive(Op<Lent>),
    /// Wait for data. This needs no buffer, so idle connections do not take
    /// them away from busy ones.
    Wait(Op<()>),
}

impl RecvCore {
    pub(crate) fn new() -> io::Result<RecvCore> {
        let (home, (pool, uring)) =
            crate::runtime::start_on_driver(|d| (d.pool().cloned(), d.is_uring()))
                .ok_or_else(crate::runtime::no_runtime_error)?;
        let pool = pool.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::Unsupported,
                "no buffer pool: build the runtime with Builder::buffer_ring",
            )
        })?;
        Ok(RecvCore {
            uring,
            multishot: pool.kernel_mode(),
            pool,
            home,
            ticket: None,
            op: None,
            user_op: None,
            delivered: 0,
            eof: false,
            paused: false,
        })
    }

    /// Stop starting receives; an armed multishot receive is cancelled,
    /// and what it already received is still delivered.
    pub(crate) fn pause(&mut self) {
        if !self.paused {
            self.paused = true;
            self.stop_waiting();
            if let Some(op) = self.op.as_mut() {
                op.cancel();
            }
        }
    }

    /// Wait until a buffer comes back to the pool. Pending until then; ready
    /// once if it was this one's turn.
    fn poll_buffer(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        match &self.ticket {
            None => self.ticket = Some(self.pool.waiters.join(0, cx.waker())),
            Some(ticket) if self.pool.waiters.poll(ticket, cx.waker()) == Fate::Waiting => {}
            Some(_) => {
                if let Some(ticket) = self.ticket.take() {
                    self.pool.waiters.leave(ticket);
                }
                return Poll::Ready(());
            }
        }
        Poll::Pending
    }

    /// No longer wait for a buffer.
    fn stop_waiting(&mut self) {
        let Some(ticket) = self.ticket.take() else {
            return;
        };
        if self.pool.waiters.leave(ticket) == Fate::Chosen {
            // A buffer came back, and this one was woken for it: the next in
            // line can have it.
            self.pool.waiters.wake_first();
        }
    }

    /// Poll for the next chunk of data from `fd`; `None` at end of stream.
    pub(crate) fn poll_next(
        &mut self,
        cx: &mut Context<'_>,
        fd: i32,
    ) -> Poll<Option<io::Result<RingBuf>>> {
        if !crate::runtime::at_home(self.home) {
            return Poll::Ready(Some(Err(io::Error::other(
                "a receive stream works only on the runtime it was made on",
            ))));
        }
        // The epoll backend emulates buffer selection; only io_uring without
        // a registered ring has to lend a buffer per receive.
        if !self.pool.kernel_mode() && self.uring {
            return self.poll_user(cx, fd);
        }
        loop {
            if self.eof {
                return Poll::Ready(None);
            }
            if self.op.is_none() {
                if self.paused {
                    return Poll::Pending;
                }
                if self.ticket.is_some() && self.poll_buffer(cx).is_pending() {
                    return Poll::Pending;
                }
                self.delivered = 0;
            }
            let multishot = self.multishot;
            let op = self.op.get_or_insert_with(|| {
                MultiOp::submit(false, |_| {
                    let mut sqe = io_uring_sqe::new(IORING_OP_RECV, fd);
                    sqe.flags = IOSQE_BUFFER_SELECT;
                    sqe.buf_index = BGID;
                    sqe.ioprio = if multishot { IORING_RECV_MULTISHOT } else { 0 };
                    sqe
                })
            });
            let item = match op.poll_next(cx) {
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
                    crate::runtime::count_bytes(res as usize);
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
                    if err == sys::ECANCELED {
                        // Ended by `pause`: stay pending if still paused,
                        // otherwise arm a new receive.
                        self.op = None;
                        continue;
                    }
                    if err == sys::ENOBUFS {
                        // The pool ran dry. That is backpressure, not an
                        // error: re-arm once a buffer comes back. The data
                        // waits in the socket meanwhile. (If some came back
                        // while this result was on its way, the core notices
                        // before it sleeps.)
                        self.op = None;
                        if self.poll_buffer(cx).is_pending() {
                            return Poll::Pending;
                        }
                        continue;
                    }
                    return Poll::Ready(Some(Err(io::Error::from_raw_os_error(err))));
                }
            }
        }
    }

    /// [`poll_next`](Self::poll_next) for io_uring before Linux 5.19: first
    /// try, then wait for data if there is none.
    fn poll_user(&mut self, cx: &mut Context<'_>, fd: i32) -> Poll<Option<io::Result<RingBuf>>> {
        loop {
            if self.eof {
                return Poll::Ready(None);
            }
            match self.user_op.as_mut() {
                None => {
                    if self.paused {
                        return Poll::Pending;
                    }
                    if self.ticket.is_some() && self.poll_buffer(cx).is_pending() {
                        return Poll::Pending;
                    }
                    let Some(bid) = self.pool.take() else {
                        if self.poll_buffer(cx).is_pending() {
                            return Poll::Pending;
                        }
                        continue;
                    };
                    let ptr = self.pool.ptr(bid);
                    let len = self.pool.buf_size() as u32;
                    let lent = Lent {
                        pool: self.pool.clone(),
                        bid,
                    };
                    self.user_op = Some(UserOp::Receive(Op::submit(lent, |_, _| {
                        let mut sqe = io_uring_sqe::new(IORING_OP_RECV, fd);
                        sqe.addr = ptr as u64;
                        sqe.len = len;
                        sqe.op_flags = sys::MSG_DONTWAIT;
                        sqe
                    })));
                }
                Some(UserOp::Receive(op)) => {
                    let Poll::Ready((c, mut lent)) = Pin::new(op).poll(cx) else {
                        return Poll::Pending;
                    };
                    self.user_op = None;
                    match c.result() {
                        Ok(0) => self.eof = true,
                        Ok(n) => {
                            crate::runtime::count_bytes(n as usize);
                            let bid = std::mem::replace(&mut lent.bid, u16::MAX);
                            let off = self.pool.adopt(bid);
                            let buf = RingBuf::new(self.pool.clone(), bid, off, n);
                            return Poll::Ready(Some(Ok(buf)));
                        }
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                            // The buffer goes back while this one waits.
                            drop(lent);
                            self.user_op = Some(UserOp::Wait(Op::submit((), |_, _| {
                                let mut sqe = io_uring_sqe::new(IORING_OP_POLL_ADD, fd);
                                sqe.op_flags = POLLIN;
                                sqe
                            })));
                        }
                        Err(e) => return Poll::Ready(Some(Err(e))),
                    }
                }
                Some(UserOp::Wait(op)) => {
                    let Poll::Ready((c, ())) = Pin::new(op).poll(cx) else {
                        return Poll::Pending;
                    };
                    self.user_op = None;
                    if let Err(e) = c.result() {
                        return Poll::Ready(Some(Err(e)));
                    }
                }
            }
        }
    }
}

impl Drop for RecvCore {
    fn drop(&mut self) {
        self.stop_waiting();
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use crate::driver::NO_BUFFER_RINGS;
    use crate::{spawn, time, Builder, DriverKind};
    use std::time::Duration;

    /// io_uring before Linux 5.19 has no buffer rings, so each receive takes
    /// a buffer along. Connections without data must not: here there are
    /// four of them for each buffer.
    #[test]
    fn idle_connections_leave_the_buffers_to_busy_ones() {
        NO_BUFFER_RINGS.with(|n| n.set(true));
        let rt = Builder::new()
            .driver(DriverKind::IoUring)
            .buffer_ring(2, 64)
            .build();
        NO_BUFFER_RINGS.with(|n| n.set(false));
        let Ok(rt) = rt else { return };
        assert!(!rt.stats().buffer_ring);
        rt.block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let mut clients = Vec::new();
            let mut readers = Vec::new();
            for _ in 0..8 {
                let c = spawn(async move { TcpStream::connect(addr).await.unwrap() });
                let (s, _) = listener.accept().await.unwrap();
                clients.push(c.await.unwrap());
                readers.push(spawn(async move {
                    let mut rx = s.recv_stream().unwrap();
                    let mut got = Vec::new();
                    while let Some(b) = rx.next().await {
                        got.extend_from_slice(&b.unwrap());
                    }
                    got
                }));
            }
            time::sleep(Duration::from_millis(5)).await;
            // Last one first: it is behind all others, which wait for data.
            for (i, c) in clients.into_iter().enumerate().rev() {
                for part in 0..20 {
                    let (r, _) = c.write_all(vec![i as u8; 7 * part + 1]).await;
                    r.unwrap();
                }
                drop(c);
                let reader = readers.pop().unwrap();
                let got = time::timeout(Duration::from_secs(2), reader).await;
                let got = got.expect("idle connections hold all buffers").unwrap();
                assert_eq!(got, vec![i as u8; 7 * 190 + 20]);
            }
        });
        assert_eq!(rt.stats().io_in_flight, 0);
    }
}
