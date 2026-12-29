//! What the readiness drivers (epoll, kqueue) believe about a socket must be
//! true. They remember whether it has data or room, and let a task wait for
//! news instead of asking the socket again. If they are wrong, there is no
//! news, and the task waits for ever.

mod common;

use std::io::Write;
use std::time::Duration;

use kinetio::io::{PollStream, RingStream};
use kinetio::net::{TcpListener, TcpStream};
use kinetio::time::{sleep, timeout};
use kinetio::{spawn, yield_now, Builder, DriverKind, Runtime};

// A read that gets less than it has room for has emptied the socket. The
// drivers count on that. It is only right as long as nothing came along with
// that data which will never be news again: the end of the stream, an error,
// or more data behind a byte marked as urgent, where reads stop. In the first
// tests all of those come at once, wherever the reader is at that moment.

/// Room for much more than any peer here sends.
const ROOM: usize = 1000;

#[derive(Clone, Copy, Debug, PartialEq)]
enum By {
    Read,
    PollStream,
    RingStream,
}

enum Reader {
    Read(TcpStream),
    PollStream(PollStream<TcpStream>),
    RingStream(Box<RingStream<TcpStream>>),
}

impl Reader {
    fn new(by: By, s: TcpStream) -> Reader {
        match by {
            By::Read => Reader::Read(s),
            By::PollStream => Reader::PollStream(PollStream::new(s)),
            By::RingStream => Reader::RingStream(Box::new(RingStream::new(s).unwrap())),
        }
    }

    async fn next(&mut self) -> std::io::Result<Vec<u8>> {
        let mut buf = vec![0; ROOM];
        let n = match self {
            Reader::Read(s) => {
                buf.clear();
                let (r, b) = s.read(buf).await;
                return r.map(|_| b);
            }
            Reader::PollStream(s) => s.read(&mut buf).await?,
            Reader::RingStream(s) => s.read(&mut buf).await?,
        };
        buf.truncate(n);
        Ok(buf)
    }
}

/// Where the reader is when the peer acts.
#[derive(Clone, Copy, Debug, PartialEq)]
enum When {
    /// It has not read from this socket yet, so nobody watches that.
    NotStarted,
    /// It waits for data.
    Waiting,
    /// It is busy, and so is the core: nobody has looked at the socket.
    Busy,
    /// It is busy, but the core has looked at the socket meanwhile.
    Away,
}

/// What the reader gets: all the data, and how it ended. `None` if the peer
/// is still there.
type Got = (Vec<u8>, Option<Result<(), std::io::Error>>);

fn runtime(kind: DriverKind) -> Runtime {
    let builder = Builder::new().driver(kind).buffer_ring(8, 4096);
    builder.build().unwrap()
}

/// A connection: the end of a peer without a runtime, and ours.
async fn connect() -> (std::net::TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let client = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    client.set_nodelay(true).unwrap();
    let (server, _) = listener.accept().await.unwrap();
    (client, server)
}

/// Have `peer` do something to a connection, and read `len` bytes from the
/// other side, or up to the end if there are not as many.
fn meet(kind: DriverKind, by: By, when: When, len: usize, peer: Peer) -> Option<Got> {
    let all = async {
        let (mut client, server) = connect().await;
        // It arrives and is never read. That matters when the client closes.
        server.write_all(b"welcome".to_vec()).await.0.unwrap();
        client.peek(&mut [0]).unwrap();
        let mut reader = Reader::new(by, server);
        if when != When::NotStarted {
            client.write_all(b"hello").unwrap();
            assert_eq!(reader.next().await.unwrap(), b"hello");
            // Now it knows that there is no more.
            let more = timeout(Duration::from_millis(1), reader.next()).await;
            assert!(more.is_err(), "{more:?}");
        }
        let act = move || {
            let client = peer(client);
            // For systems that do not deliver at once.
            std::thread::sleep(Duration::from_millis(2));
            client
        };
        let client = match when {
            When::Waiting => spawn(async {
                yield_now().await;
                act()
            }),
            When::NotStarted | When::Busy => {
                let client = act();
                spawn(async { client })
            }
            When::Away => {
                let client = act();
                sleep(Duration::from_millis(1)).await;
                spawn(async { client })
            }
        };
        let mut got = Vec::new();
        let mut end = None;
        while got.len() < len && end.is_none() {
            match reader.next().await {
                Ok(data) if data.is_empty() => end = Some(Ok(())),
                Ok(data) => got.extend(data),
                Err(e) => end = Some(Err(e)),
            }
        }
        drop(client);
        (got, end)
    };
    runtime(kind)
        .block_on(timeout(Duration::from_secs(5), all))
        .ok()
}

/// Returns the socket unless it closed it.
type Peer = fn(std::net::TcpStream) -> Option<std::net::TcpStream>;

/// Run `check` for what comes of `peer`, for all drivers and readers but the
/// `exempt` ones.
fn everywhere(exempt: &[(&str, By)], len: usize, peer: Peer, check: impl Fn(Got)) {
    for (kind, name) in common::drivers() {
        for by in [By::Read, By::PollStream, By::RingStream] {
            if exempt.contains(&(name, by)) {
                continue;
            }
            for when in [When::NotStarted, When::Waiting, When::Busy, When::Away] {
                println!("{name}, {by:?}, {when:?}");
                match meet(kind, by, when, len, peer) {
                    Some(got) => check(got),
                    None => panic!("{name}, {by:?}, {when:?}: waits for ever"),
                }
            }
        }
    }
}

#[test]
fn the_end_comes_with_the_data() {
    let close: Peer = |mut s| {
        s.write_all(b"last words").unwrap();
        s.shutdown(std::net::Shutdown::Write).unwrap();
        Some(s)
    };
    everywhere(&[], usize::MAX, close, |(data, end)| {
        assert_eq!(data, b"last words");
        assert!(matches!(end, Some(Ok(()))));
    });
}

/// Linux sends a reset if a socket is closed with data nobody read.
#[test]
#[cfg(target_os = "linux")]
fn an_error_comes_with_the_data() {
    let reset: Peer = |mut s| {
        s.write_all(b"last words").unwrap();
        None
    };
    everywhere(&[], usize::MAX, reset, |(data, end)| {
        assert_eq!(data, b"last words");
        let error = end.unwrap().unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset);
    });
}

/// If a signal arrives while Linux reads from the place of urgent data, it
/// says that there is nothing, whatever is behind that. A multishot receive
/// believes it and waits until more comes. The end of an earlier ring counts
/// as a signal, so this happens here now and then.
#[cfg(unix)]
const URING_MULTISHOT: (&str, By) = ("io_uring", By::RingStream);

/// A read stops at urgent data, however much there is behind it.
#[test]
#[cfg(unix)]
fn urgent_data_comes_with_the_data() {
    let urgent: Peer = |mut s| {
        s.write_all(b"before").unwrap();
        send_urgent(&s);
        s.write_all(b"after").unwrap();
        Some(s)
    };
    everywhere(&[URING_MULTISHOT], 11, urgent, |(data, end)| {
        assert_eq!(data, b"beforeafter");
        assert!(end.is_none());
    });
    let urgent_first: Peer = |mut s| {
        send_urgent(&s);
        s.write_all(b"after").unwrap();
        send_urgent(&s);
        s.write_all(b"the end").unwrap();
        s.shutdown(std::net::Shutdown::Write).unwrap();
        Some(s)
    };
    everywhere(
        &[URING_MULTISHOT],
        usize::MAX,
        urgent_first,
        |(data, end)| {
            // A second urgent byte turns the first into an ordinary one.
            let data: Vec<u8> = data.into_iter().filter(|b| *b != b'!').collect();
            assert_eq!(data, b"afterthe end");
            assert!(matches!(end, Some(Ok(()))));
        },
    );
}

/// Reads must not wait for ever when a signal arrives in the middle of one.
#[test]
#[cfg(unix)]
fn signals_do_not_hide_what_is_behind_urgent_data() {
    use std::sync::atomic::{AtomicBool, Ordering::*};
    extern "C" {
        fn pthread_self() -> usize;
        fn pthread_kill(thread: usize, signal: i32) -> i32;
        fn signal(signal: i32, handler: extern "C" fn(i32)) -> usize;
    }
    const SIGUSR1: i32 = if cfg!(target_os = "linux") { 10 } else { 30 };
    extern "C" fn ignore(_: i32) {}
    struct Stop<'a>(&'a AtomicBool);
    impl Drop for Stop<'_> {
        fn drop(&mut self) {
            self.0.store(true, Relaxed);
        }
    }

    // SAFETY: the handler does nothing, and nobody else here uses the signal.
    unsafe { signal(SIGUSR1, ignore) };
    // SAFETY: this has no requirements.
    let me = unsafe { pthread_self() };
    let (kind, name) = common::fallback();
    for by in [By::Read, By::PollStream, By::RingStream] {
        let rt = runtime(kind);
        let (mut client, server) = rt.block_on(connect());
        let read = async {
            let mut reader = Reader::new(by, server);
            for round in 0..500 {
                send_urgent(&client);
                client.write_all(b"after").unwrap();
                let mut got = Vec::new();
                while !got.ends_with(b"after") {
                    match timeout(Duration::from_secs(5), reader.next()).await {
                        Ok(data) => got.extend(data.unwrap()),
                        Err(_) => panic!("{name}, {by:?}, {round}: waits for ever"),
                    }
                }
            }
        };
        let over = AtomicBool::new(false);
        std::thread::scope(|s| {
            s.spawn(|| {
                while !over.load(Relaxed) {
                    // SAFETY: this thread ends before that one.
                    unsafe { pthread_kill(me, SIGUSR1) };
                    // Let it get on with its work.
                    let sent = std::time::Instant::now();
                    while sent.elapsed() < Duration::from_micros(10) {
                        std::hint::spin_loop();
                    }
                }
            });
            let _stop = Stop(&over);
            rt.block_on(read);
        });
    }
}

#[cfg(unix)]
fn send_urgent(s: &std::net::TcpStream) {
    use std::os::fd::AsRawFd;
    extern "C" {
        fn send(fd: i32, buf: *const std::ffi::c_void, len: usize, flags: i32) -> isize;
    }
    /// The same on all of them.
    const MSG_OOB: i32 = 1;
    // SAFETY: the buffer is a live byte.
    let n = unsafe { send(s.as_raw_fd(), b"!".as_ptr().cast(), 1, MSG_OOB) };
    assert_eq!(n, 1);
}

/// A read from a Unix socket stops behind data that came with a file.
#[test]
#[cfg(target_os = "linux")]
fn a_file_comes_with_the_data() {
    use kinetio::net::UnixStream;
    use std::os::fd::AsRawFd;

    #[repr(C)]
    struct IoVec {
        base: *const u8,
        len: usize,
    }
    #[repr(C)]
    struct MsgHdr {
        name: *const u8,
        namelen: u32,
        iov: *const IoVec,
        iovlen: usize,
        control: *const Control,
        controllen: usize,
        flags: i32,
    }
    #[repr(C)]
    struct Control {
        len: usize,
        level: i32,
        kind: i32,
        fd: i32,
    }
    extern "C" {
        fn sendmsg(fd: i32, msg: *const MsgHdr, flags: i32) -> isize;
    }
    let send_with_file = |fd: i32, data: &[u8]| {
        let iov = IoVec {
            base: data.as_ptr(),
            len: data.len(),
        };
        let control = Control {
            len: 20,
            level: 1, // SOL_SOCKET
            kind: 1,  // SCM_RIGHTS
            fd,
        };
        let msg = MsgHdr {
            name: std::ptr::null(),
            namelen: 0,
            iov: &iov,
            iovlen: 1,
            control: &control,
            controllen: std::mem::size_of::<Control>(),
            flags: 0,
        };
        // SAFETY: the message leads to live values of the types that the system expects.
        let n = unsafe { sendmsg(fd, &msg, 0) };
        assert_eq!(n, data.len() as isize);
    };
    for (kind, name) in common::drivers() {
        let rt = Builder::new().driver(kind).build().unwrap();
        for waiting in [false, true] {
            rt.block_on(async {
                let (a, b) = UnixStream::pair().unwrap();
                let act = || {
                    send_with_file(a.as_raw_fd(), b"before");
                    send_with_file(a.as_raw_fd(), b"after");
                };
                if !waiting {
                    act();
                }
                let mut read = std::pin::pin!(async {
                    let mut got = Vec::new();
                    while got.len() < 11 {
                        let (r, buf) = b.read(Vec::with_capacity(ROOM)).await;
                        r.unwrap();
                        got.extend(buf);
                    }
                    got
                });
                if waiting {
                    let nothing = timeout(Duration::from_millis(1), read.as_mut()).await;
                    assert!(nothing.is_err());
                    act();
                }
                match timeout(Duration::from_secs(5), read).await {
                    Ok(got) => assert_eq!(got, b"beforeafter"),
                    Err(_) => panic!("{name}: waits for ever"),
                }
            });
        }
    }
}

/// A `PollStream` reads and writes without asking the driver first. The
/// readiness drivers must still know afterwards how things are, or whoever
/// uses the socket in another way waits for something that is there already.
#[test]
fn a_socket_goes_on_working_without_its_poll_stream() {
    for (kind, name) in common::drivers() {
        let rt = Builder::new().driver(kind).build().unwrap();
        let all = async {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let accept = spawn(async move { listener.accept().await.unwrap().0 });
            let client = TcpStream::connect(addr).await.unwrap();
            let mut server = PollStream::new(accept.await.unwrap());

            // It waits for data, and then takes only some of it.
            let writer = spawn(async move {
                sleep(Duration::from_millis(1)).await;
                client.write_all(b"some and more".to_vec()).await.0.unwrap();
                client
            });
            let mut some = [0; 4];
            assert_eq!(server.read(&mut some).await.unwrap(), 4);
            let client = writer.await.unwrap();
            let (r, more) = server.get_ref().read(Vec::with_capacity(100)).await;
            r.unwrap();
            assert_eq!(more, b" and more");

            // It waits for room, and then leaves some.
            let reader = spawn(async move {
                sleep(Duration::from_millis(1)).await;
                let mut left = 32 << 20;
                let mut buf = Vec::with_capacity(1 << 20);
                while left > 0 {
                    let (r, b) = client.read(buf).await;
                    left -= r.unwrap();
                    buf = b;
                    buf.clear();
                }
                client
            });
            server.write_all(&vec![1; 32 << 20]).await.unwrap();
            let client = reader.await.unwrap();
            let server = server.into_inner();
            server.write_all(b"bye".to_vec()).await.0.unwrap();
            let (r, bye) = client.read(Vec::with_capacity(100)).await;
            r.unwrap();
            assert_eq!(bye, b"bye");
        };
        let done = rt.block_on(timeout(Duration::from_secs(10), all));
        assert!(done.is_ok(), "{name}: waits for ever");
    }
}

/// A socket goes to another core as it is, leaves kinetio there, and is
/// closed. Its number is given to the next one, which this core must not
/// take for the one it knew.
#[test]
#[cfg(unix)]
fn a_socket_that_left_on_another_core_is_forgotten_on_all() {
    use std::os::fd::AsRawFd;
    for (kind, name) in common::drivers() {
        runtime(kind).block_on(async {
            let (mut client, server) = connect().await;
            let number = server.as_raw_fd();
            client.write_all(b"hello").unwrap();
            let (n, _) = server.read(Vec::with_capacity(ROOM)).await;
            assert_eq!(n.unwrap(), 5);
            let moved = std::thread::spawn(move || {
                drop(runtime(kind).block_on(async { std::net::TcpStream::from(server) }));
            });
            moved.join().unwrap();

            // Others may be quicker to take the number, so try a few times.
            let peer = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let mut all = Vec::new();
            for _ in 0..20 {
                let connecting = TcpStream::connect(peer.local_addr().unwrap());
                let next = timeout(Duration::from_secs(5), connecting).await;
                let next = next.unwrap_or_else(|_| panic!("{name}: waits for ever"));
                let next = next.unwrap();
                let (mut client, _) = peer.accept().unwrap();
                let found = next.as_raw_fd() == number;
                let read = spawn(async move { next.read(Vec::with_capacity(ROOM)).await.1 });
                yield_now().await;
                client.write_all(b"hello").unwrap();
                let got = timeout(Duration::from_secs(5), read).await;
                let got = got.unwrap_or_else(|_| panic!("{name}: waits for ever"));
                assert_eq!(got.unwrap(), b"hello");
                all.push(client);
                if found {
                    break;
                }
            }
        });
    }
}
