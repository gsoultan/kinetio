//! `TcpListener::bind_reuseport`: listeners on one port share its
//! connections, wherever the option exists.
#![cfg(unix)]

use std::io::Read;
use std::net::{SocketAddr, TcpStream as StdStream};
use std::sync::mpsc;
use std::time::Duration;

use kinetio::net::TcpListener;
#[cfg(target_os = "macos")]
use kinetio::time::timeout;
use kinetio::{spawn, Builder};

const CORES: usize = 4;
const CONNECTIONS: usize = 64;

fn connect(addr: SocketAddr) -> StdStream {
    let s = StdStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    s
}

/// The number the serving core sends on a new connection.
fn core_of(s: &mut StdStream) -> usize {
    let mut b = [0u8; 1];
    s.read_exact(&mut b).unwrap();
    b[0] as usize
}

/// Run `f` against `CORES` cores, each accepting on its own listener and
/// sending its number on every connection.
fn with_server(f: impl FnOnce(SocketAddr)) {
    let first = TcpListener::bind_reuseport("127.0.0.1:0").unwrap();
    let addr = first.local_addr().unwrap();
    let first = std::sync::Mutex::new(Some(first));
    let (ready, started) = mpsc::channel();
    let (stop, stopped) = kinetio::sync::oneshot::channel::<()>();
    let stopped = std::sync::Mutex::new(Some(stopped));
    std::thread::scope(|scope| {
        let server = scope.spawn(|| {
            Builder::new()
                .workers(CORES)
                .pin_cores(false)
                .run(|core| {
                    let ready = ready.clone();
                    let mine = (core == 0).then(|| first.lock().unwrap().take().unwrap());
                    let stopped = (core == 0).then(|| stopped.lock().unwrap().take().unwrap());
                    async move {
                        let l = mine.unwrap_or_else(|| TcpListener::bind_reuseport(addr).unwrap());
                        assert_eq!(l.local_addr().unwrap(), addr);
                        spawn(async move {
                            ready.send(()).unwrap();
                            loop {
                                let (s, _) = l.accept().await.unwrap();
                                spawn(async move {
                                    s.write_all(vec![core as u8]).await.0.unwrap();
                                    // Held open until the client is done.
                                    let _ = s.read(Vec::with_capacity(1)).await;
                                });
                            }
                        });
                        if let Some(stopped) = stopped {
                            let _ = stopped.await;
                        }
                    }
                })
                .unwrap();
        });
        for _ in 0..CORES {
            started.recv_timeout(Duration::from_secs(10)).unwrap();
        }
        // Until every core waits in its first accept.
        std::thread::sleep(Duration::from_millis(50));
        f(addr);
        stop.send(()).unwrap();
        server.join().unwrap();
    });
}

fn assert_spread(served: [usize; CORES]) {
    println!("served per core: {served:?}");
    assert_eq!(served.iter().sum::<usize>(), CONNECTIONS);
    assert!(served.iter().all(|&n| n > 0), "served per core: {served:?}");
    // macOS does not spread them, so kinetio does, and evenly.
    #[cfg(target_os = "macos")]
    assert!(
        served.iter().all(|n| (12..=20).contains(n)),
        "served per core: {served:?}"
    );
}

#[test]
fn connections_opened_together_reach_every_core() {
    with_server(|addr| {
        let mut clients: Vec<_> = (0..CONNECTIONS).map(|_| connect(addr)).collect();
        let mut served = [0; CORES];
        for c in &mut clients {
            served[core_of(c)] += 1;
        }
        assert_spread(served);
    });
}

#[test]
fn connections_opened_one_by_one_reach_every_core() {
    with_server(|addr| {
        let mut clients = Vec::new();
        let mut served = [0; CORES];
        for _ in 0..CONNECTIONS {
            let mut c = connect(addr);
            served[core_of(&mut c)] += 1;
            clients.push(c);
        }
        assert_spread(served);
    });
}

/// A listener that closes, or never accepts, holds nothing up.
#[cfg(target_os = "macos")]
#[test]
fn listeners_that_do_not_accept_get_nothing() {
    kinetio::Runtime::new().unwrap().block_on(async {
        let idle = TcpListener::bind_reuseport("127.0.0.1:0").unwrap();
        let addr = idle.local_addr().unwrap();
        let busy = TcpListener::bind_reuseport(addr).unwrap();
        let leaving = TcpListener::bind_reuseport(addr).unwrap();
        // It has waited for a connection once, so it is given some.
        let none = timeout(Duration::from_millis(1), leaving.accept()).await;
        assert!(none.is_err());

        let clients: Vec<_> = (0..20).map(|_| connect(addr)).collect();
        let accept = || timeout(Duration::from_secs(5), busy.accept());
        let mut got = Vec::new();
        for _ in 0..10 {
            got.push(accept().await.unwrap().unwrap());
        }
        // What the other was given and did not take comes back.
        drop(leaving);
        for _ in 10..20 {
            got.push(accept().await.unwrap().unwrap());
        }
        let mut peers: Vec<_> = got.iter().map(|(_, peer)| *peer).collect();
        let mut locals: Vec<_> = clients.iter().map(|c| c.local_addr().unwrap()).collect();
        peers.sort();
        locals.sort();
        assert_eq!(peers, locals);
        drop(idle);
    });
}

/// Every task waiting on a listener is woken by a connection given to it.
#[cfg(target_os = "macos")]
#[test]
fn several_tasks_accept_on_one_listener() {
    kinetio::Runtime::new().unwrap().block_on(async {
        let a = std::rc::Rc::new(TcpListener::bind_reuseport("127.0.0.1:0").unwrap());
        let addr = a.local_addr().unwrap();
        let b = std::rc::Rc::new(TcpListener::bind_reuseport(addr).unwrap());
        let tasks: Vec<_> = [&a, &b, &a, &b]
            .into_iter()
            .map(|l| {
                let l = l.clone();
                spawn(async move { l.accept().await.unwrap().1 })
            })
            .collect();
        kinetio::time::sleep(Duration::from_millis(5)).await;
        let _clients: Vec<_> = (0..4).map(|_| connect(addr)).collect();
        for t in tasks {
            timeout(Duration::from_secs(5), t).await.unwrap().unwrap();
        }
    });
}

/// The port is free again once the last listener is gone, and a listener
/// handed out as a std one keeps working.
#[cfg(target_os = "macos")]
#[test]
fn the_port_is_released_with_the_last_listener() {
    use std::os::fd::{FromRawFd, IntoRawFd};
    let a = TcpListener::bind_reuseport("127.0.0.1:0").unwrap();
    let addr = a.local_addr().unwrap();
    let b = TcpListener::bind_reuseport(addr).unwrap();
    drop(a);
    // SAFETY: `into_raw_fd` hands over sole ownership of an open listener.
    let b = unsafe { std::net::TcpListener::from_raw_fd(b.into_raw_fd()) };
    b.set_nonblocking(false).unwrap();
    let _client = connect(addr);
    b.accept().unwrap();
    drop(b);
    assert!(StdStream::connect(addr).is_err());
}
