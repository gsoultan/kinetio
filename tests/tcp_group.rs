//! `TcpGroup`: one listener per core, connections steered to the listener of
//! the CPU that received them. Linux only.
#![cfg(target_os = "linux")]

use std::io::{ErrorKind, Read, Write};
use std::net::{TcpListener as StdListener, TcpStream as StdStream};
use std::os::fd::{FromRawFd, IntoRawFd};
use std::time::Duration;

use kinetio::net::{TcpGroup, TcpListener};
use kinetio::Builder;

fn into_std(l: TcpListener) -> StdListener {
    // SAFETY: `into_raw_fd` hands over sole ownership of an open listener.
    let l = unsafe { StdListener::from_raw_fd(l.into_raw_fd()) };
    l.set_nonblocking(true).unwrap();
    l
}

#[test]
fn group_binds_every_listener_to_one_port() {
    let group = TcpGroup::bind("127.0.0.1:0", &[0, 1, 2]).unwrap();
    let addr = group.local_addr();
    assert_ne!(addr.port(), 0);
    assert_eq!(group.len(), 3);
    assert!(!group.is_empty());
    for i in 0..3 {
        assert_eq!(group.take(i).unwrap().local_addr().unwrap(), addr);
    }
    assert!(group.take(1).is_err(), "a listener can be taken once");
    assert!(group.take(3).is_err(), "out of range");
    assert!(TcpGroup::bind("127.0.0.1:0", &[]).is_err());
    // A port in use fails, and closes what was opened.
    let held = StdListener::bind("127.0.0.1:0").unwrap();
    let e = TcpGroup::bind(held.local_addr().unwrap(), &[0, 1]).unwrap_err();
    assert_eq!(e.kind(), ErrorKind::AddrInUse);
}

#[test]
fn group_closes_untaken_listeners() {
    let group = TcpGroup::bind("127.0.0.1:0", &[0, 1]).unwrap();
    let addr = group.local_addr();
    drop(group.take(0).unwrap());
    drop(group);
    // Every listener is closed, so nobody answers.
    let e = StdStream::connect(addr).unwrap_err();
    assert_eq!(e.kind(), ErrorKind::ConnectionRefused);
}

/// Connect from a thread pinned to each CPU in turn: the connection must
/// reach the listener for that CPU (on loopback the receiving CPU is the
/// sender's).
fn check_steering(cpus: &[usize]) {
    let group = TcpGroup::bind("127.0.0.1:0", cpus).unwrap();
    let addr = group.local_addr();
    let listeners: Vec<_> = (0..cpus.len())
        .map(|i| into_std(group.take(i).unwrap()))
        .collect();
    for (i, &cpu) in cpus.iter().enumerate() {
        let conns = std::thread::spawn(move || {
            kinetio::sys::pin_to_cpu(cpu).ok()?;
            Some((0..5).map(|_| StdStream::connect(addr).unwrap()).collect())
        });
        let conns: Option<Vec<_>> = conns.join().unwrap();
        if conns.is_none() {
            eprintln!("cannot pin to CPU {cpu}; skipping");
            continue;
        }
        for (j, l) in listeners.iter().enumerate() {
            let n = std::iter::from_fn(|| l.accept().ok()).count();
            let want = if i == j { 5 } else { 0 };
            assert_eq!(n, want, "listener {j}, connections from CPU {cpu}");
        }
    }
}

#[test]
fn group_steers_by_receiving_cpu() {
    let cpus = kinetio::topology::cpus();
    check_steering(&cpus);
    if cpus.len() >= 2 {
        let reversed: Vec<usize> = cpus.iter().rev().copied().collect();
        check_steering(&reversed);
        // A group for one CPU: connections from the others still arrive,
        // through the hash.
        let group = TcpGroup::bind("127.0.0.1:0", &cpus[..1]).unwrap();
        let addr = group.local_addr();
        let l = into_std(group.take(0).unwrap());
        let other = cpus[1];
        let c = std::thread::spawn(move || {
            let _ = kinetio::sys::pin_to_cpu(other);
            StdStream::connect(addr).unwrap()
        });
        let _c = c.join().unwrap();
        l.accept().unwrap();
    }
}

#[test]
fn group_gives_every_core_its_own_connections() {
    const PER_CPU: usize = 4;
    let builder = Builder::new().workers(kinetio::topology::cpus().len().clamp(1, 4));
    let cpus = builder.core_cpus();
    let group = TcpGroup::bind("127.0.0.1:0", &cpus).unwrap();
    let addr = group.local_addr();
    let clients: Vec<_> = (0..PER_CPU * cpus.len())
        .map(|c| {
            let cpu = cpus[c % cpus.len()];
            std::thread::spawn(move || {
                let pinned = kinetio::sys::pin_to_cpu(cpu).is_ok();
                let mut s = StdStream::connect(addr).unwrap();
                s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
                for r in 0..100u8 {
                    s.write_all(&[c as u8, r]).unwrap();
                    let mut buf = [0u8; 2];
                    s.read_exact(&mut buf).unwrap();
                    assert_eq!(buf, [c as u8, r]);
                }
                pinned
            })
        })
        .collect();
    let served = builder
        .run(|core| {
            let listener = group.take(core).unwrap();
            async move {
                let mut tasks = Vec::new();
                while let Ok(r) =
                    kinetio::time::timeout(Duration::from_millis(500), listener.accept()).await
                {
                    let (s, _) = r.unwrap();
                    tasks.push(kinetio::spawn(async move {
                        let mut buf = Vec::with_capacity(64);
                        loop {
                            buf.clear();
                            let (r, b) = s.read(buf).await;
                            if r.unwrap() == 0 {
                                break;
                            }
                            let (r, b) = s.write_all(b).await;
                            r.unwrap();
                            buf = b;
                        }
                    }));
                }
                let n = tasks.len();
                for t in tasks {
                    t.await.unwrap();
                }
                n
            }
        })
        .unwrap();
    let mut pinned = true;
    for c in clients {
        pinned &= c.join().unwrap();
    }
    assert_eq!(served.iter().sum::<usize>(), PER_CPU * served.len());
    if pinned {
        assert!(served.iter().all(|&n| n == PER_CPU), "{served:?}");
    }
}
