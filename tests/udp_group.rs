//! Sharing one UDP port between cores: `UdpSocket::bind_reuseport` and
//! `UdpGroup`, which steers each datagram to the socket of the CPU that
//! received it. Linux only: elsewhere the kernel does not spread datagrams.
#![cfg(target_os = "linux")]

use std::net::UdpSocket as StdUdp;
use std::os::fd::{FromRawFd, IntoRawFd};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use kinetio::net::{UdpGroup, UdpSocket};
use kinetio::Builder;

fn into_std(s: UdpSocket) -> StdUdp {
    // SAFETY: `into_raw_fd` hands over sole ownership of an open UDP socket.
    let s = unsafe { StdUdp::from_raw_fd(s.into_raw_fd()) };
    s.set_read_timeout(Some(Duration::from_millis(200)))
        .unwrap();
    s
}

#[test]
fn reuseport_sockets_share_a_port() {
    let a = UdpSocket::bind_reuseport("127.0.0.1:0").unwrap();
    let addr = a.local_addr().unwrap();
    let b = UdpSocket::bind_reuseport(addr).unwrap();
    assert_eq!(b.local_addr().unwrap(), addr);
    // Without the option the port is taken.
    assert!(UdpSocket::bind(addr).is_err());

    // Every datagram reaches exactly one of the two.
    let (a, b) = (into_std(a), into_std(b));
    let client = StdUdp::bind("127.0.0.1:0").unwrap();
    for i in 0..20u8 {
        client.send_to(&[i], addr).unwrap();
    }
    let mut got = Vec::new();
    for s in [&a, &b] {
        let mut buf = [0u8; 4];
        while let Ok(n) = s.recv(&mut buf) {
            assert_eq!(n, 1);
            got.push(buf[0]);
        }
    }
    got.sort();
    assert_eq!(got, (0..20).collect::<Vec<_>>());
}

#[test]
fn group_binds_every_socket_to_one_port() {
    let group = UdpGroup::bind("127.0.0.1:0", &[0, 1, 2]).unwrap();
    let addr = group.local_addr();
    assert_ne!(addr.port(), 0);
    assert_eq!(group.len(), 3);
    for i in 0..3 {
        assert_eq!(group.take(i).unwrap().local_addr().unwrap(), addr);
    }
    assert!(group.take(1).is_err(), "a socket can be taken once");
    assert!(group.take(3).is_err(), "out of range");
    assert!(UdpGroup::bind("127.0.0.1:0", &[]).is_err());
}

#[test]
fn group_closes_untaken_sockets() {
    let group = UdpGroup::bind("127.0.0.1:0", &[0, 1]).unwrap();
    let addr = group.local_addr();
    drop(group.take(0).unwrap());
    drop(group);
    // Every socket is closed, so a plain bind gets the port back.
    UdpSocket::bind(addr).unwrap();
}

/// Send from a thread pinned to each CPU in turn: the datagram must reach
/// the group's socket for that CPU (on loopback the receiving CPU is the
/// sender's).
fn check_steering(cpus: &[usize]) {
    let group = UdpGroup::bind("127.0.0.1:0", cpus).unwrap();
    let addr = group.local_addr();
    let socks: Vec<StdUdp> = (0..cpus.len())
        .map(|i| into_std(group.take(i).unwrap()))
        .collect();
    for (i, &cpu) in cpus.iter().enumerate() {
        let sent = std::thread::spawn(move || {
            if kinetio::sys::pin_to_cpu(cpu).is_err() {
                return false;
            }
            let c = StdUdp::bind("127.0.0.1:0").unwrap();
            for _ in 0..5 {
                c.send_to(&[i as u8], addr).unwrap();
            }
            true
        })
        .join()
        .unwrap();
        if !sent {
            eprintln!("cannot pin to CPU {cpu}; skipping");
            continue;
        }
        let mut buf = [0u8; 4];
        for _ in 0..5 {
            let n = socks[i]
                .recv(&mut buf)
                .expect("datagram not steered to its CPU's socket");
            assert_eq!(&buf[..n], &[i as u8]);
        }
        for (j, s) in socks.iter().enumerate() {
            s.set_nonblocking(true).unwrap();
            assert!(
                s.recv(&mut buf).is_err(),
                "socket {j} got CPU {cpu}'s datagram"
            );
            s.set_nonblocking(false).unwrap();
        }
    }
}

#[test]
fn group_steers_by_receiving_cpu() {
    let cpus = kinetio::topology::cpus();
    // Consecutive CPUs use the short program; the rest the jump table.
    check_steering(&cpus);
    if cpus.len() >= 2 {
        let reversed: Vec<usize> = cpus.iter().rev().copied().collect();
        check_steering(&reversed);
    }
}

#[test]
fn group_falls_back_to_hash_for_other_cpus() {
    let cpus = kinetio::topology::cpus();
    if cpus.len() < 2 {
        return;
    }
    // A group for the first CPU only: datagrams from the others still
    // arrive, through the hash.
    let group = UdpGroup::bind("127.0.0.1:0", &cpus[..1]).unwrap();
    let addr = group.local_addr();
    let sock = into_std(group.take(0).unwrap());
    let other = cpus[1];
    std::thread::spawn(move || {
        let _ = kinetio::sys::pin_to_cpu(other);
        StdUdp::bind("127.0.0.1:0")
            .unwrap()
            .send_to(b"x", addr)
            .unwrap();
    })
    .join()
    .unwrap();
    let mut buf = [0u8; 4];
    assert_eq!(sock.recv(&mut buf).unwrap(), 1);
}

#[test]
fn every_core_serves_its_own_socket() {
    let builder = Builder::new().workers(kinetio::topology::cpus().len().clamp(1, 4));
    let cpus = builder.core_cpus();
    let group = UdpGroup::bind("127.0.0.1:0", &cpus).unwrap();
    let addr = group.local_addr();
    let served = AtomicUsize::new(0);
    const CLIENTS: usize = 8;
    const REQUESTS: usize = 200;

    let clients = std::thread::spawn(move || {
        let threads: Vec<_> = (0..CLIENTS)
            .map(|c| {
                let cpu = cpus[c % cpus.len()];
                std::thread::spawn(move || {
                    let _ = kinetio::sys::pin_to_cpu(cpu);
                    let s = StdUdp::bind("127.0.0.1:0").unwrap();
                    s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
                    let mut buf = [0u8; 16];
                    for r in 0..REQUESTS {
                        let msg = [c as u8, r as u8];
                        // UDP may drop; retry a lost request.
                        loop {
                            s.send_to(&msg, addr).unwrap();
                            if let Ok(n) = s.recv(&mut buf) {
                                if buf[..n] == msg {
                                    break;
                                }
                            }
                        }
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
    });

    let per_core = builder
        .run(|core| {
            let socket = group.take(core).unwrap();
            let served = &served;
            async move {
                let mut n = 0usize;
                let mut buf = Vec::with_capacity(64);
                loop {
                    buf.clear();
                    let recv =
                        kinetio::time::timeout(Duration::from_millis(500), socket.recv_from(buf));
                    let Ok((res, b)) = recv.await else { break };
                    let (_, peer) = res.unwrap();
                    let (res, b) = socket.send_to(b, peer).await;
                    res.unwrap();
                    buf = b;
                    n += 1;
                    served.fetch_add(1, Ordering::Relaxed);
                }
                n
            }
        })
        .unwrap();
    clients.join().unwrap();
    assert!(served.load(Ordering::Relaxed) >= CLIENTS * REQUESTS);
    if per_core.len() > 1 {
        // Clients run on every core's CPU, so every core served some.
        assert!(per_core.iter().all(|&n| n > 0), "{per_core:?}");
    }
}
