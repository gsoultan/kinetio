//! Echo servers on runtimes that only the `load` test knows.
//!
//! Each is written as its runtime's own examples are. compio and glommio run
//! one thread per core, each with its own listener (SO_REUSEPORT). smol runs
//! its global executor, shared by all threads, like Tokio's.

use std::net::{SocketAddr, TcpListener};
use std::sync::{Arc, Barrier};

use super::{pin_to_cpu, reuseport_listener};

const BUF: usize = 4096;

pub(crate) const ALL: [&str; 3] = ["compio", "glommio", "smol"];

pub(crate) fn name(rt: &str) -> Option<&'static str> {
    match rt {
        "compio" => Some("compio (io_uring, per core)"),
        "glommio" => Some("glommio (io_uring, per core)"),
        "smol" => Some("smol (epoll, global executor)"),
        _ => None,
    }
}

/// Serve for as long as the process lives. `ready` has one place for each core.
pub(crate) fn serve(
    rt: &str,
    workers: usize,
    addr: SocketAddr,
    first: TcpListener,
    ready: Arc<Barrier>,
) {
    if rt == "smol" {
        return smol_server(workers, first, ready);
    }
    let mut first = Some(first);
    for core in 0..workers {
        let l = first.take().unwrap_or_else(|| reuseport_listener(addr));
        l.set_nonblocking(true).unwrap();
        let (ready, glommio) = (ready.clone(), rt == "glommio");
        std::thread::spawn(move || {
            if glommio {
                glommio_core(core, l, &ready);
            } else {
                compio_core(core, l, &ready);
            }
        });
    }
}

fn compio_core(core: usize, l: TcpListener, ready: &Barrier) {
    use compio::io::{AsyncRead, AsyncWriteExt};
    let _ = pin_to_cpu(core);
    let rt = compio::runtime::Runtime::new().unwrap();
    rt.block_on(async move {
        let l = compio::net::TcpListener::from_std(l).unwrap();
        ready.wait();
        while let Ok((mut s, _)) = l.accept().await {
            s.set_nodelay(true).unwrap();
            compio::runtime::spawn(async move {
                let mut buf = Vec::with_capacity(BUF);
                loop {
                    buf.clear();
                    let compio::BufResult(n, b) = s.read(buf).await;
                    if !matches!(n, Ok(1..)) {
                        break;
                    }
                    let compio::BufResult(r, b) = s.write_all(b).await;
                    if r.is_err() {
                        break;
                    }
                    buf = b;
                }
            })
            .detach();
        }
    });
}

fn glommio_core(core: usize, l: TcpListener, ready: &Barrier) {
    use futures_lite::{AsyncReadExt, AsyncWriteExt};
    use std::os::fd::{FromRawFd, IntoRawFd};
    let placement = glommio::Placement::Fixed(core);
    let ex = glommio::LocalExecutorBuilder::new(placement)
        .make()
        .unwrap();
    ex.run(async move {
        // SAFETY: the descriptor is a listener that nothing else owns.
        let l = unsafe { glommio::net::TcpListener::from_raw_fd(l.into_raw_fd()) };
        ready.wait();
        while let Ok(mut s) = l.accept().await {
            s.set_nodelay(true).unwrap();
            glommio::spawn_local(async move {
                let mut buf = vec![0; BUF];
                while let Ok(n @ 1..) = s.read(&mut buf).await {
                    if s.write_all(&buf[..n]).await.is_err() {
                        break;
                    }
                }
            })
            .detach();
        }
    });
}

fn smol_server(workers: usize, first: TcpListener, ready: Arc<Barrier>) {
    use smol::io::{AsyncReadExt, AsyncWriteExt};
    // Its threads, and the one that waits for I/O, share the server's cores.
    stay_on_first_cpus(workers);
    std::env::set_var("SMOL_THREADS", workers.to_string());
    std::thread::spawn(move || {
        smol::block_on(async move {
            let l = smol::Async::new(first).unwrap();
            for _ in 0..workers {
                let ready = ready.clone();
                smol::unblock(move || ready.wait()).detach();
            }
            while let Ok((s, _)) = l.accept().await {
                let mut s = smol::net::TcpStream::from(s);
                s.set_nodelay(true).unwrap();
                smol::spawn(async move {
                    let mut buf = vec![0; BUF];
                    while let Ok(n @ 1..) = s.read(&mut buf).await {
                        if s.write_all(&buf[..n]).await.is_err() {
                            break;
                        }
                    }
                })
                .detach();
            }
        })
    });
}

/// Let this thread, and those it starts from now on, run on the first `n` CPUs.
fn stay_on_first_cpus(n: usize) {
    extern "C" {
        fn sched_setaffinity(pid: i32, size: usize, mask: *const u64) -> i32;
    }
    let mask: u64 = (1 << n) - 1;
    // SAFETY: the kernel reads 8 bytes from `mask`, which is that long.
    assert_eq!(unsafe { sched_setaffinity(0, 8, &mask) }, 0);
}
