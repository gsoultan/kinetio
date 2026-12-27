//! What `SO_REUSEPORT` does for TCP listeners on Linux, on macOS.
//!
//! macOS lets sockets share a port but gives every connection to the one
//! bound last. So the listeners that [`TcpListener::bind_reuseport`] makes
//! for one address in this process are duplicates of a single socket, and
//! whichever of them accepts a connection gives it to one picked evenly
//! from all, before anything is read from it. One socket, because then a
//! core that is busy holds up nobody: any other that waits accepts in its
//! place. Accepting alone would not do, since the core that wakes first can
//! take most of a burst.
//!
//! [`TcpListener::bind_reuseport`]: super::TcpListener::bind_reuseport

use std::collections::VecDeque;
use std::fmt;
use std::future::{poll_fn, Future};
use std::io;
use std::net::SocketAddr;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll, Waker};

use super::{Fd, TcpStream};
use crate::sys;

type Conn = (TcpStream, SocketAddr);

/// Connections that may wait for one listener. Past this it is not keeping
/// up, and the one that accepts keeps the connection. As much as macOS
/// queues for a socket.
const WAITING: usize = 128;

/// 2^64 divided by the golden ratio, the step of [`Members::pick`].
const STEP: u64 = 0x9E37_79B9_7F4A_7C15;

/// Every shared address of this process. Taken before a group's lock.
static GROUPS: Mutex<Vec<Arc<Group>>> = Mutex::new(Vec::new());

/// Nothing that can panic runs under these locks, and no waker, which could
/// drop a task and with it a listener.
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// The listeners on one address.
struct Group {
    addr: SocketAddr,
    /// What new listeners are duplicated from.
    fd: i32,
    members: Mutex<Members>,
}

impl Drop for Group {
    fn drop(&mut self) {
        sys::close(self.fd);
    }
}

struct Members {
    /// How many listeners there are.
    open: usize,
    /// Those that have accepted: one that never does is given nothing.
    accepting: Vec<Arc<Inbox>>,
    /// Where `pick` is in its sequence.
    turn: u64,
}

impl Members {
    /// The listener for the next connection. Each gets the same share, to
    /// within a few connections, but not in a fixed rotation: clients that
    /// open connections in pairs, one of them short-lived, would then have
    /// all the lasting ones on every other listener.
    fn pick(&mut self) -> Option<&Arc<Inbox>> {
        self.turn = self.turn.wrapping_add(STEP);
        // The top of `turn` as a fraction, times the number of listeners.
        let n = self.accepting.len() as u128;
        self.accepting
            .get(((u128::from(self.turn) * n) >> 64) as usize)
    }
}

/// Connections given to one listener, and the tasks waiting for one.
#[derive(Default)]
struct Inbox(Mutex<Given>);

#[derive(Default)]
struct Given {
    conns: VecDeque<Conn>,
    waiting: Vec<(u64, Waker)>,
    next_id: u64,
    /// The listener is gone.
    closed: bool,
}

impl Inbox {
    /// Leave `conn` here, or hand it back if there is no room or nobody to
    /// take it.
    fn put(&self, conn: Conn) -> Option<Conn> {
        let waiting = {
            let mut given = lock(&self.0);
            if given.closed || given.conns.len() >= WAITING {
                return Some(conn);
            }
            given.conns.push_back(conn);
            // All of them: the first may no longer want it.
            std::mem::take(&mut given.waiting)
        };
        for (_, waker) in waiting {
            waker.wake();
        }
        None
    }
}

/// One `accept` waiting on an inbox. Its waker leaves with it.
struct Wait<'a> {
    inbox: &'a Inbox,
    id: Option<u64>,
}

impl Wait<'_> {
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Conn> {
        // Dropped after the lock: it takes the replaced one's place.
        let mut waker = cx.waker().clone();
        let mut given = lock(&self.inbox.0);
        if let Some(conn) = given.conns.pop_front() {
            return Poll::Ready(conn);
        }
        let id = *self.id.get_or_insert_with(|| {
            given.next_id += 1;
            given.next_id
        });
        match given.waiting.iter_mut().find(|(i, _)| *i == id) {
            Some((_, old)) => std::mem::swap(old, &mut waker),
            None => given.waiting.push((id, waker)),
        }
        Poll::Pending
    }
}

impl Drop for Wait<'_> {
    fn drop(&mut self) {
        if let Some(id) = self.id {
            let mut given = lock(&self.inbox.0);
            let at = given.waiting.iter().position(|(i, _)| *i == id);
            let waker = at.map(|at| given.waiting.swap_remove(at));
            drop(given);
            drop(waker);
        }
    }
}

/// One listener's place in its group.
pub(super) struct Share {
    group: Arc<Group>,
    inbox: Arc<Inbox>,
    accepting: AtomicBool,
}

impl fmt::Debug for Share {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Share").finish_non_exhaustive()
    }
}

impl Share {
    /// A listening socket on `addr` that shares its connections with the
    /// others made here. `open` binds the first.
    pub(super) fn bind(
        addr: SocketAddr,
        open: impl FnOnce() -> io::Result<Fd>,
    ) -> io::Result<(Fd, Share)> {
        let mut groups = lock(&GROUPS);
        let known = groups.iter().find(|g| addr.port() != 0 && g.addr == addr);
        let (fd, group) = match known {
            Some(group) => (Fd(sys::dup(group.fd)?), group.clone()),
            None => {
                let fd = open()?;
                let addr = sys::getsockname(fd.0)?;
                let group = Arc::new(Group {
                    addr,
                    fd: sys::dup(fd.0)?,
                    members: Mutex::new(Members {
                        open: 0,
                        accepting: Vec::new(),
                        turn: 0,
                    }),
                });
                groups.push(group.clone());
                (fd, group)
            }
        };
        lock(&group.members).open += 1;
        let share = Share {
            group,
            inbox: Arc::default(),
            accepting: AtomicBool::new(false),
        };
        Ok((fd, share))
    }

    /// The next connection for this listener. `accept` takes one from the
    /// socket, whoever it is for.
    pub(super) async fn accept<F>(&self, accept: impl Fn() -> F) -> io::Result<Conn>
    where
        F: Future<Output = io::Result<Conn>>,
    {
        if !self.accepting.swap(true, Relaxed) {
            lock(&self.group.members).accepting.push(self.inbox.clone());
        }
        enum Got {
            Accepted(io::Result<Conn>),
            Given(Conn),
        }
        let mut wait = Wait {
            inbox: &self.inbox,
            id: None,
        };
        loop {
            let mut accept = pin!(accept());
            // The accept goes first: once it is pending it holds no
            // connection, so it can be given up for one from the inbox.
            let got = poll_fn(|cx| match accept.as_mut().poll(cx) {
                Poll::Ready(r) => Poll::Ready(Got::Accepted(r)),
                Poll::Pending => wait.poll(cx).map(Got::Given),
            })
            .await;
            match got {
                Got::Given(conn) => return Ok(conn),
                Got::Accepted(conn) => {
                    if let Some(conn) = self.give(conn?) {
                        return Ok(conn);
                    }
                }
            }
        }
    }

    /// Give `conn` to the listener picked for it. Returns it if that is
    /// this one, or one that cannot take it.
    fn give(&self, conn: Conn) -> Option<Conn> {
        let picked = lock(&self.group.members).pick().cloned();
        match picked {
            Some(inbox) if !Arc::ptr_eq(&inbox, &self.inbox) => {
                // This core will not see the descriptor closed, and its
                // number may come back as something else.
                crate::driver::forget_fd(conn.0.fd.0);
                inbox.put(conn)
            }
            _ => Some(conn),
        }
    }
}

impl Drop for Share {
    fn drop(&mut self) {
        {
            let mut groups = lock(&GROUPS);
            let mut members = lock(&self.group.members);
            members.open -= 1;
            members.accepting.retain(|i| !Arc::ptr_eq(i, &self.inbox));
            if members.open == 0 {
                groups.retain(|g| !Arc::ptr_eq(g, &self.group));
            }
        }
        // What it was given and did not take goes to the others; with none
        // left, or no room, it is closed.
        let left = {
            let mut given = lock(&self.inbox.0);
            given.closed = true;
            std::mem::take(&mut given.conns)
        };
        for conn in left {
            drop(self.give(conn));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn listeners_are_picked_evenly() {
        for n in 1..=16 {
            let mut members = Members {
                open: n,
                accepting: (0..n).map(|_| Arc::default()).collect(),
                turn: 0,
            };
            let all = members.accepting.clone();
            // All connections, and only the second of every pair.
            for skip in [0, 1] {
                let mut picked = vec![0usize; n];
                for _ in 0..n * 100 {
                    for _ in 0..skip {
                        members.pick();
                    }
                    let to = members.pick().unwrap();
                    picked[all.iter().position(|i| Arc::ptr_eq(i, to)).unwrap()] += 1;
                }
                assert!(
                    picked.iter().all(|c| (90..=110).contains(c)),
                    "skip {skip}: {picked:?}"
                );
            }
        }
    }
}
