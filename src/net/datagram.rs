//! What UDP and Unix datagram sockets have in common.

use std::sync::atomic::{AtomicU8, Ordering::Relaxed};

use crate::buf::IoBufMut;
use crate::driver::Op;
use crate::runtime::count_messages;
use crate::sys::uring::*;
use crate::BufResult;

/// When to try a receive with a system call before io_uring gets it. That is
/// faster if a datagram is there, as on a busy socket, and in vain if not, as on
/// one that waits for each reply. So it goes by how the last tries went: after
/// each in a row that was in vain, twice as many receives go without.
#[derive(Debug, Default)]
pub(super) struct Tries {
    /// Tries in vain since the last other one.
    vain: AtomicU8,
    /// How many receives go without from here.
    skip: AtomicU8,
}

/// After this many tries in vain, one receive in 64 is still tried.
const MOST_VAIN: u8 = 7;

impl Tries {
    /// Start a receive, after a try if that seems worth it. Tasks on several
    /// cores may do so at the same time. Then a try more or less is no harm.
    pub(super) fn receive<T>(&self, start: impl FnOnce(bool) -> (Op<T>, bool)) -> Op<T> {
        let skip = self.skip.load(Relaxed);
        if skip > 0 {
            self.skip.store(skip - 1, Relaxed);
            return start(false).0;
        }
        let (op, there) = start(true);
        self.note(there);
        op
    }

    /// A datagram was `there`, or the try was in vain.
    fn note(&self, there: bool) {
        // Every burst ends with one in vain. That says nothing yet.
        let vain = match there {
            true => 0,
            false => (self.vain.load(Relaxed) + 1).min(MOST_VAIN),
        };
        self.vain.store(vain, Relaxed);
        self.skip
            .store((1u8 << vain.saturating_sub(1)) - 1, Relaxed);
    }
}

/// Receive one datagram from the connected peer of `fd`.
pub(super) async fn recv<B: IoBufMut>(fd: i32, tries: &Tries, buf: B) -> BufResult<usize, B> {
    let op = tries.receive(|tried| {
        Op::submit_message(buf, tried, |buf, _| {
            let init = buf.bytes_init();
            let mut sqe = io_uring_sqe::new(IORING_OP_RECV, fd);
            // SAFETY: `init <= bytes_total`, so the pointer stays within (or one past) the
            // buffer.
            sqe.addr = unsafe { buf.stable_mut_ptr().add(init) } as u64;
            sqe.len = (buf.bytes_total() - init).min(u32::MAX as usize) as u32;
            sqe
        })
    });
    let (c, mut buf) = op.await;
    match c.result() {
        Ok(n) => {
            count_messages(1);
            let init = buf.bytes_init();
            // SAFETY: the kernel wrote `n` bytes right after the initialised part, and `n`
            // is at most the room we offered.
            unsafe { buf.set_init(init + n as usize) };
            (Ok(n as usize), buf)
        }
        Err(e) => (Err(e), buf),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Whether each of `n` receives was tried first, if a datagram was `there`
    /// or not.
    fn tried(tries: &Tries, n: usize, there: bool) -> Vec<bool> {
        let mut all = Vec::new();
        for _ in 0..n {
            let op = tries.receive(|tried| {
                all.push(tried);
                (
                    Op::submit((), |_, _| io_uring_sqe::new(IORING_OP_NOP, -1)),
                    there,
                )
            });
            drop(op);
        }
        all
    }

    #[test]
    fn a_socket_that_has_to_wait_is_seldom_tried_first() {
        let tries = Tries::default();
        assert!(!tried(&tries, 100, true).contains(&false));
        // One time in between changes nothing.
        assert_eq!(tried(&tries, 1, false), [true]);
        assert!(!tried(&tries, 100, true).contains(&false));

        let waits = tried(&tries, 10_000, false);
        let first: Vec<usize> = (0..10_000).filter(|&i| waits[i]).take(6).collect();
        assert_eq!(first, [0, 1, 3, 7, 15, 31]);
        let count = waits.iter().filter(|t| **t).count();
        assert!((150..170).contains(&count), "{count}");

        // And it is noticed when that changes.
        let busy = tried(&tries, 1000, true);
        assert!(!busy[64..].contains(&false));
    }
}
