//! Whether to try a receive at once or to wait for data first.

use std::sync::atomic::{AtomicU8, Ordering::Relaxed};

use crate::driver::Op;

/// When to try a receive at once, although the last one has emptied the
/// socket, and not to wait for data first. That is faster if there is some
/// again, as on a busy core, and in vain if not, as on a socket that waits for
/// each reply. So it goes by how the last tries went: after each in a row that
/// was in vain, twice as many receives go without.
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
    /// Whether to try the receive that starts now. If so, [`note`](Self::note)
    /// how that went. Tasks on several cores may ask at the same time. Then a
    /// try more or less is no harm.
    #[inline]
    pub(super) fn wanted(&self) -> bool {
        let skip = self.skip.load(Relaxed);
        if skip > 0 {
            self.skip.store(skip - 1, Relaxed);
        }
        skip == 0
    }

    /// Data was `there`, or the try was in vain.
    #[inline]
    pub(super) fn note(&self, there: bool) {
        // Every burst ends with one in vain. That says nothing yet.
        let vain = match there {
            true => 0,
            false => (self.vain.load(Relaxed) + 1).min(MOST_VAIN),
        };
        self.vain.store(vain, Relaxed);
        self.skip
            .store((1u8 << vain.saturating_sub(1)) - 1, Relaxed);
    }

    /// Start to receive a datagram, after a system call that tries it if that
    /// is `wanted`.
    pub(super) fn receive<T>(&self, start: impl FnOnce(bool) -> (Op<T>, bool)) -> Op<T> {
        let tried = self.wanted();
        let (op, there) = start(tried);
        if tried {
            self.note(there);
        }
        op
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sys::uring::*;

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
