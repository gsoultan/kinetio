//! Process signals as an async stream (Unix).
//!
//! ```no_run
//! use kinetio::signal::{self, Signal};
//!
//! fn main() -> std::io::Result<()> {
//!     // Before any other thread starts, so every thread inherits it.
//!     signal::block(&[Signal::Interrupt, Signal::Terminate])?;
//!     kinetio::try_block_on(async {
//!         let mut signals = signal::Signals::new(&[Signal::Interrupt, Signal::Terminate])?;
//!         let sig = signals.recv().await?;
//!         println!("shutting down on {sig:?}");
//!         Ok(())
//!     })?
//! }
//! ```
//!
//! [`block`] takes the signals away from their default action (which for
//! these ends the process) so that only a [`Signals`] sees them, and no
//! signal handler runs on an arbitrary thread. Call it on the main thread
//! before starting the runtime or any other thread.
//!
//! On Linux the signals are blocked and read from a `signalfd`; on macOS
//! they are set to be ignored and watched with kqueue's `EVFILT_SIGNAL`,
//! which records them even so. Either way the wait goes through the core's
//! own I/O driver (io_uring, epoll or kqueue): no thread, no allocation per
//! signal, and nothing from `libc`.

use std::fmt;
use std::io;
use std::pin::Pin;

use crate::driver::Op;
use crate::sys::{self, uring::*};

/// A signal [`Signals`] can wait for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Signal {
    /// `SIGINT`: Ctrl-C.
    Interrupt,
    /// `SIGTERM`: a polite request to stop.
    Terminate,
    /// `SIGHUP`: the terminal went away; often "reload configuration".
    Hangup,
    /// `SIGQUIT`: Ctrl-\.
    Quit,
    /// `SIGUSR1`.
    User1,
    /// `SIGUSR2`.
    User2,
    /// `SIGPIPE`.
    Pipe,
    /// `SIGWINCH`: the terminal was resized.
    WindowChange,
    /// `SIGCHLD`: a child process stopped or ended. (On macOS kqueue does
    /// not report it while it is ignored, so prefer waiting on the child.)
    Child,
}

impl Signal {
    /// The signal's number on this system.
    pub fn number(self) -> i32 {
        match self {
            Signal::Interrupt => sys::SIGINT,
            Signal::Terminate => sys::SIGTERM,
            Signal::Hangup => sys::SIGHUP,
            Signal::Quit => sys::SIGQUIT,
            Signal::User1 => sys::SIGUSR1,
            Signal::User2 => sys::SIGUSR2,
            Signal::Pipe => sys::SIGPIPE,
            Signal::WindowChange => sys::SIGWINCH,
            Signal::Child => sys::SIGCHLD,
        }
    }

    /// The signal with number `n`, if it is one of these.
    pub fn from_number(n: i32) -> Option<Signal> {
        [
            Signal::Interrupt,
            Signal::Terminate,
            Signal::Hangup,
            Signal::Quit,
            Signal::User1,
            Signal::User2,
            Signal::Pipe,
            Signal::WindowChange,
            Signal::Child,
        ]
        .into_iter()
        .find(|s| s.number() == n)
    }
}

fn numbers(signals: &[Signal]) -> ([i32; 16], usize) {
    let mut out = [0; 16];
    let mut n = 0;
    for s in signals {
        if let Some(slot) = out.get_mut(n) {
            *slot = s.number();
            n += 1;
        }
    }
    (out, n)
}

/// Take `signals` away from their default action, on the calling thread and
/// every thread it starts afterwards, so that only a [`Signals`] sees them.
///
/// Call it on the main thread before starting any other thread (including
/// a runtime's cores and the blocking pool). On Linux it blocks the signals
/// (the thread mask is inherited); on macOS it sets them to be ignored
/// (which is process-wide), as kqueue still reports ignored signals.
pub fn block(signals: &[Signal]) -> io::Result<()> {
    let (nums, n) = numbers(signals);
    sys::block_signals(nums.get(..n).unwrap_or_default())
}

/// Delivered signals, received one at a time.
///
/// Create it on the core that will wait; like a socket it stays there.
pub struct Signals {
    source: i32,
    wait: Option<Op<()>>,
}

impl fmt::Debug for Signals {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Signals").finish_non_exhaustive()
    }
}

impl Signals {
    /// Watch `signals`. Call [`block`] with them first (see there).
    pub fn new(signals: &[Signal]) -> io::Result<Signals> {
        let (nums, n) = numbers(signals);
        let source = sys::signal_source(nums.get(..n).unwrap_or_default())?;
        Ok(Signals { source, wait: None })
    }

    /// The next signal. Signals that arrive while nobody waits are kept
    /// (several deliveries of one signal may be reported once).
    pub async fn recv(&mut self) -> io::Result<Signal> {
        loop {
            if let Some(n) = sys::signal_take(self.source)? {
                if let Some(sig) = Signal::from_number(n) {
                    return Ok(sig);
                }
                continue;
            }
            let fd = self.source;
            let op = self.wait.get_or_insert_with(|| {
                Op::submit((), |_, _| {
                    let mut sqe = io_uring_sqe::new(IORING_OP_POLL_ADD, fd);
                    sqe.op_flags = POLLIN;
                    sqe
                })
            });
            let (c, ()) =
                std::future::poll_fn(|cx| std::future::Future::poll(Pin::new(&mut *op), cx)).await;
            self.wait = None;
            c.result()?;
            // Let other tasks run before looking again: should a wait ever
            // complete at once with nothing to take, this loop still cannot
            // keep the core to itself. Signals are rare; this costs little.
            crate::yield_now().await;
        }
    }
}

impl Drop for Signals {
    fn drop(&mut self) {
        // Cancel a pending wait before the descriptor goes.
        self.wait = None;
        crate::driver::close_fd(self.source);
    }
}
