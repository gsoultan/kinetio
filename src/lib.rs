//! # kinetio
//!
//! A thread-per-core async runtime for Linux, built on io_uring and written
//! from scratch with no dependencies. It also runs on macOS (kqueue) and
//! Windows (I/O completion ports) behind the same API.
//!
//! * **Thread-per-core.** Each core is one thread with its own run queue,
//!   io_uring ring, timing wheel and task memory. Tasks never migrate, so they
//!   need not be `Send` and the hot path takes no locks.
//! * **io_uring native.** Every socket operation is an io_uring submission.
//!   A core flushes all its submissions in one `io_uring_enter` per scheduler
//!   tick, and sleeps in the same call when idle.
//! * **Zero allocation after warmup.** Task memory, I/O operation slots,
//!   timers and wakers are all recycled.
//! * **CPU-heavy work has a home.** [`spawn_blocking`] runs closures on a
//!   separate thread pool so they never stall a core.
//!
//! ```no_run
//! use kinetio::net::TcpListener;
//!
//! kinetio::block_on(async {
//!     let listener = TcpListener::bind("127.0.0.1:8080").unwrap();
//!     loop {
//!         let (stream, _) = listener.accept().await.unwrap();
//!         kinetio::spawn(async move {
//!             let mut buf = Vec::with_capacity(4096);
//!             loop {
//!                 let (res, b) = stream.read(buf).await;
//!                 let n = match res { Ok(0) | Err(_) => break, Ok(n) => n };
//!                 let (res, b) = stream.write_all(b).await;
//!                 if res.is_err() { break; }
//!                 buf = b;
//!                 buf.clear();
//!                 let _ = n;
//!             }
//!         });
//!     }
//! });
//! ```

#![warn(missing_docs, missing_debug_implementations, rust_2018_idioms)]
#![deny(unsafe_op_in_unsafe_fn, clippy::undocumented_unsafe_blocks)]
// The library never panics: every failure is an error value, and the
// one-line conveniences that do panic on misuse (`block_on`) say so in their
// docs and have a `try_` twin. Tests may unwrap.
#![cfg_attr(
    not(test),
    deny(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::unreachable,
        clippy::todo,
        clippy::unimplemented
    )
)]

mod atomic_waker;
mod blocking;
pub mod buf;
pub mod buf_ring;
pub mod compat;
mod driver;
pub mod fs;
pub mod future;
pub mod io;
mod join_set;
pub mod net;
mod pool;
mod runtime;
#[cfg(unix)]
pub mod signal;
pub mod sync;
#[doc(hidden)]
pub mod sys;
mod task;
pub mod time;
pub mod topology;
mod trial;
mod wait_list;

pub use blocking::{spawn_blocking, BlockingHandle};
pub use driver::DriverKind;
pub use join_set::JoinSet;
pub use runtime::{
    block_on, current_core, num_cores, spawn, spawn_balanced, spawn_on, stats, try_block_on,
    yield_now, Builder, Runtime, Stats, YieldNow,
};
pub use task::{JoinError, JoinHandle};

#[cfg(feature = "macros")]
pub use kinetio_macros::{main, test};

/// Result type for operations that hand a buffer back to the caller.
pub type BufResult<T, B> = (std::io::Result<T>, B);
