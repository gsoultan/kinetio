//! Channels for passing values between tasks, on one core or across cores,
//! and core-local coordination ([`Semaphore`], [`Notify`],
//! [`CancellationToken`]).
//!
//! Both channels work from any thread and any runtime core. Neither takes a
//! lock to pass a value, and neither allocates per message: a oneshot
//! channel is one recycled block, and an mpsc channel is one ring of slots
//! allocated when it is created.

mod local;
pub mod mpsc;
pub mod oneshot;

pub use local::{
    Acquire, AcquireError, CancellationToken, Cancelled, DropGuard, Notified, Notify, Semaphore,
    SemaphorePermit,
};
