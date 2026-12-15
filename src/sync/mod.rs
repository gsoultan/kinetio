//! Channels for passing values between tasks, on one core or across cores.
//!
//! Both channels work from any thread and any runtime core. Neither takes a
//! lock to pass a value, and neither allocates per message: a oneshot
//! channel is one recycled block, and an mpsc channel is one ring of slots
//! allocated when it is created.

pub mod mpsc;
pub mod oneshot;
