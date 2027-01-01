//! A bounded multi-producer, single-consumer channel.
//!
//! Values travel through a fixed ring of slots allocated when the channel
//! is created, so sending and receiving never allocate. Senders claim slots
//! with one compare-and-swap, which also tells them whether the receiver
//! is waiting or gone, so a send costs one atomic read-modify-write and
//! wakes the receiver only when it is actually waiting. Senders that find
//! the ring full wait in a queue that is only touched on that slow path.
//!
//! ```
//! # kinetio::block_on(async {
//! let (tx, mut rx) = kinetio::sync::mpsc::channel(64);
//! kinetio::spawn(async move {
//!     for i in 0..10 {
//!         tx.send(i).await.unwrap();
//!     }
//! });
//! let mut sum = 0;
//! while let Some(v) = rx.recv().await {
//!     sum += v;
//! }
//! assert_eq!(sum, 45);
//! # });
//! ```

use std::cell::{Cell, UnsafeCell};
use std::fmt;
use std::future::Future;
use std::mem::MaybeUninit;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::*};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{ready, Context, Poll, Waker};

use crate::atomic_waker::AtomicWaker;
use crate::wait_list::{Fate, Ticket, Waiting};

/// Keeps the producers' and the consumer's hot counters on separate cache
/// lines.
#[repr(align(128))]
struct Padded<T>(T);

struct Slot<T> {
    /// The position this slot is free for, or, once that position's sender
    /// has written it, that plus `WRITTEN`.
    seq: AtomicUsize,
    value: UnsafeCell<MaybeUninit<T>>,
}

/// Positions in the endless sequence of values count in steps of this. That
/// leaves the low bits free for flags, and all counting may wrap around.
const STEP: usize = 4;
/// In `Slot::seq`: the value is there.
const WRITTEN: usize = 1;
/// In `Chan::tail`: the receiver found the ring empty and waits.
const RX_WAITING: usize = 1;
/// In `Chan::tail`: no more values will come, because the receiver is gone
/// or refuses them, or because every sender is gone. Nothing can be claimed
/// after this is set.
const CLOSED: usize = 2;

struct Chan<T> {
    /// Next position to claim, plus `RX_WAITING` and `CLOSED`.
    tail: Padded<AtomicUsize>,
    /// Next position to receive. Receiver only.
    head: Padded<Cell<usize>>,
    slots: Box<[Slot<T>]>,
    mask: usize,
    senders: AtomicUsize,
    rx_waker: AtomicWaker,
    /// Senders waiting for room. Slow path only.
    tx_waiters: Mutex<Waiting>,
    /// Whether there are any.
    tx_waiting: AtomicBool,
}

// SAFETY: values only move through the slots (a sender writes a slot it claimed, the receiver
// reads it after the slot's sequence says it is full), so `T: Send` is enough. `head` is a
// `Cell` touched only by the single `Receiver`, whose methods all take `&mut self`.
unsafe impl<T: Send> Send for Chan<T> {}
// SAFETY: see `Send` above.
unsafe impl<T: Send> Sync for Chan<T> {}

/// Create a channel holding up to `capacity` values, rounded up to a power
/// of two and at least 2.
///
/// # Panics
/// If there cannot be a ring that large, as `Vec::with_capacity`.
pub fn channel<T>(capacity: usize) -> (Sender<T>, Receiver<T>) {
    let most = 1 << (usize::BITS - 3);
    let cap = capacity.clamp(2, most).next_power_of_two();
    let slots = (0..cap)
        .map(|i| Slot {
            seq: AtomicUsize::new(i * STEP),
            value: UnsafeCell::new(MaybeUninit::uninit()),
        })
        .collect();
    let chan = Arc::new(Chan {
        tail: Padded(AtomicUsize::new(0)),
        head: Padded(Cell::new(0)),
        slots,
        mask: cap - 1,
        senders: AtomicUsize::new(1),
        rx_waker: AtomicWaker::new(),
        tx_waiters: Mutex::new(Waiting::new()),
        tx_waiting: AtomicBool::new(false),
    });
    (Sender { chan: chan.clone() }, Receiver { chan })
}

impl<T> Chan<T> {
    #[inline]
    fn slot(&self, pos: usize) -> &Slot<T> {
        &self.slots[(pos / STEP) & self.mask]
    }

    /// Claim a slot and write `value`, or hand it back if the ring is full
    /// or closed.
    fn push(&self, value: T) -> Result<(), TrySendError<T>> {
        let mut t = self.tail.0.load(Relaxed);
        loop {
            if t & CLOSED != 0 {
                return Err(TrySendError::Closed(value));
            }
            let pos = t & !RX_WAITING;
            let slot = self.slot(pos);
            // SeqCst against `tx_waiting` (see `notify_tx`); a plain load
            // on x86.
            let seq = slot.seq.load(SeqCst);
            if seq == pos {
                // Claiming the slot also clears RX_WAITING: if it was set,
                // waking the receiver is now our job.
                match self
                    .tail
                    .0
                    .compare_exchange_weak(t, pos.wrapping_add(STEP), SeqCst, Relaxed)
                {
                    Ok(_) => {
                        // SAFETY: winning the compare-exchange gave this sender exclusive
                        // ownership of the slot until it publishes `seq` below, and the slot is
                        // empty (its sequence was `pos`).
                        unsafe { (*slot.value.get()).write(value) };
                        slot.seq.store(pos | WRITTEN, Release);
                        if t & RX_WAITING != 0 {
                            self.rx_waker.wake();
                        }
                        return Ok(());
                    }
                    Err(actual) => t = actual,
                }
            } else if (seq.wrapping_sub(pos) as isize) < 0 {
                return Err(TrySendError::Full(value));
            } else {
                t = self.tail.0.load(Relaxed);
            }
        }
    }

    /// Receiver only, with its waker registered. Mark the receiver as
    /// waiting. Returns false if there is no point: a value has been claimed
    /// since `head`, or none will come any more. Nobody would wake us then.
    fn set_rx_waiting(&self) -> bool {
        let head = self.head.0.get();
        let mut t = self.tail.0.load(Relaxed);
        loop {
            if t & !RX_WAITING != head {
                return false;
            }
            if t & RX_WAITING != 0 {
                return true;
            }
            match self
                .tail
                .0
                .compare_exchange_weak(t, t | RX_WAITING, SeqCst, Relaxed)
            {
                Ok(_) => return true,
                Err(actual) => t = actual,
            }
        }
    }

    /// Receiver only.
    fn pop(&self) -> Option<T> {
        let pos = self.head.0.get();
        let slot = self.slot(pos);
        if slot.seq.load(Acquire) != pos | WRITTEN {
            return None;
        }
        // SAFETY: the slot's sequence is that of a written `pos` (Acquire), so its sender
        // finished writing the value; only the receiver reads it, once, before marking the slot
        // free.
        let v = unsafe { (*slot.value.get()).assume_init_read() };
        // SeqCst for the same reason as in `push`, against `tx_waiting`.
        let free = pos.wrapping_add((self.mask + 1) * STEP);
        slot.seq.swap(free, SeqCst);
        self.head.0.set(pos.wrapping_add(STEP));
        Some(v)
    }

    /// Receiver only. Whether the ring is empty and stays so.
    fn ended(&self) -> bool {
        self.tail.0.load(Acquire) & !RX_WAITING == self.head.0.get() | CLOSED
    }

    /// Let nobody claim a slot any more.
    fn close(&self) {
        let t = self.tail.0.fetch_or(CLOSED, SeqCst);
        if t & RX_WAITING != 0 {
            self.rx_waker.wake();
        }
    }

    fn lock_waiters(&self) -> MutexGuard<'_, Waiting> {
        // Nothing inside can panic while the lock is held.
        self.tx_waiters.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// After a receive made room: wake one waiting sender.
    #[inline]
    fn notify_tx(&self) {
        if self.tx_waiting.load(SeqCst) {
            self.wake_tx();
        }
    }

    /// Wake the sender that has waited longest. Returns whether there was
    /// one.
    #[cold]
    fn wake_tx(&self) -> bool {
        let first = {
            let mut waiters = self.lock_waiters();
            let first = waiters.choose_first();
            self.tx_waiting.store(!waiters.is_empty(), SeqCst);
            first
        };
        first.map(Waker::wake).is_some()
    }

    /// Wait for room. `again`: ahead of all others.
    fn join_waiters(&self, waker: &Waker, again: bool) -> Ticket {
        let waker = waker.clone();
        let mut waiters = self.lock_waiters();
        self.tx_waiting.store(true, SeqCst);
        waiters.join(1, waker, again)
    }

    fn leave_waiters(&self, ticket: Ticket) -> Fate {
        let (fate, waker) = {
            let mut waiters = self.lock_waiters();
            let left = waiters.leave(ticket);
            self.tx_waiting.store(!waiters.is_empty(), SeqCst);
            left
        };
        drop(waker);
        fate
    }

    /// What became of a sender that waits. As long as it does, wake `waker`.
    fn poll_waiter(&self, ticket: &Ticket, waker: &Waker) -> Fate {
        let (fate, other) = self.lock_waiters().fate(ticket, waker);
        if !other {
            return fate;
        }
        let new = waker.clone();
        let old = self.lock_waiters().replace_waker(ticket, new);
        drop(old);
        let (fate, _) = self.lock_waiters().fate(ticket, waker);
        fate
    }

    /// Receiver only, after `close`: drop every value in the ring, and those
    /// that senders are writing to it right now. Nobody else would before the
    /// last sender is gone, and a sender may itself wait for its value to
    /// be dropped.
    fn drain(&self) {
        let mut idle = 0;
        while !self.ended() {
            if let Some(value) = self.pop() {
                crate::task::contain(|| drop(value));
                idle = 0;
                continue;
            }
            // A sender has claimed the slot and is about to write it, which
            // takes it a few instructions, unless its thread was stopped in
            // the middle. Then make sure that it can run.
            idle += 1;
            match idle {
                0..=100 => std::hint::spin_loop(),
                101..=110 => std::thread::yield_now(),
                _ => std::thread::sleep(std::time::Duration::from_micros(50)),
            }
        }
    }
}

impl<T> Drop for Chan<T> {
    fn drop(&mut self) {
        while self.pop().is_some() {}
    }
}

/// Error from [`Sender::send`]: the receiver is gone. Holds the value.
#[derive(PartialEq, Eq)]
pub struct SendError<T>(pub T);

impl<T> fmt::Debug for SendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SendError(..)")
    }
}

impl<T> fmt::Display for SendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("channel closed")
    }
}

impl<T> std::error::Error for SendError<T> {}

/// Error from [`Sender::try_send`]. Holds the value.
#[derive(PartialEq, Eq)]
pub enum TrySendError<T> {
    /// The ring is full.
    Full(T),
    /// The receiver is gone.
    Closed(T),
}

impl<T> fmt::Debug for TrySendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TrySendError::Full(_) => f.write_str("Full(..)"),
            TrySendError::Closed(_) => f.write_str("Closed(..)"),
        }
    }
}

impl<T> fmt::Display for TrySendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TrySendError::Full(_) => f.write_str("channel full"),
            TrySendError::Closed(_) => f.write_str("channel closed"),
        }
    }
}

impl<T> std::error::Error for TrySendError<T> {}

/// Sends values. Clone it for more producers; it can move between threads.
pub struct Sender<T> {
    chan: Arc<Chan<T>>,
}

impl<T> Sender<T> {
    /// Send `value` without waiting.
    pub fn try_send(&self, value: T) -> Result<(), TrySendError<T>> {
        self.chan.push(value)
    }

    /// Send `value`, waiting for room if the ring is full.
    pub fn send(&self, value: T) -> Sending<'_, T> {
        Sending {
            tx: self,
            value: Some(value),
            ticket: None,
        }
    }

    /// Whether the receiver is gone.
    pub fn is_closed(&self) -> bool {
        self.chan.tail.0.load(Acquire) & CLOSED != 0
    }

    /// The most values the ring holds.
    pub fn capacity(&self) -> usize {
        self.chan.mask + 1
    }
}

impl<T> Clone for Sender<T> {
    fn clone(&self) -> Self {
        self.chan.senders.fetch_add(1, Relaxed);
        Sender {
            chan: self.chan.clone(),
        }
    }
}

impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        if self.chan.senders.fetch_sub(1, AcqRel) == 1 {
            // Last sender: let the receiver see the end.
            self.chan.close();
        }
    }
}

/// Future returned by [`Sender::send`].
#[must_use = "futures do nothing unless polled"]
pub struct Sending<'a, T> {
    tx: &'a Sender<T>,
    value: Option<T>,
    /// The place in the queue, while it waits.
    ticket: Option<Ticket>,
}

impl<T> Unpin for Sending<'_, T> {}

impl<T> std::fmt::Debug for Sending<'_, T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Sending").finish_non_exhaustive()
    }
}

impl<T> Future for Sending<'_, T> {
    type Output = Result<(), SendError<T>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = &mut *self;
        let chan = &*this.tx.chan;
        let turn = ready!(crate::runtime::poll_turn(cx));
        let mut again = false;
        if let Some(ticket) = &this.ticket {
            let fate = chan.poll_waiter(ticket, cx.waker());
            if fate == Fate::Waiting {
                // There may be room, but then another one was woken for it.
                return Poll::Pending;
            }
            if let Some(ticket) = this.ticket.take() {
                chan.leave_waiters(ticket);
            }
            again = fate == Fate::Chosen;
        }
        // Polled again after it finished: nothing left to send.
        let Some(value) = this.value.take() else {
            return Poll::Pending;
        };
        let value = match chan.push(value) {
            Ok(()) => {
                turn.message();
                return Poll::Ready(Ok(()));
            }
            Err(TrySendError::Closed(v)) => return Poll::Ready(Err(SendError(v))),
            Err(TrySendError::Full(v)) => v,
        };
        // Get in line, then look again, so a receive that made room in
        // between is not missed.
        let ticket = chan.join_waiters(cx.waker(), again);
        let result = match chan.push(value) {
            Ok(()) => {
                turn.message();
                Ok(())
            }
            Err(TrySendError::Closed(v)) => Err(SendError(v)),
            Err(TrySendError::Full(v)) => {
                this.value = Some(v);
                this.ticket = Some(ticket);
                return Poll::Pending;
            }
        };
        if chan.leave_waiters(ticket) == Fate::Chosen {
            // More room, on top of what we just used.
            chan.notify_tx();
        }
        Poll::Ready(result)
    }
}

impl<T> Drop for Sending<'_, T> {
    fn drop(&mut self) {
        let Some(ticket) = self.ticket.take() else {
            return;
        };
        let chan = &*self.tx.chan;
        if chan.leave_waiters(ticket) == Fate::Chosen {
            // A receive woke us for room we will not use: pass it on.
            chan.notify_tx();
        }
    }
}

/// Receives values. There is one; it can move between threads.
pub struct Receiver<T> {
    chan: Arc<Chan<T>>,
}

impl<T> Receiver<T> {
    /// Take a value if one is ready. `Err(())` means that the ring is empty
    /// and no value will come any more: every sender is gone, or
    /// [`close`](Self::close) was called.
    #[allow(clippy::result_unit_err)]
    pub fn try_recv(&mut self) -> Result<Option<T>, ()> {
        let taken = self.take();
        if let Ok(Some(_)) = taken {
            crate::runtime::count_messages(1);
        }
        taken
    }

    fn take(&mut self) -> Result<Option<T>, ()> {
        match self.chan.pop() {
            Some(v) => {
                self.chan.notify_tx();
                Ok(Some(v))
            }
            None if self.chan.ended() => Err(()),
            None => Ok(None),
        }
    }

    /// Wait for the next value. `None` once the ring is empty and no value
    /// will come any more: every sender is gone, or [`close`](Self::close)
    /// was called.
    pub fn recv(&mut self) -> Recv<'_, T> {
        Recv { rx: self }
    }

    /// Poll for the next value.
    pub fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Option<T>> {
        let turn = ready!(crate::runtime::poll_turn(cx));
        for registered in [false, true] {
            match self.take() {
                Ok(Some(v)) => {
                    turn.message();
                    return Poll::Ready(Some(v));
                }
                Ok(None) => {}
                Err(()) => return Poll::Ready(None),
            }
            if !registered {
                self.chan.rx_waker.register(cx.waker());
                if self.chan.set_rx_waiting() {
                    // Whoever sends or closes from now on wakes us.
                    return Poll::Pending;
                }
            }
        }
        // A sender claimed a slot and is still writing it. It saw no
        // waiting receiver, so it will not wake us: look again soon.
        cx.waker().wake_by_ref();
        Poll::Pending
    }

    /// Stop accepting values. Waiting senders get their values back. What is
    /// in the ring can still be received.
    pub fn close(&mut self) {
        self.chan.close();
        while self.chan.wake_tx() {}
    }
}

impl<T> Drop for Receiver<T> {
    fn drop(&mut self) {
        self.close();
        self.chan.drain();
    }
}

/// Future returned by [`Receiver::recv`].
#[must_use = "futures do nothing unless polled"]
pub struct Recv<'a, T> {
    rx: &'a mut Receiver<T>,
}

impl<T> std::fmt::Debug for Recv<'_, T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Recv").finish_non_exhaustive()
    }
}

impl<T> Future for Recv<'_, T> {
    type Output = Option<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        self.rx.poll_recv(cx)
    }
}

impl<T> fmt::Debug for Sender<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("mpsc::Sender").finish_non_exhaustive()
    }
}

impl<T> fmt::Debug for Receiver<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("mpsc::Receiver").finish_non_exhaustive()
    }
}
