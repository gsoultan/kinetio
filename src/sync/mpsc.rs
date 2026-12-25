//! A bounded multi-producer, single-consumer channel.
//!
//! Values travel through a fixed ring of slots allocated when the channel
//! is created, so sending and receiving never allocate. Senders claim slots
//! with one compare-and-swap, which also tells them whether the receiver
//! is waiting, so a send costs one atomic read-modify-write and wakes the
//! receiver only when it is actually waiting. Senders that find the ring full wait in a queue that is only
//! touched on that slow path.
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
use std::collections::VecDeque;
use std::fmt;
use std::future::Future;
use std::mem::MaybeUninit;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::*};
use std::sync::{Arc, Mutex};
use std::task::{ready, Context, Poll, Waker};

use crate::atomic_waker::AtomicWaker;

/// Keeps the producers' and the consumer's hot counters on separate cache
/// lines.
#[repr(align(128))]
struct Padded<T>(T);

struct Slot<T> {
    /// `pos` when free for the sender claiming `pos`; `pos + 1` once that
    /// sender has written it.
    seq: AtomicUsize,
    value: UnsafeCell<MaybeUninit<T>>,
}

/// Low bit of `tail`: the receiver found the ring empty and waits.
const RX_WAITING: usize = 1;

struct Chan<T> {
    /// Next position to claim, shifted left by one, plus `RX_WAITING`.
    tail: Padded<AtomicUsize>,
    /// Receiver only.
    head: Padded<Cell<usize>>,
    slots: Box<[Slot<T>]>,
    mask: usize,
    senders: AtomicUsize,
    rx_closed: AtomicBool,
    rx_waker: AtomicWaker,
    /// Senders waiting for room, by ticket. Slow path only.
    tx_waiters: Mutex<VecDeque<(u64, Waker)>>,
    tx_waiting: AtomicUsize,
    /// Hands out the tickets that name entries in `tx_waiters`.
    next_ticket: AtomicU64,
}

// SAFETY: values only move through the slots (a sender writes a slot it claimed, the receiver
// reads it after the slot's sequence says it is full), so `T: Send` is enough. `head` is a
// `Cell` touched only by the single `Receiver`, whose methods all take `&mut self`.
unsafe impl<T: Send> Send for Chan<T> {}
// SAFETY: see `Send` above.
unsafe impl<T: Send> Sync for Chan<T> {}

/// Create a channel holding up to `capacity` values (rounded up to a power
/// of two, and at least 2: with a single slot, "written" and "free again"
/// would look the same to the ring).
///
/// # Panics
/// If `capacity` is 0.
pub fn channel<T>(capacity: usize) -> (Sender<T>, Receiver<T>) {
    assert!(capacity > 0, "mpsc capacity must be at least 1");
    let cap = capacity.next_power_of_two().max(2);
    let slots = (0..cap)
        .map(|i| Slot {
            seq: AtomicUsize::new(i),
            value: UnsafeCell::new(MaybeUninit::uninit()),
        })
        .collect();
    let chan = Arc::new(Chan {
        tail: Padded(AtomicUsize::new(0)),
        head: Padded(Cell::new(0)),
        slots,
        mask: cap - 1,
        senders: AtomicUsize::new(1),
        rx_closed: AtomicBool::new(false),
        rx_waker: AtomicWaker::new(),
        tx_waiters: Mutex::new(VecDeque::new()),
        tx_waiting: AtomicUsize::new(0),
        next_ticket: AtomicU64::new(0),
    });
    (Sender { chan: chan.clone() }, Receiver { chan })
}

impl<T> Chan<T> {
    /// Claim a slot and write `value`, or hand it back if the ring is full.
    fn push(&self, value: T) -> Result<(), T> {
        let mut t = self.tail.0.load(Relaxed);
        loop {
            let pos = t >> 1;
            let slot = &self.slots[pos & self.mask];
            // SeqCst against `tx_waiting` (see `notify_tx`); a plain load
            // on x86.
            let seq = slot.seq.load(SeqCst);
            let diff = seq.wrapping_sub(pos) as isize;
            if diff == 0 {
                // Claiming the slot also clears RX_WAITING: if it was set,
                // waking the receiver is now our job.
                match self.tail.0.compare_exchange_weak(
                    t,
                    pos.wrapping_add(1) << 1,
                    SeqCst,
                    Relaxed,
                ) {
                    Ok(_) => {
                        // SAFETY: winning the compare-exchange gave this sender exclusive
                        // ownership of the slot until it publishes `seq` below, and the slot is
                        // empty (its sequence was `pos`).
                        unsafe { (*slot.value.get()).write(value) };
                        slot.seq.store(pos.wrapping_add(1), Release);
                        if t & RX_WAITING != 0 {
                            self.rx_waker.wake();
                        }
                        return Ok(());
                    }
                    Err(actual) => t = actual,
                }
            } else if diff < 0 {
                return Err(value);
            } else {
                t = self.tail.0.load(Relaxed);
            }
        }
    }

    /// Receiver only, with its waker registered. Mark the receiver as
    /// waiting unless a value has been claimed since `head`. Returns false
    /// if one has: it is on its way and nobody will wake us for it.
    fn set_rx_waiting(&self) -> bool {
        let head = self.head.0.get();
        let mut t = self.tail.0.load(Relaxed);
        loop {
            if t >> 1 != head {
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
        let slot = &self.slots[pos & self.mask];
        if slot.seq.load(Acquire) != pos.wrapping_add(1) {
            return None;
        }
        // SAFETY: the slot's sequence is `pos + 1` (Acquire), so its sender finished writing
        // the value; only the receiver reads it, once, before marking the slot free.
        let v = unsafe { (*slot.value.get()).assume_init_read() };
        // SeqCst for the same reason as in `push`, against `tx_waiting`.
        slot.seq
            .swap(pos.wrapping_add(self.mask).wrapping_add(1), SeqCst);
        self.head.0.set(pos.wrapping_add(1));
        Some(v)
    }

    /// After a receive made room: wake one waiting sender.
    #[inline]
    fn notify_tx(&self) {
        if self.tx_waiting.load(SeqCst) == 0 {
            return;
        }
        let w = {
            let mut q = self.tx_waiters.lock().unwrap_or_else(|e| e.into_inner());
            let w = q.pop_front();
            self.tx_waiting.store(q.len(), SeqCst);
            w
        };
        if let Some((_, w)) = w {
            w.wake();
        }
    }

    /// Take the waiter with `ticket` out of the queue. Returns false if it
    /// was no longer there: a receive woke it.
    fn dequeue(&self, ticket: u64) -> bool {
        let mut q = self.tx_waiters.lock().unwrap_or_else(|e| e.into_inner());
        match q.iter().position(|(t, _)| *t == ticket) {
            Some(i) => {
                q.remove(i);
                self.tx_waiting.store(q.len(), SeqCst);
                true
            }
            None => false,
        }
    }

    fn wake_all_tx(&self) {
        let ws: Vec<Waker> = {
            let mut q = self.tx_waiters.lock().unwrap_or_else(|e| e.into_inner());
            self.tx_waiting.store(0, SeqCst);
            q.drain(..).map(|(_, w)| w).collect()
        };
        for w in ws {
            w.wake();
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
        if self.chan.rx_closed.load(Relaxed) {
            return Err(TrySendError::Closed(value));
        }
        match self.chan.push(value) {
            Ok(()) => Ok(()),
            Err(v) => Err(TrySendError::Full(v)),
        }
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
        self.chan.rx_closed.load(Acquire)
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
            self.chan.rx_waker.wake();
        }
    }
}

/// Future returned by [`Sender::send`].
#[must_use = "futures do nothing unless polled"]
pub struct Sending<'a, T> {
    tx: &'a Sender<T>,
    value: Option<T>,
    /// Our ticket in the waiter queue, once we have queued.
    ticket: Option<u64>,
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
        // Polled again after it finished: nothing left to send.
        let Some(mut value) = this.value.take() else {
            return Poll::Pending;
        };
        for attempt in 0..2 {
            match this.tx.try_send(value) {
                Ok(()) => {
                    turn.done();
                    // Leave the queue. If a receive already took us out,
                    // its wake was for the room we just used.
                    if let Some(t) = this.ticket.take() {
                        chan.dequeue(t);
                    }
                    return Poll::Ready(Ok(()));
                }
                Err(TrySendError::Closed(v)) => {
                    if let Some(t) = this.ticket.take() {
                        chan.dequeue(t);
                    }
                    return Poll::Ready(Err(SendError(v)));
                }
                Err(TrySendError::Full(v)) => value = v,
            }
            if attempt == 0 {
                // Queue the waker (once: refresh it if we are still in
                // line), then look again so a receive that made room in
                // between is not missed.
                let mut q = chan.tx_waiters.lock().unwrap_or_else(|e| e.into_inner());
                let entry = this
                    .ticket
                    .and_then(|t| q.iter_mut().find(|(id, _)| *id == t));
                match entry {
                    Some((_, w)) => {
                        if !w.will_wake(cx.waker()) {
                            *w = cx.waker().clone();
                        }
                    }
                    None => {
                        let t = *this
                            .ticket
                            .get_or_insert_with(|| chan.next_ticket.fetch_add(1, Relaxed));
                        q.push_back((t, cx.waker().clone()));
                    }
                }
                chan.tx_waiting.store(q.len(), SeqCst);
            }
        }
        this.value = Some(value);
        Poll::Pending
    }
}

impl<T> Drop for Sending<'_, T> {
    fn drop(&mut self) {
        if let Some(t) = self.ticket {
            if self.value.is_some() && !self.tx.chan.dequeue(t) {
                // A receive woke us for room we will not use: pass it on.
                self.tx.chan.notify_tx();
            }
        }
    }
}

/// Receives values. There is one; it can move between threads.
pub struct Receiver<T> {
    chan: Arc<Chan<T>>,
}

impl<T> Receiver<T> {
    /// Take a value if one is ready. `Err(())` means every sender is gone
    /// and the ring is empty.
    #[allow(clippy::result_unit_err)]
    pub fn try_recv(&mut self) -> Result<Option<T>, ()> {
        match self.chan.pop() {
            Some(v) => {
                self.chan.notify_tx();
                Ok(Some(v))
            }
            None if self.chan.senders.load(Acquire) == 0 => match self.chan.pop() {
                Some(v) => Ok(Some(v)),
                None => Err(()),
            },
            None => Ok(None),
        }
    }

    /// Wait for the next value. `None` once every sender is gone and the
    /// ring is empty.
    pub fn recv(&mut self) -> Recv<'_, T> {
        Recv { rx: self }
    }

    /// Poll for the next value.
    pub fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Option<T>> {
        let turn = ready!(crate::runtime::poll_turn(cx));
        if let Ok(v) = self.try_recv() {
            if let Some(v) = v {
                turn.done();
                return Poll::Ready(Some(v));
            }
        } else {
            return Poll::Ready(None);
        }
        self.chan.rx_waker.register(cx.waker());
        if !self.chan.set_rx_waiting() {
            // A sender claimed a slot and is still writing it. It saw no
            // waiting receiver, so it will not wake us: look again soon.
            return match self.try_recv() {
                Ok(Some(v)) => {
                    turn.done();
                    Poll::Ready(Some(v))
                }
                Ok(None) => {
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
                Err(()) => Poll::Ready(None),
            };
        }
        // Senders that dropped before our waker was registered.
        match self.try_recv() {
            Ok(Some(v)) => {
                turn.done();
                Poll::Ready(Some(v))
            }
            Ok(None) => Poll::Pending,
            Err(()) => Poll::Ready(None),
        }
    }

    /// Stop accepting values. Waiting senders get their values back.
    pub fn close(&mut self) {
        self.chan.rx_closed.store(true, SeqCst);
        self.chan.wake_all_tx();
    }
}

impl<T> Drop for Receiver<T> {
    fn drop(&mut self) {
        self.close();
        while self.chan.pop().is_some() {}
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
