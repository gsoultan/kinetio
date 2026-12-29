//! Core-local coordination: [`Semaphore`], [`Notify`] and
//! [`CancellationToken`].
//!
//! On a thread-per-core runtime, tasks that share one of these run on the
//! same core, so they need no atomics or locks: each is a reference-counted
//! cell, and none is `Send`. To coordinate across cores, use the channels in
//! [`sync`](crate::sync).
//!
//! Waiting takes one small record per waiter, only when it has to wait, and
//! the records are reused, so after warmup it allocates nothing. Waking is
//! FIFO, and joining, waking and giving up cost the same however many wait.

use std::cell::{Cell, RefCell};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::rc::{Rc, Weak};
use std::task::{Context, Poll};

use crate::wait_list::{Fate, Ticket, WaitList};

// ---------------------------------------------------------------------------
// Semaphore

/// Returned by [`Semaphore::acquire`] after [`Semaphore::close`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AcquireError(());

impl fmt::Display for AcquireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("semaphore closed")
    }
}

impl std::error::Error for AcquireError {}

#[derive(Debug)]
struct SemInner {
    permits: Cell<usize>,
    closed: Cell<bool>,
    waiters: WaitList,
}

impl SemInner {
    /// Hand permits to waiters at the front, in order, while they fit.
    fn grant(&self) {
        while let Some(want) = self.waiters.first_wants() {
            let Some(rest) = self.permits.get().checked_sub(want) else {
                return;
            };
            self.permits.set(rest);
            self.waiters.wake_first();
        }
    }

    fn release(&self, n: usize) {
        self.permits.set(self.permits.get().saturating_add(n));
        self.grant();
    }
}

/// A counting semaphore for tasks on one core: limit how many run a section
/// at once (for example, connections per SMTP server).
///
/// Clones share the same permits.
#[derive(Debug, Clone)]
pub struct Semaphore {
    inner: Rc<SemInner>,
}

/// Permits held from a [`Semaphore`]; returned when dropped.
#[derive(Debug)]
#[must_use = "permits are released as soon as this is dropped"]
pub struct SemaphorePermit {
    sem: Rc<SemInner>,
    n: usize,
}

impl SemaphorePermit {
    /// Keep the permits: they are not returned on drop.
    pub fn forget(mut self) {
        self.n = 0;
    }

    /// How many permits this holds.
    pub fn count(&self) -> usize {
        self.n
    }
}

impl Drop for SemaphorePermit {
    fn drop(&mut self) {
        if self.n > 0 {
            self.sem.release(self.n);
        }
    }
}

impl Semaphore {
    /// A semaphore with `permits` permits.
    pub fn new(permits: usize) -> Semaphore {
        Semaphore {
            inner: Rc::new(SemInner {
                permits: Cell::new(permits),
                closed: Cell::new(false),
                waiters: WaitList::default(),
            }),
        }
    }

    /// Permits free right now.
    pub fn available_permits(&self) -> usize {
        self.inner.permits.get()
    }

    /// Add `n` permits.
    pub fn add_permits(&self, n: usize) {
        self.inner.release(n);
    }

    /// Wait for one permit.
    pub fn acquire(&self) -> Acquire<'_> {
        self.acquire_many(1)
    }

    /// Wait for `n` permits, taken together. Waiters are served in order,
    /// so a large request is not starved by small ones.
    pub fn acquire_many(&self, n: usize) -> Acquire<'_> {
        Acquire {
            sem: self,
            n,
            ticket: None,
        }
    }

    /// One permit if free now and nobody is waiting.
    pub fn try_acquire(&self) -> Option<SemaphorePermit> {
        self.try_acquire_many(1)
    }

    /// `n` permits if free now and nobody is waiting.
    pub fn try_acquire_many(&self, n: usize) -> Option<SemaphorePermit> {
        let s = &self.inner;
        if s.closed.get() || !s.waiters.is_empty() || s.permits.get() < n {
            return None;
        }
        s.permits.set(s.permits.get() - n);
        Some(SemaphorePermit {
            sem: self.inner.clone(),
            n,
        })
    }

    /// Fail every waiting and future `acquire`. Permits already held still
    /// return normally.
    pub fn close(&self) {
        self.inner.closed.set(true);
        self.inner.waiters.wake_all();
    }

    /// Whether [`close`](Self::close) was called.
    pub fn is_closed(&self) -> bool {
        self.inner.closed.get()
    }
}

/// Future of [`Semaphore::acquire`].
#[derive(Debug)]
#[must_use = "futures do nothing unless awaited"]
pub struct Acquire<'a> {
    sem: &'a Semaphore,
    n: usize,
    /// The place in the queue, while it waits.
    ticket: Option<Ticket>,
}

impl Future for Acquire<'_> {
    type Output = Result<SemaphorePermit, AcquireError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let s = &this.sem.inner;
        if let Some(ticket) = &this.ticket {
            let fate = s.waiters.poll(ticket, cx.waker());
            if fate == Fate::Waiting {
                return Poll::Pending;
            }
            if let Some(ticket) = this.ticket.take() {
                s.waiters.leave(ticket);
            }
            if fate == Fate::Chosen {
                let permit = SemaphorePermit {
                    sem: s.clone(),
                    n: this.n,
                };
                // Closed since: the permits go back with `permit`.
                if !s.closed.get() {
                    return Poll::Ready(Ok(permit));
                }
            }
            return Poll::Ready(Err(AcquireError(())));
        }
        if s.closed.get() {
            return Poll::Ready(Err(AcquireError(())));
        }
        if let Some(p) = this.sem.try_acquire_many(this.n) {
            return Poll::Ready(Ok(p));
        }
        this.ticket = Some(s.waiters.join(this.n, cx.waker()));
        Poll::Pending
    }
}

impl Drop for Acquire<'_> {
    fn drop(&mut self) {
        let Some(ticket) = self.ticket.take() else {
            return;
        };
        let s = &self.sem.inner;
        match s.waiters.leave(ticket) {
            // A big request leaving the front may unblock smaller ones.
            Fate::Waiting => s.grant(),
            // Granted but never taken: give the permits back.
            Fate::Chosen => s.release(self.n),
            // The semaphore was closed.
            Fate::Released => {}
        }
    }
}

// ---------------------------------------------------------------------------
// Notify

#[derive(Debug, Default)]
struct NotifyInner {
    permit: Cell<bool>,
    waiters: WaitList,
}

/// Wake one waiting task, or all of them, without passing a value.
///
/// [`notify_one`](Self::notify_one) with nobody waiting stores one permit,
/// so the next [`notified`](Self::notified) returns at once; a wake-up is
/// never lost between checking a condition and waiting for it.
#[derive(Debug, Clone, Default)]
pub struct Notify {
    inner: Rc<NotifyInner>,
}

impl Notify {
    /// A `Notify` with no stored permit.
    pub fn new() -> Notify {
        Notify::default()
    }

    /// Wake the longest waiting task, or store a permit if none waits.
    pub fn notify_one(&self) {
        if !self.inner.waiters.wake_first() {
            self.inner.permit.set(true);
        }
    }

    /// Wake every task waiting now. Stores no permit.
    pub fn notify_waiters(&self) {
        self.inner.waiters.wake_all();
    }

    /// Wait for a notification.
    pub fn notified(&self) -> Notified<'_> {
        Notified {
            notify: self,
            ticket: None,
        }
    }
}

/// Future of [`Notify::notified`].
#[derive(Debug)]
#[must_use = "futures do nothing unless awaited"]
pub struct Notified<'a> {
    notify: &'a Notify,
    /// The place in the queue, while it waits.
    ticket: Option<Ticket>,
}

impl Future for Notified<'_> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        let n = &this.notify.inner;
        if let Some(ticket) = &this.ticket {
            if n.waiters.poll(ticket, cx.waker()) == Fate::Waiting {
                return Poll::Pending;
            }
            if let Some(ticket) = this.ticket.take() {
                n.waiters.leave(ticket);
            }
            return Poll::Ready(());
        }
        if n.permit.replace(false) {
            return Poll::Ready(());
        }
        this.ticket = Some(n.waiters.join(0, cx.waker()));
        Poll::Pending
    }
}

impl Drop for Notified<'_> {
    fn drop(&mut self) {
        let Some(ticket) = self.ticket.take() else {
            return;
        };
        if self.notify.inner.waiters.leave(ticket) == Fate::Chosen {
            // Woken by `notify_one` but dropped before seeing it: pass it on
            // so the notification is not lost.
            self.notify.notify_one();
        }
    }
}

// ---------------------------------------------------------------------------
// CancellationToken

/// One token. A child keeps its parent, so that cancelling an outer token
/// reaches it however many tokens in between are gone. A parent only knows
/// its children while they exist.
#[derive(Default)]
struct Node {
    cancelled: Cell<bool>,
    waiters: WaitList,
    /// None for a token without a parent, and once cancelled.
    parent: Cell<Option<Rc<Node>>>,
    /// Where the parent's `children` has this one.
    place: Cell<usize>,
    children: RefCell<Vec<Weak<Node>>>,
    /// The next token to wake up the waiters of, during `cancel`.
    next: Cell<Option<Rc<Node>>>,
}

impl fmt::Debug for Node {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Node")
            .field("cancelled", &self.cancelled.get())
            .field("children", &self.children.borrow().len())
            .finish_non_exhaustive()
    }
}

impl Node {
    /// The child at `place` is gone, or cancelled.
    fn forget_child(&self, place: usize) {
        let mut children = self.children.borrow_mut();
        if place < children.len() {
            children.swap_remove(place);
        }
        if let Some(moved) = children.get(place).and_then(Weak::upgrade) {
            moved.place.set(place);
        }
    }

    fn cancel(self: &Rc<Self>) {
        if self.cancelled.replace(true) {
            return;
        }
        if let Some(parent) = self.parent.take() {
            parent.forget_child(self.place.get());
        }
        // First mark all tokens below, as a list, and only then wake those
        // who wait: they may do anything, and find all tokens cancelled.
        // No step calls itself, as tokens can be nested to any depth.
        let mut list = CancelList(Some(self.clone()));
        let mut last = self.clone();
        let mut node = self.clone();
        loop {
            for child in node.children.take() {
                let Some(child) = child.upgrade() else {
                    continue;
                };
                child.cancelled.set(true);
                child.parent.set(None);
                last.next.set(Some(child.clone()));
                last = child;
            }
            let Some(next) = node.next.take() else { break };
            node.next.set(Some(next.clone()));
            node = next;
        }
        drop((node, last));
        while let Some(node) = list.pop() {
            node.waiters.wake_all();
        }
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        // This may have been all that kept the parent, and so on. Again
        // without recursion.
        let mut place = self.place.get();
        let mut parent = self.parent.take();
        while let Some(p) = parent {
            p.forget_child(place);
            let Ok(p) = Rc::try_unwrap(p) else { return };
            place = p.place.get();
            parent = p.parent.take();
        }
    }
}

/// Cancelled tokens, linked through `next`. Emptied one by one even if a
/// waker panics.
struct CancelList(Option<Rc<Node>>);

impl CancelList {
    fn pop(&mut self) -> Option<Rc<Node>> {
        let node = self.0.take()?;
        self.0 = node.next.take();
        Some(node)
    }
}

impl Drop for CancelList {
    fn drop(&mut self) {
        while self.pop().is_some() {}
    }
}

/// Tell a group of tasks to stop. Cancelling a token cancels every child
/// made from it with [`child_token`](Self::child_token), but not its
/// parent. Clones are the same token.
#[derive(Debug, Clone, Default)]
pub struct CancellationToken {
    node: Rc<Node>,
}

impl CancellationToken {
    /// A token that is not cancelled.
    pub fn new() -> CancellationToken {
        CancellationToken::default()
    }

    /// A token cancelled when this one is (or on its own).
    pub fn child_token(&self) -> CancellationToken {
        let child = CancellationToken::new();
        if self.is_cancelled() {
            child.node.cancelled.set(true);
        } else {
            let mut children = self.node.children.borrow_mut();
            child.node.place.set(children.len());
            children.push(Rc::downgrade(&child.node));
            child.node.parent.set(Some(self.node.clone()));
        }
        child
    }

    /// Cancel this token and its children, waking every waiter.
    pub fn cancel(&self) {
        self.node.cancel();
    }

    /// Whether this token (or a parent) was cancelled.
    pub fn is_cancelled(&self) -> bool {
        self.node.cancelled.get()
    }

    /// Wait until the token is cancelled.
    pub fn cancelled(&self) -> Cancelled<'_> {
        Cancelled {
            token: self,
            ticket: None,
        }
    }

    /// A guard that cancels the token when dropped.
    pub fn drop_guard(self) -> DropGuard {
        DropGuard { token: Some(self) }
    }
}

/// Future of [`CancellationToken::cancelled`].
#[derive(Debug)]
#[must_use = "futures do nothing unless awaited"]
pub struct Cancelled<'a> {
    token: &'a CancellationToken,
    /// The place among those who wait, until it is woken.
    ticket: Option<Ticket>,
}

impl Future for Cancelled<'_> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        let n = &this.token.node;
        if n.cancelled.get() {
            return Poll::Ready(());
        }
        match &this.ticket {
            Some(ticket) => {
                n.waiters.poll(ticket, cx.waker());
            }
            None => this.ticket = Some(n.waiters.join(0, cx.waker())),
        }
        Poll::Pending
    }
}

impl Drop for Cancelled<'_> {
    fn drop(&mut self) {
        if let Some(ticket) = self.ticket.take() {
            self.token.node.waiters.leave(ticket);
        }
    }
}

/// Cancels its token when dropped, unless [`disarm`](Self::disarm)ed.
#[derive(Debug)]
pub struct DropGuard {
    token: Option<CancellationToken>,
}

impl DropGuard {
    /// Take the token back without cancelling it.
    pub fn disarm(mut self) -> CancellationToken {
        self.token.take().unwrap_or_default()
    }
}

impl Drop for DropGuard {
    fn drop(&mut self) {
        if let Some(t) = self.token.take() {
            t.cancel();
        }
    }
}
