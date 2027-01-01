//! The task system: one allocation per task, recycled, with intrusive queues.
//!
//! A task is a single block holding a [`Header`] followed by the future (and
//! later its output). Every queue a task can sit on links through fields in
//! the header, so scheduling never allocates. The block itself comes from the
//! size-class recycler in [`crate::pool`], so after warmup spawning a task
//! never calls the global allocator either.
//!
//! A task is only ever polled on the core that owns it, and most tasks are
//! also spawned, woken and awaited there. So a task's flags and its count of
//! references come in two halves. `local` is for the thread of its core, which
//! needs no atomic operations for it. `shared` is for all other threads. A
//! reference may be counted when it is made in one half, and when it goes in
//! the other. So each half may well be negative, and only their sum says how
//! many there are. References are held by the core's task list (until the task
//! has finished), each run queue entry, the `JoinHandle`, and each `Waker`.
//!
//! When the task finishes, its core adds up the halves. Mostly nobody is left
//! but a `JoinHandle` on this thread, and then no other thread can get hold of
//! the task again: the rest takes no atomic operations either ([`ALONE`]).
//! Otherwise the core moves its half into `shared`, and from then on
//! everybody counts there. Whoever drops the last reference frees the task.
//!
//! Wakers may fire from any thread. A wake on the task's core pushes it
//! straight onto the run queue. A wake from anywhere else goes through the
//! core's lock-free remote queue and, if the core is asleep, one eventfd
//! write.

use std::alloc::Layout;
use std::any::Any;
use std::cell::{Cell, UnsafeCell};
use std::fmt;
use std::future::Future;
use std::marker::PhantomData;
use std::mem::ManuallyDrop;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::pin::Pin;
use std::ptr;
use std::sync::atomic::{AtomicPtr, AtomicU64, AtomicUsize, Ordering::*};
use std::task::{Context, Poll, RawWaker, RawWakerVTable, Waker};

use crate::atomic_waker::AtomicWaker;
use crate::runtime::{Core, Shared};

/// In `local`: the task is in its core's run queue. In `shared`: it is in the
/// core's remote queue or the injector, or about to be put there. A task can
/// be in both places at once.
const NOTIFIED: u64 = 1 << 0;
/// The future finished, panicked, or was cancelled; its output is stored.
const COMPLETE: u64 = 1 << 1;
/// The `JoinHandle` still exists. In `shared` if it is on another core.
const JOIN_INTEREST: u64 = 1 << 2;
/// Only in `local`, next to `COMPLETE`: no other thread has a reference, and
/// all that are left are counted in `local`.
const ALONE: u64 = 1 << 3;
/// Cancellation was requested. In `shared` if the `JoinHandle` is on another
/// core.
const CANCELLED: u64 = 1 << 4;
/// Only in `local`, fixed at creation: the `JoinHandle` lives on another core
/// (`spawn_on`), so the join waker must be exchanged atomically.
const REMOTE_JOIN: u64 = 1 << 5;
const REF_SHIFT: u32 = 6;
const REF_ONE: u64 = 1 << REF_SHIFT;
const REF_MASK: u64 = !(REF_ONE - 1);

/// The count of references in `local`, in `shared` or in their sum: what is
/// above the flags, in two's complement.
///
/// It has 58 bits on every machine, because the halves drift apart, by one
/// each time a waker made on one side is used up on the other. At the speed of
/// two cores talking to each other, that takes decades to reach the limit.
#[inline(always)]
const fn refs(half: u64) -> i64 {
    half as i64 >> REF_SHIFT
}

pub(crate) type TaskRef = *const Header;

#[repr(C)]
pub(crate) struct Header {
    /// Flags and references, for the thread of the owning core only.
    local: Cell<u64>,
    /// Flags and references, for everybody else.
    shared: AtomicU64,
    vtable: &'static Vtable,
    /// Owning core. A task spawned with `spawn_on` or `spawn_balanced` gets it
    /// when that core first takes it, and has none (null) before.
    pub(crate) owner: AtomicPtr<Shared>,
    /// Next task in the run queue. Owner thread only, or, for a task without
    /// an owner, whoever has the injector's lock.
    pub(crate) queue_next: Cell<TaskRef>,
    /// Next task in the remote queue. Belongs to whoever set `NOTIFIED` in
    /// `shared` until the task is in the queue, and then to the owner.
    remote_next: Cell<TaskRef>,
    /// Links in the owner's list of live tasks. Owner thread only.
    owned_prev: Cell<TaskRef>,
    owned_next: Cell<TaskRef>,
    /// Who awaits the `JoinHandle`. For a task joined on its own thread,
    /// only that thread touches it, without atomics.
    join_waker: AtomicWaker,
    /// The `JoinSet` that waits for the task, and the links in the list there
    /// that the task is on. Only for tasks joined on their own thread, and
    /// touched only there.
    group: Cell<*const Group>,
    group_prev: Cell<TaskRef>,
    group_next: Cell<TaskRef>,
}

// All that scheduling a task needs is on one cache line.
const _: () = assert!(std::mem::offset_of!(Header, join_waker) <= 64);

// SAFETY: a `Header` is shared between threads only through its atomics (`shared`, `owner`,
// `join_waker`) and `remote_next`, which has one user at a time and is handed on through the
// remote queue. The other fields are touched only on the owner thread, as documented on each
// of them. Before a task has an owner, only one thread at a time has it, except for its
// `JoinHandle`, which uses the atomics.
unsafe impl Send for Header {}
// SAFETY: see `Send` above.
unsafe impl Sync for Header {}

struct Vtable {
    /// Poll the future. Returns true when the stage moved to `Finished`.
    poll: unsafe fn(TaskRef) -> bool,
    /// Replace a running future with a cancellation result.
    cancel: unsafe fn(TaskRef),
    /// Move the output into `*mut Option<Result<T, JoinError>>`.
    read_output: unsafe fn(TaskRef, *mut ()),
    /// Drop whatever the stage holds.
    drop_stage: unsafe fn(TaskRef),
    layout: Layout,
}

enum Stage<F: Future> {
    Running(F),
    Finished(Result<F::Output, JoinError>),
    Consumed,
}

#[repr(C)]
struct TaskCell<F: Future> {
    header: Header,
    stage: UnsafeCell<Stage<F>>,
}

impl<F: Future + 'static> TaskCell<F> {
    const VTABLE: Vtable = Vtable {
        poll: Self::poll,
        cancel: Self::cancel,
        read_output: Self::read_output,
        drop_stage: Self::drop_stage,
        layout: Layout::new::<TaskCell<F>>(),
    };

    unsafe fn stage<'a>(h: TaskRef) -> &'a mut Stage<F> {
        // SAFETY: the caller upholds this function's safety contract.
        unsafe { &mut *(*(h as *const TaskCell<F>)).stage.get() }
    }

    unsafe fn poll(h: TaskRef) -> bool {
        // SAFETY: the caller upholds this function's safety contract.
        unsafe {
            let stage = Self::stage(h);
            let waker = ManuallyDrop::new(Waker::from_raw(RawWaker::new(
                h as *const (),
                &WAKER_VTABLE,
            )));
            let polled = catch_unwind(AssertUnwindSafe(|| {
                let fut = match stage {
                    Stage::Running(f) => Pin::new_unchecked(f),
                    _ => return true,
                };
                match fut.poll(&mut Context::from_waker(&waker)) {
                    Poll::Pending => false,
                    Poll::Ready(v) => {
                        // Drops the future. If its destructor panics, the
                        // output is in its place all the same.
                        *stage = Stage::Finished(Ok(v));
                        true
                    }
                }
            }));
            let p = match polled {
                Ok(done) => return done,
                Err(p) => p,
            };
            if let Stage::Running(_) = stage {
                contain(|| *stage = Stage::Consumed);
                *stage = Stage::Finished(Err(JoinError::Panic(p)));
            } else {
                contain(|| drop(p));
            }
            true
        }
    }

    unsafe fn cancel(h: TaskRef) {
        // SAFETY: the caller upholds this function's safety contract.
        unsafe {
            let stage = Self::stage(h);
            if let Stage::Running(_) = stage {
                contain(|| *stage = Stage::Consumed);
                *stage = Stage::Finished(Err(JoinError::Cancelled));
            }
        }
    }

    unsafe fn read_output(h: TaskRef, dst: *mut ()) {
        // SAFETY: the caller upholds this function's safety contract.
        unsafe {
            let stage = Self::stage(h);
            let out = dst as *mut Option<Result<F::Output, JoinError>>;
            // Anything but `Finished` (the output was already read) leaves
            // `out` empty; `JoinHandle::poll` never asks twice.
            if let Stage::Finished(v) = std::mem::replace(stage, Stage::Consumed) {
                *out = Some(v);
            }
        }
    }

    unsafe fn drop_stage(h: TaskRef) {
        // SAFETY: the caller upholds this function's safety contract.
        unsafe {
            let stage = Self::stage(h);
            contain(|| *stage = Stage::Consumed);
        }
    }

    /// Allocate a task in the recycler and return its header.
    fn allocate(future: F, owner: *const Shared, local: u64, shared: u64) -> TaskRef {
        let vtable: &'static Vtable = &Self::VTABLE;
        let p = crate::pool::allocate(vtable.layout) as *mut TaskCell<F>;
        // SAFETY: `allocate` returned a block of `vtable.layout`, which is `TaskCell<F>`'s
        // layout, so it is large and aligned enough for the write.
        unsafe {
            ptr::write(
                p,
                TaskCell {
                    header: Header {
                        local: Cell::new(local),
                        shared: AtomicU64::new(shared),
                        vtable,
                        owner: AtomicPtr::new(owner as *mut Shared),
                        queue_next: Cell::new(ptr::null()),
                        remote_next: Cell::new(ptr::null()),
                        owned_prev: Cell::new(ptr::null()),
                        owned_next: Cell::new(ptr::null()),
                        join_waker: AtomicWaker::new(),
                        group: Cell::new(ptr::null()),
                        group_prev: Cell::new(ptr::null()),
                        group_next: Cell::new(ptr::null()),
                    },
                    stage: UnsafeCell::new(Stage::Running(future)),
                },
            );
        }
        p as TaskRef
    }
}

/// Wake whoever waits with `w`. That may be a waker of the user's, which may
/// panic, and then only it is out of luck: the caller has others to wake, and
/// may be in the middle of its bookkeeping.
#[inline]
pub(crate) fn wake(w: Waker) {
    contain(|| w.wake());
}

/// Run a destructor or a waker of the user's. If it panics, that ends here:
/// it must not take down the core, which has other tasks to run.
pub(crate) fn contain(f: impl FnOnce()) {
    if let Err(value) = catch_unwind(AssertUnwindSafe(f)) {
        // Even the value it panicked with may have such a destructor. Then
        // leak what that one panics with, rather than go on for ever.
        if let Err(value) = catch_unwind(AssertUnwindSafe(|| drop(value))) {
            std::mem::forget(value);
        }
    }
}

// ---------------------------------------------------------------------------
// Reference counting and scheduling
// ---------------------------------------------------------------------------

/// The core that owns `h`, if this is its thread and it is running. Then
/// `local` may be used.
///
/// `None` also on that thread but outside the core's runtime. That takes a
/// search to find out, and `shared` always works.
#[inline(always)]
unsafe fn home(h: TaskRef) -> Option<&'static Core> {
    // SAFETY: the caller upholds this function's safety contract.
    crate::runtime::current_with(unsafe { (*h).owner.load(Relaxed) })
}

/// A program that leaks references in a loop must not get the count round to
/// zero. Stop it long before, as `Arc` does.
#[inline(always)]
fn check_count(half: u64) {
    if refs(half) > refs(u64::MAX >> 2) {
        std::process::abort();
    }
}

#[inline]
unsafe fn ref_inc_shared(h: TaskRef) {
    // SAFETY: the caller upholds this function's safety contract.
    check_count(unsafe { (*h).shared.fetch_add(REF_ONE, Relaxed) });
}

/// Drop a reference where `local` cannot be used, or to a task that has moved
/// everything to `shared`.
#[inline]
unsafe fn ref_dec_shared(h: TaskRef) {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        let before = (*h).shared.fetch_sub(REF_ONE, AcqRel);
        // Until the task has finished, the count here says nothing, and its
        // core has a reference.
        if before & COMPLETE != 0 && refs(before) == 1 {
            dealloc(h);
        }
    }
}

/// Drop a reference to a finished task that was counted in `local`: that of
/// its entry in the run queue, or of a `JoinHandle` on its own thread.
#[inline]
unsafe fn ref_dec_finished(h: TaskRef) {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        let local = (*h).local.get();
        debug_assert!(local & COMPLETE != 0);
        if local & ALONE == 0 {
            ref_dec_shared(h);
        } else if refs(local) == 1 {
            dealloc(h);
        } else {
            (*h).local.set(local - REF_ONE);
        }
    }
}

/// Free a finished task. Its output is gone already: whoever dropped the
/// `JoinHandle` dropped it, or the core if there was none any more.
unsafe fn dealloc(h: TaskRef) {
    // SAFETY: the caller upholds this function's safety contract, so this is all that is left of
    // the task.
    unsafe {
        // The only thing in a header that has a destructor. Mostly it is gone
        // already. If not, its handle was asked again after the task finished.
        if let Some(waker) = (*h).join_waker.take_unshared() {
            contain(|| drop(waker));
        }
        let layout = (*h).vtable.layout;
        let owner = (*h).owner.load(Relaxed) as *const Shared;
        crate::pool::deallocate(h as *mut u8, layout);
        // Last: tell the owner this task is gone (it may then free itself).
        crate::runtime::task_freed(owner);
    }
}

static WAKER_VTABLE: RawWakerVTable =
    RawWakerVTable::new(waker_clone, waker_wake, waker_wake_by_ref, waker_drop);

unsafe fn waker_clone(p: *const ()) -> RawWaker {
    let h = p as TaskRef;
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        let local = &(*h).local;
        if home(h).is_some() && local.get() & COMPLETE == 0 {
            check_count(local.get());
            local.set(local.get().wrapping_add(REF_ONE));
        } else {
            ref_inc_shared(h);
        }
    }
    RawWaker::new(p, &WAKER_VTABLE)
}

unsafe fn waker_drop(p: *const ()) {
    let h = p as TaskRef;
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        let local = &(*h).local;
        if home(h).is_some() && local.get() & COMPLETE == 0 {
            // Not the last one: the task list has one too.
            local.set(local.get().wrapping_sub(REF_ONE));
        } else {
            // A finished task that has a waker is not `ALONE`.
            ref_dec_shared(h);
        }
    }
}

/// Wake by value: the waker's reference becomes the queue entry's.
unsafe fn waker_wake(p: *const ()) {
    let h = p as TaskRef;
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        let Some(core) = home(h) else {
            return notify_shared(h, 0, REF_ONE);
        };
        let local = (*h).local.get();
        if local & (NOTIFIED | COMPLETE | CANCELLED) == 0 {
            (*h).local.set(local | NOTIFIED);
            core.enqueue(h);
        } else {
            waker_drop(p);
        }
    }
}

unsafe fn waker_wake_by_ref(p: *const ()) {
    let h = p as TaskRef;
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        let Some(core) = home(h) else {
            return notify_shared(h, 0, 0);
        };
        let local = (*h).local.get();
        if local & (NOTIFIED | COMPLETE | CANCELLED) == 0 {
            (*h).local.set((local | NOTIFIED).wrapping_add(REF_ONE));
            core.enqueue(h);
        }
    }
}

/// Have a task polled, from where `local` cannot be used. Sets `flag` too,
/// which is `CANCELLED` or zero, and uses up `given`: `REF_ONE` for a
/// reference of the caller, or zero.
///
/// Also a wake-up that finds the task notified has to write to `shared`, if
/// only what is there already. The core clears `NOTIFIED` and then polls. If
/// this only read the flag, it could do so before the core clears it, and yet
/// the poll could miss what the caller had just stored: the CPU may let its
/// loads overtake its stores. Then nobody would wake the task again. Two
/// writes to one place always have an order: either the core sees all that
/// came before this one, or this one finds the flag clear.
unsafe fn notify_shared(h: TaskRef, flag: u64, given: u64) {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        let shared = &(*h).shared;
        let mut cur = shared.load(Relaxed);
        loop {
            if cur & (COMPLETE | CANCELLED) != 0 {
                if given != 0 {
                    ref_dec_shared(h);
                }
                return;
            }
            // The entry in the queue has a reference.
            let entry = if cur & NOTIFIED == 0 { REF_ONE } else { 0 };
            let next = (cur | NOTIFIED | flag)
                .wrapping_add(entry)
                .wrapping_sub(given);
            match shared.compare_exchange_weak(cur, next, AcqRel, Relaxed) {
                Ok(_) if entry == 0 => return,
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
        // The task has an owner: it gets one before its core first clears
        // `NOTIFIED`.
        crate::runtime::send((*h).owner.load(Relaxed), h);
    }
}

// ---------------------------------------------------------------------------
// Operations used by the owning core
// ---------------------------------------------------------------------------

/// Create a task. The runtime counts live tasks per core and keeps the core's
/// shared state alive while any exist.
///
/// A local spawn passes the current core as `owner`, and must put the task on
/// its task list and run queue. A task for another core has no owner (null)
/// yet, and must be put on a remote queue or the injector. Its `JoinHandle`
/// stays here. Either way there are three references: one for the task list,
/// one for the queue entry, one for the `JoinHandle`.
#[inline]
pub(crate) fn new_task<F>(future: F, owner: *const Shared) -> (TaskRef, JoinHandle<F::Output>)
where
    F: Future + 'static,
    F::Output: 'static,
{
    let remote = owner.is_null();
    let queued_and_joined = NOTIFIED | JOIN_INTEREST | (2 * REF_ONE);
    let (local, shared) = match remote {
        false => (queued_and_joined + REF_ONE, 0),
        true => (REMOTE_JOIN | REF_ONE, queued_and_joined),
    };
    let h = TaskCell::<F>::allocate(future, owner, local, shared);
    // SAFETY: one of the references is the handle's.
    let handle = unsafe { JoinHandle::from_raw(h, remote) };
    (h, handle)
}

/// A task came out of the remote queue or the injector, and is the current
/// core's. Returns whether to put it in the run queue. If not, this has used
/// up the reference of the entry.
#[inline]
pub(crate) unsafe fn arrived(h: TaskRef) -> bool {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        let local = (*h).local.get();
        if local & COMPLETE != 0 {
            // Not `ALONE`, as this entry is counted in `shared`.
            ref_dec_shared(h);
            return false;
        }
        // From here on others may queue the task again.
        (*h).shared.fetch_and(!NOTIFIED, AcqRel);
        let queued = local & NOTIFIED != 0;
        (*h).local.set(match queued {
            true => local.wrapping_sub(REF_ONE),
            false => local | NOTIFIED,
        });
        !queued
    }
}

/// Poll a task taken off the run queue. Uses up the queue's reference.
/// Must run on the owner thread with the owner's context installed.
#[inline]
pub(crate) unsafe fn run(h: TaskRef) {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        if !unqueue(h) {
            return;
        }
        let local = (*h).local.get();
        let cancelled = local & CANCELLED != 0
            || local & REMOTE_JOIN != 0 && (*h).shared.load(Acquire) & CANCELLED != 0;
        if cancelled {
            ((*h).vtable.cancel)(h);
        } else if !((*h).vtable.poll)(h) {
            return;
        }
        crate::runtime::unlink_owned(h);
        finish(h);
    }
}

/// A task was taken off the run queue: from now on it can be queued again.
/// Uses up the queue's reference. Returns false if the task had finished
/// before, and then it may be gone.
#[inline(always)]
pub(crate) unsafe fn unqueue(h: TaskRef) -> bool {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        let local = (*h).local.get();
        debug_assert!(local & NOTIFIED != 0);
        if local & COMPLETE != 0 {
            ref_dec_finished(h);
            return false;
        }
        // Not the last one: the task list has one too.
        (*h).local.set(local.wrapping_sub(NOTIFIED + REF_ONE));
        true
    }
}

/// The future has finished or was cancelled, and the output is stored. Tell
/// whoever awaits it. The task must be off its core's list, whose reference
/// this uses up.
unsafe fn finish(h: TaskRef) {
    // SAFETY: the caller upholds this function's safety contract. The waker and the output of a
    // task joined on its own thread are used only there, which is here.
    unsafe {
        let local = (*h).local.get();
        if local & REMOTE_JOIN != 0 {
            return finish_remote(h);
        }
        let joined = local & JOIN_INTEREST != 0;
        let mut waiting = None;
        if joined {
            waiting = (*h).join_waker.take_unshared();
        } else {
            // First: this can run any code, which may wake this very task and
            // make and drop wakers for it.
            ((*h).vtable.drop_stage)(h);
        }
        let local = (*h).local.get();
        // These are the references of the handle and of the entry in the run
        // queue. Only this thread uses them.
        let stay = u64::from(joined) + u64::from(local & NOTIFIED != 0);
        // All but the list's.
        let mine = (local & REF_MASK).wrapping_sub(REF_ONE);
        let others = (*h).shared.load(Acquire) & REF_MASK;
        if mine.wrapping_add(others) == stay * REF_ONE {
            // There are no wakers, so nobody can make one any more, or queue
            // the task from elsewhere. If that load missed a waker that
            // another thread has made, it also missed the end of the waker
            // which that one was made from, and the sum would be larger.
            if stay == 0 {
                return dealloc(h);
            }
            let flags = local & !REF_MASK;
            (*h).local.set(flags | COMPLETE | ALONE | (stay * REF_ONE));
        } else {
            (*h).local.set(local | COMPLETE);
            let before = (*h).shared.fetch_add(mine | COMPLETE, AcqRel);
            if (before & REF_MASK).wrapping_add(mine) == 0 {
                return dealloc(h);
            }
        }
        // Last: this may drop the handle, and the task with it.
        if let Some(waiting) = waiting {
            wake(waiting);
        }
    }
}

/// [`finish`] for a task whose `JoinHandle` is on another core.
unsafe fn finish_remote(h: TaskRef) {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        let local = (*h).local.get();
        (*h).local.set(local | COMPLETE);
        // The list's reference is among these, and stays until the end.
        let mine = local & REF_MASK;
        let before = (*h).shared.fetch_add(mine | COMPLETE, AcqRel);
        if before & JOIN_INTEREST == 0 {
            // The handle is gone, so the output is ours to drop.
            ((*h).vtable.drop_stage)(h);
        } else {
            (*h).join_waker.wake();
        }
        ref_dec_shared(h);
    }
}

/// Cancel a task during core shutdown. The caller has unlinked it.
pub(crate) unsafe fn shutdown(h: TaskRef) {
    // SAFETY: the caller upholds this function's safety contract. A task on the list has not
    // finished.
    unsafe {
        ((*h).vtable.cancel)(h);
        finish(h);
    }
}

/// A task could not be queued on another core, because that has shut down or
/// never started. Uses up the reference of the entry.
pub(crate) unsafe fn reject(h: TaskRef) {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        if (*h).owner.load(Relaxed).is_null() {
            // It never reached a core, so nobody else has it but its
            // `JoinHandle`. Its future is `Send`, so it may be dropped here.
            // Its core never got the reference for the task list either.
            shutdown(h);
        }
        // Otherwise that core cancels it as it shuts down, or already has.
        ref_dec_shared(h);
    }
}

// ---------------------------------------------------------------------------
// JoinHandle
// ---------------------------------------------------------------------------

/// Why a task did not produce its output.
#[non_exhaustive]
pub enum JoinError {
    /// The task was aborted, or its runtime shut down first.
    Cancelled,
    /// The task panicked. The payload is kept so it can be resumed.
    Panic(Box<dyn Any + Send + 'static>),
    /// The task was never started: it was spawned outside a kinetio
    /// runtime, or onto a core that does not exist. The text says which.
    Rejected(&'static str),
}

impl JoinError {
    /// Whether the task was cancelled.
    pub fn is_cancelled(&self) -> bool {
        matches!(self, JoinError::Cancelled)
    }

    /// Whether the task panicked.
    pub fn is_panic(&self) -> bool {
        matches!(self, JoinError::Panic(_))
    }

    /// The panic payload, to pass to [`std::panic::resume_unwind`]. For a
    /// cancelled task, a payload saying so.
    pub fn into_panic(self) -> Box<dyn Any + Send + 'static> {
        match self {
            JoinError::Panic(p) => p,
            JoinError::Cancelled => Box::new("task was cancelled"),
            JoinError::Rejected(why) => Box::new(why),
        }
    }
}

impl fmt::Debug for JoinError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            JoinError::Cancelled => f.write_str("JoinError::Cancelled"),
            JoinError::Panic(_) => f.write_str("JoinError::Panic(..)"),
            JoinError::Rejected(why) => write!(f, "JoinError::Rejected({why:?})"),
        }
    }
}

impl fmt::Display for JoinError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            JoinError::Cancelled => f.write_str("task was cancelled"),
            JoinError::Panic(_) => f.write_str("task panicked"),
            JoinError::Rejected(why) => write!(f, "task was not started: {why}"),
        }
    }
}

impl std::error::Error for JoinError {}

/// An owned permission to await a task's output.
///
/// Dropping the handle detaches the task: it keeps running. The handle stays
/// on the core that spawned the task (it is not `Send`), which lets local
/// joins skip atomic waker exchange entirely.
pub struct JoinHandle<T> {
    /// Null for a task that was never started (see [`JoinHandle::rejected`]).
    raw: TaskRef,
    /// The task runs on another core, so only its `shared` half may be used.
    remote: bool,
    /// The output was already moved out.
    taken: bool,
    /// Why the task was not started, for a null `raw`.
    rejected: &'static str,
    _p: PhantomData<(T, *const ())>,
}

impl<T> Unpin for JoinHandle<T> {}

impl<T> JoinHandle<T> {
    /// # Safety
    /// The reference `raw` must be a handle's, its task's output `T`, and not
    /// taken yet. `remote` must say whether the task has `REMOTE_JOIN`.
    unsafe fn from_raw(raw: TaskRef, remote: bool) -> JoinHandle<T> {
        JoinHandle {
            raw,
            remote,
            taken: false,
            rejected: "",
            _p: PhantomData,
        }
    }

    /// Whether awaiting the handle gave the output already.
    pub(crate) fn is_taken(&self) -> bool {
        self.taken
    }

    /// A handle for a task that could not be started: awaiting it yields
    /// [`JoinError::Rejected`] with `why`.
    pub(crate) fn rejected(why: &'static str) -> JoinHandle<T> {
        JoinHandle {
            raw: ptr::null(),
            remote: false,
            taken: false,
            rejected: why,
            _p: PhantomData,
        }
    }

    /// Have `waker` woken when the task finishes. Returns whether it has
    /// finished already.
    #[inline]
    pub(crate) fn watch(&self, waker: &Waker) -> bool {
        let h = self.raw;
        if h.is_null() {
            return true;
        }
        if self.is_finished() {
            return true;
        }
        // SAFETY: the handle holds a reference, so the task is alive. If it is joined locally,
        // only this thread touches the waker, as `JoinHandle` is `!Send`.
        unsafe {
            if self.remote {
                (*h).join_waker.register(waker);
                // It may have finished before the waker was there.
                self.is_finished()
            } else {
                // Same thread as the task: completion cannot race us.
                (*h).join_waker.register_unshared(waker);
                false
            }
        }
    }

    /// Request cancellation. The future is dropped on its own core the next
    /// time that core runs, and awaiting the handle yields `JoinError::Cancelled`.
    pub fn abort(&self) {
        let h = self.raw;
        if h.is_null() {
            return;
        }
        // SAFETY: the handle holds a reference, so the task is alive. `local` is used only if
        // this is the thread of the task.
        unsafe {
            if self.remote {
                return notify_shared(h, CANCELLED, 0);
            }
            let local = (*h).local.get();
            if local & (COMPLETE | CANCELLED) != 0 {
                return;
            }
            let local = local | CANCELLED;
            (*h).local.set(local);
            if local & NOTIFIED != 0 {
                // Its core looks at the flag before it polls the task.
                return;
            }
            match home(h) {
                Some(core) => {
                    (*h).local.set((local | NOTIFIED).wrapping_add(REF_ONE));
                    core.enqueue(h);
                }
                // Outside the runtime of the task.
                None => notify_shared(h, 0, 0),
            }
        }
    }

    /// Whether the task has finished (with output, panic or cancellation).
    pub fn is_finished(&self) -> bool {
        let h = self.raw;
        if h.is_null() {
            return true;
        }
        // SAFETY: the handle holds a reference, so the task is alive. `local` is used only if
        // this is the thread of the task.
        let flags = unsafe {
            match self.remote {
                true => (*h).shared.load(Acquire),
                false => (*h).local.get(),
            }
        };
        flags & COMPLETE != 0
    }
}

impl<T> Future for JoinHandle<T> {
    type Output = Result<T, JoinError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let h = self.raw;
        if self.taken {
            // Polled again after it finished: there is nothing more to give.
            return Poll::Pending;
        }
        if h.is_null() {
            self.taken = true;
            return Poll::Ready(Err(JoinError::Rejected(self.rejected)));
        }
        if !self.watch(cx.waker()) {
            return Poll::Pending;
        }
        // SAFETY: the handle holds a reference, so the task is alive. It has finished, and
        // `read_output` writes an `Option<Result<T, JoinError>>`, the type of `out`.
        unsafe {
            let mut out: Option<Result<T, JoinError>> = None;
            ((*h).vtable.read_output)(h, &mut out as *mut _ as *mut ());
            self.taken = true;
            match out {
                Some(out) => Poll::Ready(out),
                // `read_output` always fills `out` for a finished task that
                // was not read before, which `taken` guarantees.
                None => Poll::Pending,
            }
        }
    }
}

impl<T> Drop for JoinHandle<T> {
    fn drop(&mut self) {
        let h = self.raw;
        if h.is_null() {
            return;
        }
        // SAFETY: the handle's reference keeps the task alive until it is given up below, which
        // is the last use of `h`. `local` is used only if this is the thread of the task.
        unsafe {
            let shared = &(*h).shared;
            let finished = match self.remote {
                _ if self.taken => true,
                true => shared.fetch_and(!JOIN_INTEREST, AcqRel) & COMPLETE != 0,
                false => (*h).local.get() & COMPLETE != 0,
            };
            if finished {
                if !self.taken {
                    // The output is ours to drop.
                    ((*h).vtable.drop_stage)(h);
                }
                return match self.remote {
                    true => ref_dec_shared(h),
                    false => ref_dec_finished(h),
                };
            }
            // Nobody waits any more. Without this the waker would keep the
            // memory of its task as long as this one runs. Nobody else uses
            // it: the core of the task does so only as long as there is a
            // handle when the task finishes.
            let waker = (*h).join_waker.take_unshared();
            if self.remote {
                ref_dec_shared(h);
            } else {
                // Not the last one: the task list has one too. The flag is
                // set, so subtracting it clears it.
                let local = (*h).local.get();
                (*h).local.set(local.wrapping_sub(JOIN_INTEREST + REF_ONE));
            }
            // Last: this may run any code.
            drop(waker);
        }
    }
}

impl<T> fmt::Debug for JoinHandle<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JoinHandle")
            .field("finished", &self.is_finished())
            .finish()
    }
}

// ---------------------------------------------------------------------------
// Groups: the tasks of a `JoinSet`
// ---------------------------------------------------------------------------

/// The tasks of a [`JoinSet`](crate::JoinSet) that are joined on their own
/// thread. Each is on one of two lists, linked through its header, and moves
/// from one to the other the moment it finishes. So telling which task
/// finished takes no search and no memory, however many there are.
pub(crate) struct LocalTasks<T> {
    /// Null until the first task comes.
    group: *const Group,
    _p: PhantomData<JoinHandle<T>>,
}

/// What the tasks of a [`LocalTasks`] know of it. Used by one thread only.
struct Group {
    running: TaskList,
    /// In the order in which they finished.
    finished: TaskList,
    /// Who waits for the next one to finish.
    waker: UnsafeCell<Option<Waker>>,
}

/// Tasks linked through `group_prev` and `group_next`. The list has the
/// reference of their `JoinHandle`s.
struct TaskList {
    first: Cell<TaskRef>,
    last: Cell<TaskRef>,
}

impl TaskList {
    const fn new() -> TaskList {
        TaskList {
            first: Cell::new(ptr::null()),
            last: Cell::new(ptr::null()),
        }
    }

    /// # Safety
    /// `h` must be alive, on no list, and joined on this thread.
    unsafe fn push(&self, h: TaskRef) {
        let last = self.last.replace(h);
        // SAFETY: the caller upholds this function's safety contract, and tasks on the list are
        // alive.
        unsafe {
            (*h).group_prev.set(last);
            (*h).group_next.set(ptr::null());
            match last.is_null() {
                true => self.first.set(h),
                false => (*last).group_next.set(h),
            }
        }
    }

    /// # Safety
    /// `h` must be on this list.
    unsafe fn unlink(&self, h: TaskRef) {
        // SAFETY: the caller upholds this function's safety contract, and tasks on the list are
        // alive.
        unsafe {
            let (prev, next) = ((*h).group_prev.get(), (*h).group_next.get());
            match prev.is_null() {
                true => self.first.set(next),
                false => (*prev).group_next.set(next),
            }
            match next.is_null() {
                true => self.last.set(prev),
                false => (*next).group_prev.set(prev),
            }
        }
    }

    fn pop(&self) -> Option<TaskRef> {
        let h = self.first.get();
        if h.is_null() {
            return None;
        }
        // SAFETY: `h` is on this list.
        unsafe { self.unlink(h) };
        Some(h)
    }
}

/// The join waker of a task in a group. It lives in the task itself and holds
/// no reference: whoever has the group's `JoinHandle`s keeps the task.
static MEMBER_VTABLE: RawWakerVTable =
    RawWakerVTable::new(member_clone, member_finished, member_finished, |_| {});

unsafe fn member_clone(p: *const ()) -> RawWaker {
    // Never happens: nothing but `wake_join` gets hold of this waker.
    RawWaker::new(p, &MEMBER_VTABLE)
}

/// The task has finished: move it to the other list.
unsafe fn member_finished(p: *const ()) {
    let h = p as TaskRef;
    // SAFETY: this is the join waker of `h`, which `LocalTasks::insert` put there. So `h` is
    // among the group's running tasks, and the group exists: before it goes, it takes back the
    // wakers of those.
    let waker = unsafe {
        let group = &*(*h).group.get();
        group.running.unlink(h);
        group.finished.push(h);
        (*group.waker.get()).take()
    };
    // Last: this may do anything, also drop the group.
    if let Some(w) = waker {
        w.wake();
    }
}

impl<T> LocalTasks<T> {
    pub(crate) const fn new() -> LocalTasks<T> {
        LocalTasks {
            group: ptr::null(),
            _p: PhantomData,
        }
    }

    fn group(&self) -> Option<&Group> {
        // SAFETY: `group` is null, or the group that `insert` made and `drop` frees.
        unsafe { self.group.as_ref() }
    }

    /// Take over `handle`, unless its task is not joined on this thread, or
    /// has given its output away.
    pub(crate) fn insert(&mut self, handle: JoinHandle<T>) -> Result<(), JoinHandle<T>> {
        let h = handle.raw;
        if handle.taken || h.is_null() || handle.remote {
            return Err(handle);
        }
        if self.group.is_null() {
            let new = crate::pool::allocate(Layout::new::<Group>()) as *mut Group;
            // SAFETY: `allocate` returned a block of this layout.
            unsafe {
                new.write(Group {
                    running: TaskList::new(),
                    finished: TaskList::new(),
                    waker: UnsafeCell::new(None),
                });
            }
            self.group = new;
        }
        let finished = handle.is_finished();
        // The list has its reference now.
        std::mem::forget(handle);
        // SAFETY: `group` is not null. `h` is alive and on no list, as only one handle exists,
        // and this is the only thread that uses the task's waker and links.
        unsafe {
            let group = &*self.group;
            if finished {
                group.finished.push(h);
                return Ok(());
            }
            group.running.push(h);
            (*h).group.set(self.group);
            let member = Waker::from_raw(RawWaker::new(h as *const (), &MEMBER_VTABLE));
            // Last: whoever awaited the handle before may have a waker whose
            // destructor does anything.
            drop((*h).join_waker.set_unshared(member));
        }
        Ok(())
    }

    /// The handle of the task that finished first.
    pub(crate) fn pop_finished(&mut self) -> Option<JoinHandle<T>> {
        let h = self.group()?.finished.pop()?;
        // SAFETY: the list had the handle's reference, and `insert` takes handles of `T` only,
        // and no remote ones.
        Some(unsafe { JoinHandle::from_raw(h, false) })
    }

    /// The handle of the task that has been running for longest.
    fn pop_running(&mut self) -> Option<JoinHandle<T>> {
        let h = self.group()?.running.pop()?;
        // SAFETY: as in `pop_finished`. The waker has to go with the membership: it leads to
        // the group. It holds nothing, so there is nothing to drop.
        unsafe {
            (*h).join_waker.take_unshared();
            Some(JoinHandle::from_raw(h, false))
        }
    }

    /// Have `waker` woken when the next task finishes.
    pub(crate) fn watch(&self, waker: &Waker) {
        let Some(group) = self.group() else { return };
        // SAFETY: only this thread uses the slot, and no reference to it is held while a waker
        // is cloned or dropped.
        unsafe {
            if (*group.waker.get())
                .as_ref()
                .is_some_and(|w| w.will_wake(waker))
            {
                return;
            }
            let new = waker.clone();
            let old = (*group.waker.get()).replace(new);
            drop(old);
        }
    }

    /// Abort every task that still runs.
    pub(crate) fn abort_all(&self) {
        let Some(group) = self.group() else { return };
        let mut h = group.running.first.get();
        while !h.is_null() {
            // SAFETY: tasks on the list are alive, and `abort` only marks and queues them. The
            // handle is lent: its reference stays the list's.
            unsafe {
                let next = (*h).group_next.get();
                ManuallyDrop::new(JoinHandle::<T>::from_raw(h, false)).abort();
                h = next;
            }
        }
    }
}

impl<T> Drop for LocalTasks<T> {
    /// Aborts the tasks that still run.
    fn drop(&mut self) {
        if self.group.is_null() {
            return;
        }
        while let Some(handle) = self.pop_running() {
            handle.abort();
        }
        // Drops the outputs nobody took, which may run any code. That cannot
        // reach this group: we have the only way to it.
        while self.pop_finished().is_some() {}
        // SAFETY: `insert` made the group in memory of this layout, and no task leads to it any
        // more. The memory is given back before the waker is dropped, which may run any code.
        let waker = unsafe {
            let waker = (*(*self.group).waker.get()).take();
            crate::pool::deallocate(self.group as *mut u8, Layout::new::<Group>());
            waker
        };
        drop(waker);
    }
}

// ---------------------------------------------------------------------------
// Queues
// ---------------------------------------------------------------------------

/// The end of a [`LocalQueue`] at some moment.
#[derive(Clone, Copy)]
pub(crate) struct QueueEnd {
    last: TaskRef,
    len: usize,
}

/// Intrusive FIFO run queue. Owner thread only.
pub(crate) struct LocalQueue {
    head: Cell<TaskRef>,
    tail: Cell<TaskRef>,
    len: Cell<usize>,
}

impl LocalQueue {
    pub(crate) const fn new() -> Self {
        LocalQueue {
            head: Cell::new(ptr::null()),
            tail: Cell::new(ptr::null()),
            len: Cell::new(0),
        }
    }

    #[inline]
    pub(crate) unsafe fn push(&self, h: TaskRef) {
        // SAFETY: the caller upholds this function's safety contract.
        unsafe {
            (*h).queue_next.set(ptr::null());
            let tail = self.tail.get();
            if tail.is_null() {
                self.head.set(h);
            } else {
                (*tail).queue_next.set(h);
            }
            self.tail.set(h);
            self.len.set(self.len.get() + 1);
        }
    }

    #[inline]
    pub(crate) fn pop(&self) -> Option<TaskRef> {
        let h = self.head.get();
        if h.is_null() {
            return None;
        }
        // SAFETY: `h` is the head of this queue, so it is a live task (the queue holds a
        // reference); only the owner thread touches the queue.
        unsafe {
            let next = (*h).queue_next.get();
            self.head.set(next);
            if next.is_null() {
                self.tail.set(ptr::null());
            }
        }
        self.len.set(self.len.get() - 1);
        Some(h)
    }

    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.head.get().is_null()
    }

    pub(crate) fn len(&self) -> usize {
        self.len.get()
    }

    #[inline]
    pub(crate) fn end(&self) -> QueueEnd {
        QueueEnd {
            last: self.tail.get(),
            len: self.len.get(),
        }
    }

    /// If tasks were queued since `end`, move them to `fresh`, and those
    /// that are still in there to the end of this queue. Returns how many
    /// were queued.
    ///
    /// # Safety
    /// No task may have left this queue since `end`.
    #[inline]
    pub(crate) unsafe fn move_new(&self, end: QueueEnd, fresh: &LocalQueue) -> usize {
        let new = self.len.get() - end.len;
        if new == 0 {
            return 0;
        }
        let first = if end.last.is_null() {
            self.head.replace(ptr::null())
        } else {
            // SAFETY: the task is still in this queue, which holds a reference to it.
            unsafe { (*end.last).queue_next.replace(ptr::null()) }
        };
        let last = self.tail.replace(end.last);
        self.len.set(end.len);

        let left = fresh.head.replace(first);
        let left_last = fresh.tail.replace(last);
        let left_len = fresh.len.replace(new);
        if left.is_null() {
            return new;
        }
        if end.last.is_null() {
            self.head.set(left);
        } else {
            // SAFETY: as above.
            unsafe { (*end.last).queue_next.set(left) };
        }
        self.tail.set(left_last);
        self.len.set(end.len + left_len);
        new
    }
}

/// Sentinel stored in a closed remote queue.
const CLOSED: TaskRef = 1 as TaskRef;
/// Sentinel stored in an empty remote queue while its core sleeps, or is
/// about to.
const ASLEEP: TaskRef = 2 as TaskRef;

/// Lock-free multi-producer, single-consumer intrusive stack used for wakes
/// and spawns that come from other threads. The consumer takes the whole
/// stack in one swap and reverses it to restore FIFO order.
///
/// It is also where the core says that it sleeps. So a thread that queues a
/// task learns in the same atomic step whether it has to wake the core, and
/// never has to look at the core again after that: it may be gone.
pub(crate) struct RemoteQueue {
    head: AtomicPtr<Header>,
}

impl RemoteQueue {
    pub(crate) const fn new() -> Self {
        RemoteQueue {
            head: AtomicPtr::new(ptr::null_mut()),
        }
    }

    /// Queue a task. If the core is asleep, `wake` must wake it. Returns
    /// false if the queue is closed, and then does nothing.
    ///
    /// The queue may be freed before this returns, but not before `wake` does.
    pub(crate) unsafe fn push(&self, h: TaskRef, wake: impl FnOnce()) -> bool {
        // SAFETY: the caller upholds this function's safety contract.
        unsafe {
            let mut cur = self.head.load(Relaxed) as TaskRef;
            let mut kept = false;
            let queued = loop {
                if cur == CLOSED {
                    break false;
                }
                let asleep = cur == ASLEEP;
                if asleep && !kept {
                    // The core may wake up by itself, run the task and end
                    // before we get to wake it. This reference to the task
                    // keeps what `wake` needs.
                    ref_inc_shared(h);
                    kept = true;
                }
                (*h).remote_next.set(if asleep { ptr::null() } else { cur });
                match self.head.compare_exchange_weak(
                    cur as *mut Header,
                    h as *mut Header,
                    Release,
                    Relaxed,
                ) {
                    Ok(_) => {
                        if asleep {
                            wake();
                        }
                        break true;
                    }
                    Err(actual) => cur = actual,
                }
            };
            if kept {
                ref_dec_shared(h);
            }
            queued
        }
    }

    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        let h = self.head.load(SeqCst) as TaskRef;
        h.is_null() || h == ASLEEP || h == CLOSED
    }

    /// The core is about to sleep, and whoever has work for it must wake it.
    /// Returns false if there are tasks in the queue: then it must not sleep.
    ///
    /// `SeqCst` here and in [`wake_owner`](Self::wake_owner), because other
    /// kinds of work are told in other places. Either the core sees them after
    /// this, or whoever brought them sees that it sleeps.
    pub(crate) fn set_asleep(&self) -> bool {
        self.head
            .compare_exchange(ptr::null_mut(), ASLEEP as *mut Header, SeqCst, Relaxed)
            .is_ok()
    }

    #[cfg(test)]
    pub(crate) fn is_asleep(&self) -> bool {
        ptr::eq(self.head.load(SeqCst), ASLEEP)
    }

    /// The core is up again, whoever woke it.
    pub(crate) fn set_awake(&self) {
        if ptr::eq(self.head.load(Relaxed), ASLEEP) {
            // Fails if somebody queues a task now or wakes the core, which has
            // the same effect.
            let _ = self.head.compare_exchange(
                ASLEEP as *mut Header,
                ptr::null_mut(),
                Relaxed,
                Relaxed,
            );
        }
    }

    /// Mark the core as awake if it sleeps. Returns whether it did: then the
    /// caller must wake it.
    pub(crate) fn wake_owner(&self) -> bool {
        ptr::eq(self.head.load(SeqCst), ASLEEP)
            && self
                .head
                .compare_exchange(ASLEEP as *mut Header, ptr::null_mut(), SeqCst, Relaxed)
                .is_ok()
    }

    /// Take everything out of the queue, and hand it to `receive` in arrival
    /// order, with the references of the entries. The core must be awake.
    #[inline]
    pub(crate) fn drain(&self, receive: impl FnMut(TaskRef)) {
        if !self.head.load(Relaxed).is_null() {
            self.hand_over(ptr::null(), receive);
        }
    }

    /// Like [`drain`](Self::drain), and close the queue.
    pub(crate) fn close(&self, receive: impl FnMut(TaskRef)) {
        self.hand_over(CLOSED, receive);
    }

    fn hand_over(&self, left: TaskRef, mut receive: impl FnMut(TaskRef)) {
        let mut top = self.head.swap(left as *mut Header, Acquire) as TaskRef;
        if top == ASLEEP || top == CLOSED {
            return;
        }
        // SAFETY: the tasks in the chain are alive, as their entries have references. Since the
        // swap their links are ours, each until its task is handed over.
        unsafe {
            // The one that came last is on top, so turn the chain round.
            let mut first: TaskRef = ptr::null();
            while !top.is_null() {
                let next = (*top).remote_next.replace(first);
                first = top;
                top = next;
            }
            while !first.is_null() {
                let h = first;
                first = (*h).remote_next.get();
                receive(h);
            }
        }
    }
}

/// Runtime-wide FIFO of tasks that have not started yet and may run on any
/// core (`spawn_balanced`). Intrusive through `queue_next`, so pushing and
/// taking never allocate. The lock is held for a few pointer writes only;
/// `len` lets a core check for work without taking it.
pub(crate) struct Injector {
    inner: std::sync::Mutex<InjectorInner>,
    len: AtomicUsize,
}

struct InjectorInner {
    head: TaskRef,
    tail: TaskRef,
    /// Cores that have not shut down yet.
    active: usize,
}

// SAFETY: the raw task pointers in `InjectorInner` are only read or written with the mutex
// held, and the tasks they point to are `Send` until a core adopts them (only `spawn_balanced`
// pushes here).
unsafe impl Send for InjectorInner {}

impl Injector {
    pub(crate) fn new(cores: usize) -> Self {
        Injector {
            inner: std::sync::Mutex::new(InjectorInner {
                head: ptr::null(),
                tail: ptr::null(),
                active: cores,
            }),
            len: AtomicUsize::new(0),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, InjectorInner> {
        // Nothing inside can panic while the lock is held.
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Queue a task. Returns false once every core has shut down; the caller
    /// then keeps the task itself.
    pub(crate) unsafe fn push(&self, h: TaskRef) -> bool {
        // SAFETY: the caller upholds this function's safety contract.
        unsafe {
            (*h).queue_next.set(ptr::null());
            let mut q = self.lock();
            if q.active == 0 {
                return false;
            }
            if q.tail.is_null() {
                q.head = h;
            } else {
                (*q.tail).queue_next.set(h);
            }
            q.tail = h;
            // `SeqCst`: see `RemoteQueue::set_asleep`.
            self.len.fetch_add(1, SeqCst);
            true
        }
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.len.load(SeqCst)
    }

    /// Take up to `max` tasks in one lock, as a chain linked through
    /// `queue_next` (null if there were none).
    pub(crate) fn pop_batch(&self, max: usize) -> TaskRef {
        if self.len() == 0 {
            return ptr::null();
        }
        let mut q = self.lock();
        let first = q.head;
        if first.is_null() {
            return first;
        }
        let mut last = first;
        let mut n = 1;
        // SAFETY: every task linked from `q.head` is live (the injector holds its queue
        // reference), and we hold the lock.
        unsafe {
            while n < max {
                let next = (*last).queue_next.get();
                if next.is_null() {
                    break;
                }
                last = next;
                n += 1;
            }
            q.head = (*last).queue_next.replace(ptr::null());
        }
        if q.head.is_null() {
            q.tail = ptr::null();
        }
        self.len.fetch_sub(n, Release);
        first
    }

    /// A core is shutting down. The last one takes everything left, as a
    /// chain linked through `queue_next`.
    pub(crate) fn leave(&self) -> TaskRef {
        let mut q = self.lock();
        q.active -= 1;
        if q.active > 0 {
            return ptr::null();
        }
        let h = q.head;
        q.head = ptr::null();
        q.tail = ptr::null();
        self.len.store(0, Release);
        h
    }
}

/// Intrusive doubly linked list of a core's live tasks. Owner thread only.
pub(crate) struct OwnedList {
    head: Cell<TaskRef>,
    len: Cell<usize>,
}

impl OwnedList {
    pub(crate) const fn new() -> Self {
        OwnedList {
            head: Cell::new(ptr::null()),
            len: Cell::new(0),
        }
    }

    pub(crate) unsafe fn push(&self, h: TaskRef) {
        // SAFETY: the caller upholds this function's safety contract.
        unsafe {
            let head = self.head.get();
            (*h).owned_prev.set(ptr::null());
            (*h).owned_next.set(head);
            if !head.is_null() {
                (*head).owned_prev.set(h);
            }
            self.head.set(h);
            self.len.set(self.len.get() + 1);
        }
    }

    pub(crate) unsafe fn remove(&self, h: TaskRef) {
        // SAFETY: the caller upholds this function's safety contract.
        unsafe {
            let prev = (*h).owned_prev.get();
            let next = (*h).owned_next.get();
            if prev.is_null() {
                self.head.set(next);
            } else {
                (*prev).owned_next.set(next);
            }
            if !next.is_null() {
                (*next).owned_prev.set(prev);
            }
            (*h).owned_prev.set(ptr::null());
            (*h).owned_next.set(ptr::null());
            self.len.set(self.len.get() - 1);
        }
    }

    pub(crate) fn pop(&self) -> Option<TaskRef> {
        let h = self.head.get();
        if h.is_null() {
            None
        } else {
            // SAFETY: `h` is the head of this list, so it is linked here, on the owner thread.
            unsafe { self.remove(h) };
            Some(h)
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.len.get()
    }
}
