//! The task system: one allocation per task, recycled, with intrusive queues.
//!
//! A task is a single block holding a [`Header`] followed by the future (and
//! later its output). Every queue a task can sit on links through fields in
//! the header, so scheduling never allocates. The block itself comes from the
//! size-class recycler in [`crate::pool`], so after warmup spawning a task
//! never calls the global allocator either.
//!
//! The header's `state` word holds a reference count and flags. References
//! are held by: the owning core's task list (until the task completes or the
//! core shuts down), each run queue entry, the `JoinHandle`, and each `Waker`.
//!
//! A task is only ever polled on the core that owns it. Wakers may fire from
//! any thread: a wake on the owning thread pushes straight onto its local run
//! queue; a wake from anywhere else goes through the owner's lock-free remote
//! queue and, if the owner is asleep, one eventfd write.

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
use std::sync::atomic::{AtomicPtr, AtomicUsize, Ordering::*};
use std::task::{Context, Poll, RawWaker, RawWakerVTable, Waker};

use crate::atomic_waker::AtomicWaker;
use crate::runtime::Shared;

/// The task is in a run queue (or is about to be put in one).
pub(crate) const NOTIFIED: usize = 1 << 0;
/// The future finished, panicked, or was cancelled; its output is stored.
pub(crate) const COMPLETE: usize = 1 << 1;
/// A `JoinHandle` still exists.
pub(crate) const JOIN_INTEREST: usize = 1 << 2;
/// The task is linked into its owner's task list.
pub(crate) const BOUND: usize = 1 << 3;
/// Cancellation was requested.
pub(crate) const CANCELLED: usize = 1 << 4;
/// The `JoinHandle` lives on another core (`spawn_on`), so the join waker
/// must be exchanged atomically. Fixed at creation.
const REMOTE_JOIN: usize = 1 << 5;
pub(crate) const REF_ONE: usize = 1 << 6;
const REF_MASK: usize = !(REF_ONE - 1);

pub(crate) type TaskRef = *const Header;

#[repr(C)]
pub(crate) struct Header {
    pub(crate) state: AtomicUsize,
    vtable: &'static Vtable,
    /// Owning core. A task spawned with `spawn_on` or `spawn_balanced` gets it
    /// when that core first runs it, and has none (null) before.
    pub(crate) owner: AtomicPtr<Shared>,
    /// Next task in whichever run queue (local or remote) holds this task.
    pub(crate) queue_next: UnsafeCell<TaskRef>,
    /// Links in the owner's list of live tasks. Owner thread only.
    pub(crate) owned_prev: Cell<TaskRef>,
    pub(crate) owned_next: Cell<TaskRef>,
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

// SAFETY: a `Header` is shared between threads only through its atomics (`state`, `owner`,
// `join_waker`) and, under the run-queue protocol, `queue_next`. The `Cell` fields are touched
// only on the owner thread, as documented on each field.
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
    fn allocate(future: F, owner: *const Shared, state: usize) -> TaskRef {
        let vtable: &'static Vtable = &Self::VTABLE;
        let p = crate::pool::allocate(vtable.layout) as *mut TaskCell<F>;
        // SAFETY: `allocate` returned a block of `vtable.layout`, which is `TaskCell<F>`'s
        // layout, so it is large and aligned enough for the write.
        unsafe {
            ptr::write(
                p,
                TaskCell {
                    header: Header {
                        state: AtomicUsize::new(state),
                        vtable,
                        owner: AtomicPtr::new(owner as *mut Shared),
                        queue_next: UnsafeCell::new(ptr::null()),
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

#[inline]
pub(crate) unsafe fn ref_inc(h: TaskRef) {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        let prev = (*h).state.fetch_add(REF_ONE, Relaxed);
        if prev > (usize::MAX >> 1) {
            std::process::abort();
        }
    }
}

#[inline]
pub(crate) unsafe fn ref_dec(h: TaskRef) {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        ref_dec_n(h, 1);
    }
}

/// Drop `n` references in one atomic step.
#[inline]
unsafe fn ref_dec_n(h: TaskRef, n: usize) {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        let prev = (*h).state.fetch_sub(n * REF_ONE, AcqRel);
        debug_assert!(prev & REF_MASK >= n * REF_ONE);
        if prev & REF_MASK == n * REF_ONE {
            dealloc(h);
        }
    }
}

unsafe fn dealloc(h: TaskRef) {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        let vtable = (*h).vtable;
        (vtable.drop_stage)(h);
        let owner = (*h).owner.load(Relaxed) as *const Shared;
        ptr::drop_in_place(h as *mut Header);
        crate::pool::deallocate(h as *mut u8, vtable.layout);
        // Last: tell the owner this task is gone (it may then free itself).
        crate::runtime::task_freed(owner);
    }
}

/// Whether the task's `JoinHandle` lives on another core.
#[inline]
unsafe fn joined_remotely(h: TaskRef) -> bool {
    // SAFETY: the caller upholds this function's safety contract. The flag never changes.
    unsafe { (*h).state.load(Relaxed) & REMOTE_JOIN != 0 }
}

/// Wake whoever awaits the task's `JoinHandle`.
#[inline]
unsafe fn wake_join(h: TaskRef) {
    // SAFETY: the caller upholds this function's safety contract. A task joined on its own
    // thread also completes there, so nobody else uses its waker.
    unsafe {
        let waker = match joined_remotely(h) {
            true => (*h).join_waker.take(),
            false => (*h).join_waker.take_unshared(),
        };
        if let Some(w) = waker {
            wake(w);
        }
    }
}

/// Mark the task notified and schedule it, unless it already is.
///
/// Also a wake-up that finds the task notified has to write to `state`, if
/// only what is there already. The core clears `NOTIFIED` and then polls. If
/// this only read the flag, it could do so before the core clears it, and yet
/// the poll could miss what the caller had just stored: the CPU may let its
/// loads overtake its stores. Then nobody would wake the task again. Two
/// writes to one place always have an order: either the core sees all that
/// came before this one, or this one finds the flag clear.
#[inline]
pub(crate) unsafe fn wake_by_ref(h: TaskRef) {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        let state = &(*h).state;
        let mut cur = state.load(Relaxed);
        loop {
            if cur & (COMPLETE | CANCELLED) != 0 {
                return;
            }
            let queued = cur & NOTIFIED != 0;
            // Take a reference for the queue entry in the same step.
            let next = match queued {
                true => cur,
                false => (cur | NOTIFIED) + REF_ONE,
            };
            match state.compare_exchange_weak(cur, next, AcqRel, Relaxed) {
                Ok(_) if queued => return,
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
        crate::runtime::schedule(h);
    }
}

static WAKER_VTABLE: RawWakerVTable =
    RawWakerVTable::new(waker_clone, waker_wake, waker_wake_by_ref, waker_drop);

unsafe fn waker_clone(p: *const ()) -> RawWaker {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        ref_inc(p as TaskRef);
        RawWaker::new(p, &WAKER_VTABLE)
    }
}

/// Wake by value: the waker's reference becomes the run queue entry's, so
/// the common case is one atomic step instead of two. If there is an entry
/// already, dropping the reference is the write that
/// [`wake_by_ref`] tells of.
unsafe fn waker_wake(p: *const ()) {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        let h = p as TaskRef;
        let state = &(*h).state;
        let mut cur = state.load(Relaxed);
        loop {
            if cur & (COMPLETE | CANCELLED) != 0 {
                // Nothing to queue: just let go of the waker's reference.
                ref_dec(h);
                return;
            }
            let queued = cur & NOTIFIED != 0;
            // The entry in the queue has a reference too, so this one is not
            // the last.
            let next = match queued {
                true => cur - REF_ONE,
                false => cur | NOTIFIED,
            };
            match state.compare_exchange_weak(cur, next, AcqRel, Relaxed) {
                Ok(_) if queued => return,
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
        crate::runtime::schedule(h);
    }
}

unsafe fn waker_wake_by_ref(p: *const ()) {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        wake_by_ref(p as TaskRef);
    }
}

unsafe fn waker_drop(p: *const ()) {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        ref_dec(p as TaskRef);
    }
}

// ---------------------------------------------------------------------------
// Operations used by the owning core
// ---------------------------------------------------------------------------

/// Create a task owned by `owner`. The runtime counts live tasks per core and
/// keeps the core's shared state alive while any exist.
///
/// The task starts with three references: one for the owner's task list,
/// one for the run queue entry, one for the `JoinHandle`. `bound` is true for
/// a local spawn (already on the owner's task list). It is false for a task
/// of another core, whose `JoinHandle` stays on the spawning core; it has no
/// owner yet.
pub(crate) fn new_task<F>(
    future: F,
    owner: *const Shared,
    bound: bool,
) -> (TaskRef, JoinHandle<F::Output>)
where
    F: Future + 'static,
    F::Output: 'static,
{
    let kind = if bound { BOUND } else { REMOTE_JOIN };
    let state = NOTIFIED | JOIN_INTEREST | kind | (3 * REF_ONE);
    let h = TaskCell::<F>::allocate(future, owner, state);
    (
        h,
        JoinHandle {
            raw: h,
            taken: false,
            rejected: "",
            _p: PhantomData,
        },
    )
}

/// Poll a task taken off a run queue. Consumes the queue's reference.
/// Must run on the owner thread with the owner's context installed. `bind`
/// makes that core the owner of a task that has none yet.
pub(crate) unsafe fn run(h: TaskRef, bind: impl FnOnce(TaskRef)) {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        // BOUND is only ever set on this thread, so a plain load sees it.
        if (*h).state.load(Relaxed) & BOUND != 0 {
            return run_bound(h);
        }
        // First: once NOTIFIED is clear, others may wake or abort the task,
        // for which they have to know its owner.
        bind(h);
        // One is set and the other is clear, so this changes both.
        let state = (*h).state.fetch_xor(NOTIFIED | BOUND, AcqRel);
        debug_assert!(state & (NOTIFIED | BOUND | COMPLETE) == NOTIFIED);
        if state & CANCELLED != 0 {
            ((*h).vtable.cancel)(h);
            complete(h);
            // The queue's reference and the task list's, together.
            ref_dec_n(h, 2);
            return;
        }
        let done = ((*h).vtable.poll)(h);
        if done {
            complete(h);
            ref_dec_n(h, 2);
        } else if (*h).state.load(Acquire) & CANCELLED != 0 {
            ((*h).vtable.cancel)(h);
            complete(h);
            ref_dec_n(h, 2);
        } else {
            ref_dec(h);
        }
    }
}

/// `run` for a task already on this core's task list. That list's reference
/// keeps the task alive until it completes, so the queue entry's reference
/// is dropped up front, in the same atomic step that clears `NOTIFIED`:
/// one atomic operation per poll instead of two.
#[inline]
unsafe fn run_bound(h: TaskRef) {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        let state = (*h).state.fetch_sub(NOTIFIED + REF_ONE, AcqRel);
        debug_assert!(state & NOTIFIED != 0);
        if state & COMPLETE != 0 {
            // The task list let go already; ours may have been the last one.
            if state & REF_MASK == REF_ONE {
                dealloc(h);
            }
            return;
        }
        if state & CANCELLED == 0 {
            let done = ((*h).vtable.poll)(h);
            if done {
                complete_and_release(h);
                return;
            }
            if (*h).state.load(Acquire) & CANCELLED == 0 {
                return;
            }
        }
        ((*h).vtable.cancel)(h);
        complete_and_release(h);
    }
}

/// `complete` followed by dropping the task list's reference. When a
/// `JoinHandle` on this thread still holds the task, it keeps the memory
/// alive and cannot run concurrently, so COMPLETE is set and the reference
/// dropped in one atomic step.
#[inline]
unsafe fn complete_and_release(h: TaskRef) {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        // Only this thread clears JOIN_INTEREST of a task joined locally.
        if (*h).state.load(Relaxed) & (REMOTE_JOIN | JOIN_INTEREST) == JOIN_INTEREST {
            // COMPLETE is clear, so adding it sets it.
            let prev = (*h).state.fetch_add(COMPLETE.wrapping_sub(REF_ONE), AcqRel);
            debug_assert!(prev & COMPLETE == 0 && prev & REF_MASK >= 2 * REF_ONE);
            crate::runtime::unlink_owned(h);
            // Last: the task is the handle's now, and the waker may drop it.
            wake_join(h);
            return;
        }
        complete(h);
        ref_dec(h);
    }
}

/// Publish the stored output and unlink the task from its owner's list.
/// The caller then drops the task-list reference.
unsafe fn complete(h: TaskRef) {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        let prev = (*h).state.fetch_or(COMPLETE, AcqRel);
        debug_assert!(prev & COMPLETE == 0);
        crate::runtime::unlink_owned(h);
        if prev & JOIN_INTEREST == 0 {
            ((*h).vtable.drop_stage)(h);
        } else {
            wake_join(h);
        }
    }
}

/// Cancel a task during core shutdown. The caller has unlinked it.
pub(crate) unsafe fn shutdown(h: TaskRef) {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        if (*h).state.load(Acquire) & COMPLETE == 0 {
            ((*h).vtable.cancel)(h);
            let prev = (*h).state.fetch_or(COMPLETE | CANCELLED, AcqRel);
            if prev & JOIN_INTEREST == 0 {
                ((*h).vtable.drop_stage)(h);
            } else {
                wake_join(h);
            }
        }
        ref_dec(h);
    }
}

/// A scheduled task could not be queued because its core has shut down.
/// Consumes the queue reference.
pub(crate) unsafe fn reject(h: TaskRef) {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        if (*h).state.load(Acquire) & BOUND != 0 {
            // The core already cancelled it during shutdown.
            ref_dec(h);
            return;
        }
        // A task sent with `spawn_on` that never reached its core. Its future is
        // `Send`, so it is safe to drop it here.
        ((*h).vtable.cancel)(h);
        let prev = (*h).state.fetch_or(COMPLETE | CANCELLED | BOUND, AcqRel);
        if prev & JOIN_INTEREST == 0 {
            ((*h).vtable.drop_stage)(h);
        } else {
            wake_join(h);
        }
        // The task-list reference it never got to use, and the queue's.
        ref_dec_n(h, 2);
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
    /// taken yet.
    unsafe fn from_raw(raw: TaskRef) -> JoinHandle<T> {
        JoinHandle {
            raw,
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
        // SAFETY: the handle holds a reference, so the task is alive. The waker of a task that
        // is joined locally is touched only on the owner thread, which is this one, as
        // `JoinHandle` is `!Send`.
        unsafe {
            if (*h).state.load(Acquire) & COMPLETE != 0 {
                return true;
            }
            if joined_remotely(h) {
                (*h).join_waker.register(waker);
                (*h).state.load(Acquire) & COMPLETE != 0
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
        // SAFETY: the handle holds a reference, so the task memory is alive.
        unsafe {
            let state = &(*h).state;
            let mut cur = state.load(Acquire);
            loop {
                if cur & (COMPLETE | CANCELLED) != 0 {
                    return;
                }
                let mut next = cur | CANCELLED;
                let schedule = cur & NOTIFIED == 0;
                if schedule {
                    next = (next | NOTIFIED) + REF_ONE;
                }
                match state.compare_exchange_weak(cur, next, AcqRel, Acquire) {
                    Ok(_) => {
                        if schedule {
                            crate::runtime::schedule(h);
                        }
                        return;
                    }
                    Err(actual) => cur = actual,
                }
            }
        }
    }

    /// Whether the task has finished (with output, panic or cancellation).
    pub fn is_finished(&self) -> bool {
        if self.raw.is_null() {
            return true;
        }
        // SAFETY: the handle holds a reference, so the task memory is alive.
        unsafe { (*self.raw).state.load(Acquire) & COMPLETE != 0 }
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
        // SAFETY: the handle's reference keeps the task alive until the `ref_dec` or `dealloc`
        // below, which consume it.
        unsafe {
            let state = &(*h).state;
            if !joined_remotely(h) && (self.taken || state.load(Acquire) & COMPLETE == 0) {
                // Nobody waits any more. Without this the waker would keep
                // the memory of its task as long as this one runs.
                let waker = (*h).join_waker.take_unshared();
                // Nothing left to drop here, and (local task) completion
                // cannot happen concurrently: clear interest and release our
                // reference in one step. JOIN_INTEREST is set, so subtracting
                // it clears it.
                let prev = state.fetch_sub(JOIN_INTEREST + REF_ONE, AcqRel);
                if prev & REF_MASK == REF_ONE {
                    dealloc(h);
                }
                drop(waker);
                return;
            }
            let prev = state.fetch_and(!JOIN_INTEREST, AcqRel);
            if prev & COMPLETE != 0 {
                // The output (if not yet taken) is ours to drop.
                ((*h).vtable.drop_stage)(h);
            }
            ref_dec(h);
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
        // SAFETY: the handle holds a reference, so the task is alive.
        if handle.taken || h.is_null() || unsafe { joined_remotely(h) } {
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
        // The list has its reference now.
        std::mem::forget(handle);
        // SAFETY: `group` is not null. `h` is alive and on no list, as only one handle exists,
        // and this is the only thread that uses the task's waker and links.
        unsafe {
            let group = &*self.group;
            if (*h).state.load(Acquire) & COMPLETE != 0 {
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
        // SAFETY: the list had the handle's reference, and `insert` takes handles of `T` only.
        Some(unsafe { JoinHandle::from_raw(h) })
    }

    /// The handle of the task that has been running for longest.
    fn pop_running(&mut self) -> Option<JoinHandle<T>> {
        let h = self.group()?.running.pop()?;
        // SAFETY: as in `pop_finished`. The waker has to go with the membership: it leads to
        // the group. It holds nothing, so there is nothing to drop.
        unsafe {
            (*h).join_waker.take_unshared();
            Some(JoinHandle::from_raw(h))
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
                ManuallyDrop::new(JoinHandle::<T>::from_raw(h)).abort();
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
            *(*h).queue_next.get() = ptr::null();
            let tail = self.tail.get();
            if tail.is_null() {
                self.head.set(h);
            } else {
                *(*tail).queue_next.get() = h;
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
            let next = *(*h).queue_next.get();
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
                    ref_inc(h);
                    kept = true;
                }
                *(*h).queue_next.get() = if asleep { ptr::null() } else { cur };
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
                ref_dec(h);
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

    /// Move everything into `local` in arrival order. The core must be awake.
    pub(crate) unsafe fn drain_into(&self, local: &LocalQueue) -> usize {
        // SAFETY: the caller upholds this function's safety contract.
        unsafe {
            if self.head.load(Relaxed).is_null() {
                return 0;
            }
            let top = self.head.swap(ptr::null_mut(), Acquire) as TaskRef;
            self.splice(top, local)
        }
    }

    /// Close the queue and move what was in it into `local`.
    pub(crate) unsafe fn close_into(&self, local: &LocalQueue) -> usize {
        // SAFETY: the caller upholds this function's safety contract.
        unsafe {
            let top = self.head.swap(CLOSED as *mut Header, Acquire) as TaskRef;
            self.splice(top, local)
        }
    }

    unsafe fn splice(&self, top: TaskRef, local: &LocalQueue) -> usize {
        // SAFETY: the caller upholds this function's safety contract.
        unsafe {
            if top == ASLEEP || top == CLOSED {
                return 0;
            }
            // Reverse the LIFO chain.
            let mut prev: TaskRef = ptr::null();
            let mut cur = top;
            let mut n = 0;
            while !cur.is_null() {
                let next = *(*cur).queue_next.get();
                *(*cur).queue_next.get() = prev;
                prev = cur;
                cur = next;
                n += 1;
            }
            let mut cur = prev;
            while !cur.is_null() {
                let next = *(*cur).queue_next.get();
                local.push(cur);
                cur = next;
            }
            n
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
            *(*h).queue_next.get() = ptr::null();
            let mut q = self.lock();
            if q.active == 0 {
                return false;
            }
            if q.tail.is_null() {
                q.head = h;
            } else {
                *(*q.tail).queue_next.get() = h;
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
                let next = *(*last).queue_next.get();
                if next.is_null() {
                    break;
                }
                last = next;
                n += 1;
            }
            q.head = *(*last).queue_next.get();
            *(*last).queue_next.get() = ptr::null();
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
