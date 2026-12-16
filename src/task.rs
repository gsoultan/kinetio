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
pub(crate) const REF_ONE: usize = 1 << 6;
const REF_MASK: usize = !(REF_ONE - 1);

pub(crate) type TaskRef = *const Header;

#[repr(C)]
pub(crate) struct Header {
    pub(crate) state: AtomicUsize,
    vtable: &'static Vtable,
    /// Owning core. Fixed before the task is first polled: a task spawned
    /// with `spawn_balanced` gets its owner when a core takes it.
    pub(crate) owner: AtomicPtr<Shared>,
    /// Next task in whichever run queue (local or remote) holds this task.
    pub(crate) queue_next: UnsafeCell<TaskRef>,
    /// Links in the owner's list of live tasks. Owner thread only.
    pub(crate) owned_prev: Cell<TaskRef>,
    pub(crate) owned_next: Cell<TaskRef>,
    /// True while the owner is polling the future. Owner thread only.
    running: Cell<bool>,
    /// The `JoinHandle` lives on another core (`spawn_on`), so the join
    /// waker must be exchanged atomically. Fixed at creation.
    remote_join: bool,
    /// Join waker for local tasks: only the owner thread touches it.
    local_join_waker: UnsafeCell<Option<Waker>>,
    /// Join waker for `spawn_on` tasks.
    join_waker: AtomicWaker,
}

// SAFETY: a `Header` is shared between threads only through its atomics (`state`, `owner`,
// `join_waker`) and, under the run-queue protocol, `queue_next`. The `Cell` fields and
// `local_join_waker` are touched only on the owner thread, as documented on each field.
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
            let res = {
                let fut = match stage {
                    Stage::Running(f) => Pin::new_unchecked(f),
                    _ => return true,
                };
                let waker = ManuallyDrop::new(Waker::from_raw(RawWaker::new(
                    h as *const (),
                    &WAKER_VTABLE,
                )));
                let mut cx = Context::from_waker(&waker);
                catch_unwind(AssertUnwindSafe(|| fut.poll(&mut cx)))
            };
            match res {
                Ok(Poll::Pending) => false,
                Ok(Poll::Ready(v)) => {
                    *stage = Stage::Finished(Ok(v));
                    true
                }
                Err(p) => {
                    *stage = Stage::Finished(Err(JoinError::Panic(p)));
                    true
                }
            }
        }
    }

    unsafe fn cancel(h: TaskRef) {
        // SAFETY: the caller upholds this function's safety contract.
        unsafe {
            let stage = Self::stage(h);
            if let Stage::Running(_) = stage {
                // Dropping a future can panic; contain it like a poll would.
                let _ = catch_unwind(AssertUnwindSafe(|| *stage = Stage::Consumed));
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
            let _ = catch_unwind(AssertUnwindSafe(|| *stage = Stage::Consumed));
        }
    }

    /// Allocate a task in the recycler and return its header.
    fn allocate(future: F, owner: *const Shared, state: usize, remote_join: bool) -> TaskRef {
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
                        running: Cell::new(false),
                        remote_join,
                        local_join_waker: UnsafeCell::new(None),
                        join_waker: AtomicWaker::new(),
                    },
                    stage: UnsafeCell::new(Stage::Running(future)),
                },
            );
        }
        p as TaskRef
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

/// Wake whoever awaits the task's `JoinHandle`.
#[inline]
unsafe fn wake_join(h: TaskRef) {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        if (*h).remote_join {
            (*h).join_waker.wake();
        } else if let Some(w) = (*(*h).local_join_waker.get()).take() {
            w.wake();
        }
    }
}

/// Mark the task notified and schedule it, unless it already is.
#[inline]
pub(crate) unsafe fn wake_by_ref(h: TaskRef) {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        let state = &(*h).state;
        let mut cur = state.load(Acquire);
        loop {
            if cur & (NOTIFIED | COMPLETE | CANCELLED) != 0 {
                return;
            }
            // Take a reference for the queue entry in the same step.
            match state.compare_exchange_weak(cur, (cur | NOTIFIED) + REF_ONE, AcqRel, Acquire) {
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
/// the common case is one atomic step instead of two.
unsafe fn waker_wake(p: *const ()) {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        let h = p as TaskRef;
        let state = &(*h).state;
        let mut cur = state.load(Acquire);
        loop {
            if cur & (NOTIFIED | COMPLETE | CANCELLED) != 0 {
                // Nothing to queue: just let go of the waker's reference.
                ref_dec(h);
                return;
            }
            match state.compare_exchange_weak(cur, cur | NOTIFIED, AcqRel, Acquire) {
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
/// a local spawn (already on the owner's task list) and false for
/// `spawn_on`, whose `JoinHandle` stays on the spawning core.
pub(crate) fn new_task<F>(
    future: F,
    owner: *const Shared,
    bound: bool,
) -> (TaskRef, JoinHandle<F::Output>)
where
    F: Future + 'static,
    F::Output: 'static,
{
    let mut state = NOTIFIED | JOIN_INTEREST | (3 * REF_ONE);
    if bound {
        state |= BOUND;
    }
    let h = TaskCell::<F>::allocate(future, owner, state, !bound);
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
/// Must run on the owner thread with the owner's context installed.
pub(crate) unsafe fn run(h: TaskRef, bind: impl FnOnce(TaskRef)) {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        // BOUND is only ever set on this thread, so a plain load sees it.
        if (*h).state.load(Relaxed) & BOUND != 0 {
            return run_bound(h);
        }
        let state = (*h).state.fetch_and(!NOTIFIED, AcqRel);
        if state & COMPLETE != 0 {
            ref_dec(h);
            return;
        }
        (*h).state.fetch_or(BOUND, Relaxed);
        bind(h);
        if state & CANCELLED != 0 {
            ((*h).vtable.cancel)(h);
            complete(h);
            // The queue's reference and the task list's, together.
            ref_dec_n(h, 2);
            return;
        }
        (*h).running.set(true);
        let done = ((*h).vtable.poll)(h);
        (*h).running.set(false);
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
            (*h).running.set(true);
            let done = ((*h).vtable.poll)(h);
            (*h).running.set(false);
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
        if !(*h).remote_join && (*h).state.load(Relaxed) & JOIN_INTEREST != 0 {
            // COMPLETE is clear, so adding it sets it.
            let prev = (*h).state.fetch_add(COMPLETE.wrapping_sub(REF_ONE), AcqRel);
            debug_assert!(prev & COMPLETE == 0 && prev & REF_MASK >= 2 * REF_ONE);
            wake_join(h);
            crate::runtime::unlink_owned(h);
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
        if prev & JOIN_INTEREST == 0 {
            ((*h).vtable.drop_stage)(h);
        } else {
            wake_join(h);
        }
        crate::runtime::unlink_owned(h);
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
        // SAFETY: the handle holds a reference, so the task is alive. `local_join_waker` is
        // touched only on the owner thread, which is this one for a local task (`JoinHandle` is
        // `!Send`), and `read_output` writes an `Option<Result<T, JoinError>>`, the type of
        // `out`.
        unsafe {
            if (*h).state.load(Acquire) & COMPLETE == 0 {
                if (*h).remote_join {
                    (*h).join_waker.register(cx.waker());
                    if (*h).state.load(Acquire) & COMPLETE == 0 {
                        return Poll::Pending;
                    }
                } else {
                    // Same thread as the task: completion cannot race us.
                    let slot = &mut *(*h).local_join_waker.get();
                    match slot {
                        Some(w) if w.will_wake(cx.waker()) => {}
                        _ => *slot = Some(cx.waker().clone()),
                    }
                    return Poll::Pending;
                }
            }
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
            if !(*h).remote_join && (self.taken || state.load(Acquire) & COMPLETE == 0) {
                // Nothing left to drop here, and (local task) completion
                // cannot happen concurrently: clear interest and release our
                // reference in one step. JOIN_INTEREST is set, so subtracting
                // it clears it.
                let prev = state.fetch_sub(JOIN_INTEREST + REF_ONE, AcqRel);
                if prev & REF_MASK == REF_ONE {
                    dealloc(h);
                }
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

/// Lock-free multi-producer, single-consumer intrusive stack used for wakes
/// and spawns that come from other threads. The consumer takes the whole
/// stack in one swap and reverses it to restore FIFO order.
pub(crate) struct RemoteQueue {
    head: std::sync::atomic::AtomicPtr<Header>,
}

impl RemoteQueue {
    pub(crate) const fn new() -> Self {
        RemoteQueue {
            head: std::sync::atomic::AtomicPtr::new(ptr::null_mut()),
        }
    }

    /// Push a task. Returns false if the queue is closed.
    pub(crate) unsafe fn push(&self, h: TaskRef) -> bool {
        // SAFETY: the caller upholds this function's safety contract.
        unsafe {
            let mut cur = self.head.load(Relaxed);
            loop {
                if std::ptr::eq(cur, CLOSED) {
                    return false;
                }
                *(*h).queue_next.get() = cur;
                match self
                    .head
                    .compare_exchange_weak(cur, h as *mut Header, Release, Relaxed)
                {
                    Ok(_) => return true,
                    Err(actual) => cur = actual,
                }
            }
        }
    }

    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        let h = self.head.load(SeqCst) as TaskRef;
        h.is_null() || h == CLOSED
    }

    /// Move everything into `local` in arrival order.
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
            if top == CLOSED {
                return 0;
            }
            self.splice(top, local)
        }
    }

    unsafe fn splice(&self, top: TaskRef, local: &LocalQueue) -> usize {
        // SAFETY: the caller upholds this function's safety contract.
        unsafe {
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
            self.len.fetch_add(1, Release);
            true
        }
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.len.load(Acquire)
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
