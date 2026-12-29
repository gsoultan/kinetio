//! A thread pool for blocking and CPU-heavy work.
//!
//! Thread-per-core runtimes stall a whole core when one task blocks. This pool
//! is the escape hatch: [`spawn_blocking`] runs a closure on a pool thread and
//! returns a future for its result, so the core keeps serving I/O.
//!
//! The pool grows on demand up to a limit and idle threads exit after a while.
//! Each call uses one block of memory, which holds the closure, the result and
//! the waker together. It comes from the calling thread's task-memory recycler
//! and goes back to it with the handle, so after warmup a call whose handle is
//! awaited does not allocate.

use std::alloc::Layout;
use std::cell::UnsafeCell;
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::ptr::{self, NonNull};
use std::sync::atomic::{AtomicU8, Ordering::*};
use std::sync::{Condvar, Mutex, MutexGuard, OnceLock, PoisonError};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

const MAX_THREADS: usize = 512;
/// Under Miri a thread leaves at once, because the program may not end before
/// its threads there.
const KEEP_ALIVE: Duration = Duration::from_secs(if cfg!(miri) { 0 } else { 10 });

/// A waker is in the block, for the pool thread to take.
const WAKER: u8 = 1;
/// The pool thread has finished with the closure and closed the waker slot:
/// `DONE` follows at once.
const FINISHING: u8 = 2;
/// The result is stored, and the pool thread is done with the block.
const DONE: u8 = 4;
/// The handle is gone: the pool thread frees the block.
const HANDLE_GONE: u8 = 8;

/// The part of a call's block that the handle uses.
///
/// `result` belongs to the pool thread until `DONE` is set, then to the
/// handle. `waker` belongs to the handle, except that a pool thread that
/// sets `FINISHING` and finds `WAKER` set owns it from then on.
struct Shared<T> {
    state: AtomicU8,
    /// Layout of the whole block, which the handle cannot name.
    layout: Layout,
    result: UnsafeCell<Option<std::thread::Result<T>>>,
    waker: UnsafeCell<Option<Waker>>,
}

/// One call's memory, from the task-memory recycler. `shared` comes first,
/// so a pointer to the block is also a pointer to it.
#[repr(C)]
struct Block<F, T> {
    shared: Shared<T>,
    func: UnsafeCell<Option<F>>,
}

/// A queued call. Every one is run, exactly once.
struct Job {
    block: NonNull<()>,
    run: unsafe fn(NonNull<()>, bool),
}

// SAFETY: `spawn_blocking` requires the closure and its result to be `Send`, and the block is
// shared with the handle only as described on `Shared`.
unsafe impl Send for Job {}

impl Job {
    /// `pooled` says that this is a thread of the pool, which then counts as
    /// free again.
    fn run(self, pooled: bool) {
        // SAFETY: `run` was paired with this block by `spawn_blocking`, and `self` is consumed,
        // so it runs once.
        unsafe { (self.run)(self.block, pooled) }
    }
}

/// Run the closure in `block` and hand its result to the handle.
///
/// # Safety
/// `block` must be a `Block<F, T>` made by `spawn_blocking`, and this must
/// be called once for it.
unsafe fn run<F, T>(block: NonNull<()>, pooled: bool)
where
    F: FnOnce() -> T,
{
    let block = block.cast::<Block<F, T>>().as_ptr();
    // SAFETY: the block stays allocated until both `DONE` and `HANDLE_GONE` are set, and only
    // this call sets `DONE`. `addr_of!` keeps to the fields this thread owns at each step (see
    // `Shared`): the closure, and the result until `DONE`.
    let (state, waker) = unsafe {
        let shared = ptr::addr_of!((*block).shared);
        let state = &(*shared).state;
        if let Some(f) = (*(*block).func.get()).take() {
            let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f));
            *(*shared).result.get() = Some(r);
        }
        // Before anybody can know the result: whoever gets it may make the
        // next call at once, and that needs no other thread.
        if pooled {
            free_again();
        }
        let waker = if state.fetch_or(FINISHING, AcqRel) & WAKER != 0 {
            (*(*shared).waker.get()).take()
        } else {
            None
        };
        (state.fetch_or(DONE, AcqRel), waker)
    };
    // From here on the block may already be freed, unless the handle went
    // away first and left that to us.
    if state & HANDLE_GONE != 0 {
        // The result's destructor may take its time, or even wait for
        // another call.
        if pooled {
            busy_again();
        }
        // SAFETY: both sides are done with the block, so it is ours alone. The result is moved
        // out first, so that dropping it cannot leave the block half freed.
        let result = unsafe {
            let result = (*(*block).shared.result.get()).take();
            ptr::drop_in_place(block);
            // Not into this thread's recycler: it never takes blocks.
            crate::pool::free(block.cast(), Layout::new::<Block<F, T>>());
            result
        };
        // Nobody is left to see a panic in the result's destructor; it must
        // not take the pool thread down.
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || drop(result)));
        if pooled {
            free_again();
        }
    }
    if let Some(w) = waker {
        // A waker that panics must not take the pool thread down.
        crate::task::wake(w);
    }
}

struct State {
    queue: VecDeque<Job>,
    threads: usize,
    /// Threads that are free: they wait for a call, or are about to look for
    /// one.
    free: usize,
}

struct Pool {
    state: Mutex<State>,
    cond: Condvar,
}

fn pool() -> &'static Pool {
    static POOL: OnceLock<Pool> = OnceLock::new();
    POOL.get_or_init(|| Pool {
        state: Mutex::new(State {
            queue: VecDeque::with_capacity(64),
            threads: 0,
            free: 0,
        }),
        cond: Condvar::new(),
    })
}

/// Lock the pool's state. A job's panic is caught before it can poison the
/// lock, but should it ever be poisoned the state is still consistent (every
/// update is a single step), so carry on with it.
fn lock(pool: &Pool) -> MutexGuard<'_, State> {
    pool.state.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The CPUs this process may use, noted before a core is first pinned.
static CPUS: OnceLock<Vec<usize>> = OnceLock::new();

/// Keep pool threads off the CPU of the core that starts them. A thread
/// inherits the CPUs it may run on from the one that starts it, so without
/// this, all the work handed to the pool by one core would share that
/// core's CPU, and take it from the core. Called before cores are pinned.
pub(crate) fn stay_unpinned() {
    CPUS.get_or_init(crate::sys::allowed_cpus);
}

fn worker() {
    if let Some(cpus) = CPUS.get() {
        let _ = crate::sys::run_on(cpus);
    }
    let pool = pool();
    let mut st = lock(pool);
    st.free += 1;
    loop {
        if let Some(job) = st.queue.pop_front() {
            st.free -= 1;
            drop(st);
            job.run(true);
            st = lock(pool);
            continue;
        }
        let (guard, timeout) = pool
            .cond
            .wait_timeout(st, KEEP_ALIVE)
            .unwrap_or_else(PoisonError::into_inner);
        st = guard;
        if timeout.timed_out() && st.queue.is_empty() {
            st.free -= 1;
            st.threads -= 1;
            return;
        }
    }
}

/// This thread of the pool will look for the next call right away.
fn free_again() {
    lock(pool()).free += 1;
}

/// This thread of the pool is not free after all. A call that counts on it
/// gets another one.
#[cold]
fn busy_again() {
    let mut st = lock(pool());
    st.free -= 1;
    staff(st);
}

/// See to it that there is a thread for every call in the queue, as far as
/// the limit allows. At most one is missing. Returns false if there is none
/// at all, and none can be started.
fn staff(mut st: MutexGuard<'_, State>) -> bool {
    if st.free >= st.queue.len() || st.threads >= MAX_THREADS {
        return true;
    }
    st.threads += 1;
    drop(st);
    let started = std::thread::Builder::new()
        .name("kinetio-blocking".into())
        .spawn(worker);
    if started.is_ok() {
        return true;
    }
    let mut st = lock(pool());
    st.threads -= 1;
    st.threads > 0
}

/// Run `f` on the blocking pool and await its result.
///
/// Use this for anything that would stall a core: blocking system calls,
/// synchronous libraries, or long CPU-bound computation. If `f` panics, the
/// panic is resumed when the handle is awaited.
///
/// Works from inside or outside a runtime.
pub fn spawn_blocking<F, T>(f: F) -> BlockingHandle<T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    let layout = Layout::new::<Block<F, T>>();
    let block = crate::pool::allocate(layout).cast::<Block<F, T>>();
    // SAFETY: `allocate` returned a block of this layout, and never returns null (it aborts
    // through `handle_alloc_error`).
    let block = unsafe {
        block.write(Block {
            shared: Shared {
                state: AtomicU8::new(0),
                layout,
                result: UnsafeCell::new(None),
                waker: UnsafeCell::new(None),
            },
            func: UnsafeCell::new(Some(f)),
        });
        NonNull::new_unchecked(block)
    };
    // Made first, so that the block is freed even if something below panics.
    let handle = BlockingHandle {
        shared: block.cast(),
    };
    let job = Job {
        block: block.cast(),
        run: run::<F, T>,
    };
    let pool = pool();
    let mut st = lock(pool);
    st.queue.push_back(job);
    if st.free >= st.queue.len() {
        drop(st);
        pool.cond.notify_one();
    } else if !staff(st) {
        // Nobody would ever take the job, so run it right here instead, with
        // those of others who failed at the same time.
        let next = || lock(pool).queue.pop_front();
        while let Some(job) = next() {
            job.run(false);
        }
    }
    handle
}

/// Future for the result of [`spawn_blocking`].
pub struct BlockingHandle<T> {
    shared: NonNull<Shared<T>>,
}

// SAFETY: only `spawn_blocking` makes handles, and it requires `T: Send`. The handle's side of
// the block may be used from any one thread at a time, which `&mut self` ensures.
unsafe impl<T> Send for BlockingHandle<T> {}
// SAFETY: nothing can be done with a `&BlockingHandle` that touches the block.
unsafe impl<T> Sync for BlockingHandle<T> {}

impl<T> std::fmt::Debug for BlockingHandle<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BlockingHandle").finish_non_exhaustive()
    }
}

impl<T> Future for BlockingHandle<T> {
    type Output = T;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
        // SAFETY: the block stays allocated until this handle is dropped.
        let shared = unsafe { self.shared.as_ref() };
        let mut state = shared.state.load(Acquire);
        if state & FINISHING == 0 {
            // Take the waker slot back (if it was filled), fill it, and
            // offer it again.
            state = shared.state.fetch_and(!WAKER, AcqRel);
            if state & FINISHING == 0 {
                // SAFETY: `WAKER` is clear and `FINISHING` was not set before we cleared it, so
                // the pool thread does not touch the slot.
                let slot = unsafe { &mut *shared.waker.get() };
                match slot {
                    Some(w) if w.will_wake(cx.waker()) => {}
                    _ => *slot = Some(cx.waker().clone()),
                }
                state = shared.state.fetch_or(WAKER, AcqRel);
                if state & FINISHING == 0 {
                    return Poll::Pending;
                }
            }
            // It finished while we did that, and may not have seen our waker.
            state = shared.state.load(Acquire);
        }
        if state & DONE == 0 {
            // The result is a few instructions away.
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        // SAFETY: `DONE` is set (Acquire), so the pool thread's write of the result is visible
        // and it is ours now.
        match unsafe { (*shared.result.get()).take() } {
            Some(Ok(v)) => Poll::Ready(v),
            Some(Err(p)) => std::panic::resume_unwind(p),
            // Polled again after it returned the result: nothing more comes.
            None => Poll::Pending,
        }
    }
}

impl<T> Drop for BlockingHandle<T> {
    fn drop(&mut self) {
        let p = self.shared.as_ptr();
        // SAFETY: the block stays allocated until both `DONE` and `HANDLE_GONE` are set, and we
        // set the latter only here. If `DONE` was set first the block is ours alone: its
        // closure is gone, so dropping `Shared` drops all that is left. The result is moved out
        // first, so that a panic in its destructor cannot leave the block half freed.
        let result = unsafe {
            if (*p).state.fetch_or(HANDLE_GONE, AcqRel) & DONE == 0 {
                return;
            }
            let layout = (*p).layout;
            let result = (*(*p).result.get()).take();
            ptr::drop_in_place(p);
            crate::pool::deallocate(p.cast(), layout);
            result
        };
        drop(result);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use std::sync::Arc;
    use std::task::Wake;

    struct Unpark(std::thread::Thread);
    impl Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }

    fn poll<T>(h: &mut BlockingHandle<T>) -> Poll<T> {
        // A new waker each time, so that every poll replaces the last one.
        let waker = Waker::from(Arc::new(Unpark(std::thread::current())));
        Pin::new(h).poll(&mut Context::from_waker(&waker))
    }

    fn wait<T>(mut h: BlockingHandle<T>) -> T {
        loop {
            if let Poll::Ready(v) = poll(&mut h) {
                return v;
            }
            std::thread::park();
        }
    }

    /// Counts its drops.
    struct Counted(Arc<AtomicUsize>);
    impl Drop for Counted {
        fn drop(&mut self) {
            self.0.fetch_add(1, SeqCst);
        }
    }

    const ROUNDS: usize = if cfg!(miri) { 60 } else { 20_000 };

    /// Needs no runtime, so Miri can check it. Every closure and every
    /// result is dropped once, whichever side lets go of the block last.
    #[test]
    fn results_and_drops_race() {
        let (closures, results) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        for i in 0..ROUNDS {
            let (c, r) = (Counted(closures.clone()), Counted(results.clone()));
            let mut h = spawn_blocking(move || {
                let _c = c;
                (i, r)
            });
            match i % 4 {
                0 => drop(h),
                1 => drop((poll(&mut h), h)),
                2 => {
                    // Polled here first, then moved to another thread.
                    let got = match poll(&mut h) {
                        Poll::Ready(v) => v.0,
                        Poll::Pending => std::thread::spawn(move || wait(h).0).join().unwrap(),
                    };
                    assert_eq!(got, i);
                }
                _ => assert_eq!(wait(h).0, i),
            }
        }
        // Calls whose handle is gone may still be running.
        while results.load(SeqCst) < ROUNDS {
            std::thread::yield_now();
        }
        assert_eq!(closures.load(SeqCst), ROUNDS);
        assert_eq!(results.load(SeqCst), ROUNDS);
    }

    /// A result whose destructor panics after the handle went away does not
    /// take the pool thread with it.
    #[test]
    fn panicking_result_destructor_is_contained() {
        struct Bad;
        impl Drop for Bad {
            fn drop(&mut self) {
                if !std::thread::panicking() {
                    std::panic::resume_unwind(Box::new(()));
                }
            }
        }
        for _ in 0..4 {
            let dropped = Arc::new(AtomicUsize::new(0));
            let d = dropped.clone();
            drop(spawn_blocking(move || {
                while d.load(SeqCst) == 0 {
                    std::thread::yield_now();
                }
                Bad
            }));
            dropped.store(1, SeqCst);
        }
        assert_eq!(wait(spawn_blocking(|| 7)), 7);
    }
}
