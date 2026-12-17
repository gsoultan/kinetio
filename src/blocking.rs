//! A thread pool for blocking and CPU-heavy work.
//!
//! Thread-per-core runtimes stall a whole core when one task blocks. This pool
//! is the escape hatch: [`spawn_blocking`] runs a closure on a pool thread and
//! returns a future for its result, so the core keeps serving I/O.
//!
//! The pool grows on demand up to a limit and idle threads exit after a while.
//! Each call makes exactly one allocation, which holds the closure, the result
//! and the waker together.

use std::cell::UnsafeCell;
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU8, Ordering::*};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use crate::atomic_waker::AtomicWaker;

const MAX_THREADS: usize = 512;
const KEEP_ALIVE: Duration = Duration::from_secs(10);

trait Job: Send + Sync {
    fn run(&self);
}

trait Output<T>: Send + Sync {
    fn poll_output(&self, cx: &mut Context<'_>) -> Poll<std::thread::Result<T>>;
}

const PENDING: u8 = 0;
const DONE: u8 = 1;
const TAKEN: u8 = 2;

struct Cell<F, T> {
    state: AtomicU8,
    func: UnsafeCell<Option<F>>,
    result: UnsafeCell<Option<std::thread::Result<T>>>,
    waker: AtomicWaker,
}

// SAFETY: `func` is taken once by the pool thread that dequeued the job, and `result` is
// written by that thread before `state` becomes `DONE` (Release) and read by the handle only
// after it sees `DONE` (Acquire). So `F` and `T` only ever move between threads, never get
// shared.
unsafe impl<F: Send, T: Send> Send for Cell<F, T> {}
// SAFETY: see `Send` above.
unsafe impl<F: Send, T: Send> Sync for Cell<F, T> {}

impl<F, T> Job for Cell<F, T>
where
    F: FnOnce() -> T + Send,
    T: Send,
{
    fn run(&self) {
        // SAFETY: only the one pool thread that dequeued this job runs it, once.
        let Some(f) = (unsafe { (*self.func.get()).take() }) else {
            return;
        };
        let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f));
        // SAFETY: the handle does not read `result` until `state` is `DONE`, which we set after
        // this write.
        unsafe { *self.result.get() = Some(r) };
        self.state.store(DONE, Release);
        self.waker.wake();
    }
}

impl<F, T> Output<T> for Cell<F, T>
where
    F: FnOnce() -> T + Send,
    T: Send,
{
    fn poll_output(&self, cx: &mut Context<'_>) -> Poll<std::thread::Result<T>> {
        match self.state.load(Acquire) {
            DONE => {}
            // Polled again after it returned the result: nothing more comes.
            TAKEN => return Poll::Pending,
            _ => {
                self.waker.register(cx.waker());
                if self.state.load(Acquire) != DONE {
                    return Poll::Pending;
                }
            }
        }
        self.state.store(TAKEN, Relaxed);
        // SAFETY: we saw `DONE` (Acquire), so the pool thread's write to `result` is visible
        // and finished; only this handle reads it.
        match unsafe { (*self.result.get()).take() } {
            Some(r) => Poll::Ready(r),
            None => Poll::Pending,
        }
    }
}

struct State {
    queue: VecDeque<Arc<dyn Job>>,
    threads: usize,
    idle: usize,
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
            idle: 0,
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

fn worker() {
    let pool = pool();
    let mut st = lock(pool);
    loop {
        if let Some(job) = st.queue.pop_front() {
            drop(st);
            job.run();
            drop(job);
            st = lock(pool);
            continue;
        }
        st.idle += 1;
        let (guard, timeout) = pool
            .cond
            .wait_timeout(st, KEEP_ALIVE)
            .unwrap_or_else(PoisonError::into_inner);
        st = guard;
        st.idle -= 1;
        if timeout.timed_out() && st.queue.is_empty() {
            st.threads -= 1;
            return;
        }
    }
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
    let cell = Arc::new(Cell {
        state: AtomicU8::new(PENDING),
        func: UnsafeCell::new(Some(f)),
        result: UnsafeCell::new(None),
        waker: AtomicWaker::new(),
    });
    let job: Arc<dyn Job> = cell.clone();
    let pool = pool();
    let mut st = lock(pool);
    st.queue.push_back(job);
    if st.idle >= st.queue.len() {
        drop(st);
        pool.cond.notify_one();
    } else if st.threads < MAX_THREADS {
        st.threads += 1;
        drop(st);
        let spawned = std::thread::Builder::new()
            .name("kinetio-blocking".into())
            .spawn(worker);
        if spawned.is_err() {
            let mut st = lock(pool);
            st.threads -= 1;
            if st.threads == 0 {
                // No thread could be started and none is running: nobody
                // would ever take the job, so run it right here instead.
                let job = st.queue.pop_back();
                drop(st);
                if let Some(job) = job {
                    job.run();
                }
            }
        }
    }
    BlockingHandle { inner: cell }
}

/// Future for the result of [`spawn_blocking`].
pub struct BlockingHandle<T> {
    inner: Arc<dyn Output<T>>,
}

impl<T> std::fmt::Debug for BlockingHandle<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BlockingHandle").finish_non_exhaustive()
    }
}

impl<T> Future for BlockingHandle<T> {
    type Output = T;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
        match self.inner.poll_output(cx) {
            Poll::Ready(Ok(v)) => Poll::Ready(v),
            Poll::Ready(Err(p)) => std::panic::resume_unwind(p),
            Poll::Pending => Poll::Pending,
        }
    }
}
