//! The executor: one core per thread, plus the multi-core launcher.

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::io;
use std::marker::PhantomData;
use std::pin::{pin, Pin};
use std::ptr;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::*};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll, RawWaker, RawWakerVTable, Waker};
use std::time::{Duration, Instant};

use crate::buf::FixedPool;
use crate::driver::{Driver, DriverKind};
use crate::sys;
use crate::task::{self, Injector, JoinHandle, LocalQueue, OwnedList, RemoteQueue, TaskRef};
use crate::time::Timers;
use crate::trial::Trial;

/// Tasks run per scheduler tick before the core checks I/O, timers and
/// cross-thread work again.
const BUDGET: usize = 64;

/// Reads, writes and channel messages one task may finish in one poll. A
/// task whose socket or channel always has more for it would otherwise never
/// return to the scheduler, and every other task, timer and connection on
/// its core would wait. Tokio uses the same number.
const TURN: u32 = 128;

/// An idle core polls before sleeping only while its idle gaps average less
/// than the polling limit ([`Builder::spin`]) divided by this, or if polling
/// proves to get more done (see `trial`) for gaps up to three times that.
const SPIN_GAP_SHARE: u32 = 2;

/// Nanoseconds from the first call in this process to `t`.
fn clock(t: Instant) -> u64 {
    static START: OnceLock<Instant> = OnceLock::new();
    t.saturating_duration_since(*START.get_or_init(|| t))
        .as_nanos() as u64
}

// ---------------------------------------------------------------------------
// Shared state: the part of a core that other threads may touch
// ---------------------------------------------------------------------------

/// What other cores write and what the owning core writes are on separate
/// cache lines. A busy `block_on` stores `main_woken` twice per pass. On the
/// same line as `remote` that slows every push from another core, and on ARM
/// without LSE atomics it can stall one for seconds, because each such store
/// makes the pushing core start over. (128 bytes: x86 CPUs fetch lines in
/// pairs, and some ARM CPUs have lines that long.)
#[repr(C, align(128))]
pub(crate) struct Shared {
    remote: RemoteQueue,
    /// Tasks created for this core by other threads (`spawn_on`).
    remote_spawned: AtomicU64,
    /// Tasks of this core whose memory was freed on another thread.
    remote_freed: AtomicU64,
    flags: Flags,
    /// What wakes the core from its sleep in the driver (`sys::notifier`):
    /// an eventfd on Linux, the core's kqueue on macOS, its I/O completion
    /// port on Windows.
    eventfd: i32,
    index: usize,
}

/// The flags in [`Shared`] that the owning core writes most.
#[repr(align(128))]
struct Flags {
    /// The core is (about to be) blocked in `io_uring_enter`.
    sleeping: AtomicBool,
    /// The `block_on` future was woken.
    main_woken: AtomicBool,
}

impl Shared {
    fn new(index: usize) -> io::Result<Arc<Shared>> {
        let eventfd = sys::notifier()?;
        Ok(Arc::new(Shared {
            remote: RemoteQueue::new(),
            remote_spawned: AtomicU64::new(0),
            remote_freed: AtomicU64::new(0),
            flags: Flags {
                sleeping: AtomicBool::new(false),
                main_woken: AtomicBool::new(false),
            },
            eventfd,
            index,
        }))
    }

    /// Wake the core if it is asleep. Costs one atomic swap when it is awake.
    #[inline]
    fn unpark(&self) {
        if self.flags.sleeping.load(SeqCst) && self.flags.sleeping.swap(false, SeqCst) {
            // `eventfd` stays open as long as `self`.
            sys::notify(self.eventfd);
        }
    }
}

impl Drop for Shared {
    fn drop(&mut self) {
        sys::close_notifier(self.eventfd);
    }
}

// ---------------------------------------------------------------------------
// Core: everything owned by one thread
// ---------------------------------------------------------------------------

pub(crate) struct Core {
    shared: Arc<Shared>,
    shared_ptr: *const Shared,
    queue: LocalQueue,
    owned: OwnedList,
    driver: RefCell<Driver>,
    timers: RefCell<Timers>,
    siblings: Arc<[Arc<Shared>]>,
    /// Unstarted tasks any core may take (`spawn_balanced`).
    injector: Arc<Injector>,
    /// Scheduler passes, to look at the injector now and then while busy.
    ticks: Cell<u32>,
    fixed: Option<Rc<FixedPool>>,
    shutting_down: Cell<bool>,
    /// Tasks spawned and freed on this thread. Tasks only point at
    /// `Shared` by raw pointer (no per-task refcount); these counters tell
    /// the runtime at drop whether any task memory still refers to it.
    spawned: Cell<u64>,
    freed: Cell<u64>,
    hooks: Hooks,
    /// Longest time to poll for work before sleeping, in ns; 0 disables.
    spin_max: u32,
    /// Running estimate of how long this core stays idle, in ns.
    idle_gap_ns: Cell<u32>,
    /// What the task being polled has left of its [`TURN`].
    turn: Turn,
    /// Tasks this core has run, for `trial`.
    tasks_run: Cell<u64>,
    /// Whether polling pays when the gaps alone do not tell.
    trial: Trial,
    /// Failed calls into the kernel's I/O interface in a row.
    io_failures: Cell<u32>,
}

/// How much more the task being polled may do before it has to let others
/// run. Operations that find it used up stay pending and wake their task, so
/// the task continues after the others had their go, and nothing is lost.
pub(crate) struct Turn {
    left: Cell<u32>,
    /// A task was stopped since the scheduler last looked.
    cut: Cell<bool>,
}

impl Turn {
    /// Before a task is polled.
    #[inline(always)]
    fn start(&self) {
        self.left.set(TURN);
    }

    /// Whether the task may finish one more operation, which this counts.
    /// If not, the caller must wake the task and return `Pending`.
    #[inline(always)]
    pub(crate) fn take(&self) -> bool {
        match self.left.get().checked_sub(1) {
            Some(left) => {
                self.left.set(left);
                true
            }
            None => {
                self.cut.set(true);
                false
            }
        }
    }
}

/// The running task's [`Turn`], for operations that do not go through the
/// driver. `None` outside a runtime, where nothing is counted.
pub(crate) struct Spend(Option<&'static Turn>);

impl Spend {
    /// The operation finished. One that has to wait must not count: a task
    /// that waits for hundreds of things at once would use up its turn on
    /// the first ones each time and never look at the rest.
    #[inline(always)]
    pub(crate) fn done(self) {
        if let Some(turn) = self.0 {
            turn.take();
        }
    }
}

/// Ready if the running task may finish one more operation, otherwise
/// pending with the task woken. Call [`Spend::done`] if the operation did
/// finish.
#[inline]
pub(crate) fn poll_turn(cx: &mut Context<'_>) -> Poll<Spend> {
    let turn = current_core_ref().map(|c| &c.turn);
    match turn {
        Some(t) if t.left.get() == 0 => {
            t.cut.set(true);
            cx.waker().wake_by_ref();
            Poll::Pending
        }
        _ => Poll::Ready(Spend(turn)),
    }
}

thread_local! {
    static CURRENT: Cell<*const Core> = const { Cell::new(ptr::null()) };
}

#[inline(always)]
fn current() -> *const Core {
    CURRENT.with(|c| c.get())
}

/// The current core, or `None` outside a runtime.
#[inline(always)]
fn current_core_ref() -> Option<&'static Core> {
    let c = current();
    if c.is_null() {
        return None;
    }
    // SAFETY: `CURRENT` is non-null only while a `Runtime` is entered on this thread
    // (`EnterGuard` and `Runtime::drop` restore it), and the `Core` it points to is boxed and
    // outlives that. The `'static` is a white lie: callers use the reference only within the
    // current call, never across an await.
    Some(unsafe { &*c })
}

/// What I/O started outside a runtime fails with.
pub(crate) fn no_runtime_error() -> io::Error {
    io::Error::other(NO_RUNTIME)
}

const NO_RUNTIME: &str = "not inside a kinetio runtime";

#[inline]
pub(crate) fn try_with_driver<R>(f: impl FnOnce(&mut Driver) -> R) -> Option<R> {
    let c = current();
    if c.is_null() {
        return None;
    }
    // SAFETY: see `expect_current`.
    let core = unsafe { &*c };
    let mut d = core.driver.try_borrow_mut().ok()?;
    Some(f(&mut d))
}

/// [`try_with_driver`], with the running task's [`Turn`] as well.
#[inline]
pub(crate) fn try_with_driver_and_turn<R>(f: impl FnOnce(&mut Driver, &Turn) -> R) -> Option<R> {
    let core = current_core_ref()?;
    let mut d = core.driver.try_borrow_mut().ok()?;
    Some(f(&mut d, &core.turn))
}

#[inline]
pub(crate) fn try_with_timers<R>(f: impl FnOnce(&mut Timers) -> R) -> Option<R> {
    let c = current();
    if c.is_null() {
        return None;
    }
    // SAFETY: see `expect_current`.
    let core = unsafe { &*c };
    let mut t = core.timers.try_borrow_mut().ok()?;
    Some(f(&mut t))
}

pub(crate) fn fixed_pool() -> Option<Rc<FixedPool>> {
    let c = current();
    if c.is_null() {
        return None;
    }
    // SAFETY: see `expect_current`.
    unsafe { (*c).fixed.clone() }
}

/// Put a notified task on its owner's run queue. Takes the queue reference
/// the caller already added.
pub(crate) unsafe fn schedule(h: TaskRef) {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        let owner = (*h).owner.load(Relaxed) as *const Shared;
        let c = current();
        if !c.is_null() && (*c).shared_ptr == owner && !(*c).shutting_down.get() {
            (*c).queue.push(h);
            return;
        }
        if (*owner).remote.push(h) {
            (*owner).unpark();
        } else {
            // The owning core has shut down.
            task::reject(h);
        }
    }
}

/// A task's memory was released. Must be the task's last access to `owner`.
#[inline]
pub(crate) unsafe fn task_freed(owner: *const Shared) {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        let c = current();
        if !c.is_null() && (*c).shared_ptr == owner {
            (*c).freed.set((*c).freed.get() + 1);
        } else {
            (*owner).remote_freed.fetch_add(1, Release);
        }
    }
}

pub(crate) unsafe fn unlink_owned(h: TaskRef) {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        // Tasks complete only while their own core runs them, so the core is
        // always there.
        if let Some(core) = current_core_ref() {
            core.owned.remove(h);
        }
    }
}

impl Core {
    fn new(
        builder: &Builder,
        shared: Arc<Shared>,
        siblings: Arc<[Arc<Shared>]>,
        injector: Arc<Injector>,
    ) -> io::Result<Box<Core>> {
        let mut driver = Driver::new(builder.entries, shared.eventfd, builder.driver)?;
        if let Some((count, size)) = builder.buffer_ring {
            driver.setup_pool(count, size)?;
        }
        let fixed = match builder.fixed_buffers {
            Some((count, size)) => {
                let pool =
                    // SAFETY: the pool's memory is kept alive by the `FixedPool` that the core
                    // holds until after its driver (and so the ring) is dropped.
                    FixedPool::new(count, size, |iov| unsafe { driver.register_buffers(iov) });
                match pool {
                    Ok(p) => Some(p),
                    Err(e) if builder.fixed_buffers_required => return Err(e),
                    Err(_) => None,
                }
            }
            None => None,
        };
        let shared_ptr = Arc::as_ptr(&shared);
        Ok(Box::new(Core {
            shared,
            shared_ptr,
            queue: LocalQueue::new(),
            owned: OwnedList::new(),
            driver: RefCell::new(driver),
            timers: RefCell::new(Timers::new(builder.timer_capacity)),
            siblings,
            injector,
            ticks: Cell::new(0),
            fixed,
            shutting_down: Cell::new(false),
            spawned: Cell::new(0),
            freed: Cell::new(0),
            hooks: builder.hooks.clone(),
            spin_max: builder.spin.as_nanos().min(u32::MAX as u128) as u32,
            // Start at the limit: no polling until a short gap is seen.
            idle_gap_ns: Cell::new(builder.spin.as_nanos().min(u32::MAX as u128) as u32),
            turn: Turn {
                left: Cell::new(TURN),
                cut: Cell::new(false),
            },
            tasks_run: Cell::new(0),
            trial: Trial::default(),
            io_failures: Cell::new(0),
        }))
    }

    fn spawn<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        self.spawned.set(self.spawned.get() + 1);
        let (h, join) = task::new_task(future, self.shared_ptr, true);
        // SAFETY: `h` was just created and is on no list or queue yet; we are on its owner
        // thread.
        unsafe {
            self.owned.push(h);
            self.queue.push(h);
        }
        join
    }

    /// One scheduler pass. Returns after running at most `BUDGET` tasks and
    /// checking I/O, or after sleeping when there was nothing to do.
    fn tick(&self) {
        let mut ran = 0;
        for _ in 0..BUDGET {
            self.turn.start();
            match self.queue.pop() {
                // SAFETY: `h` came off this core's own run queue, carrying the queue's
                // reference, and we are on its owner thread with the core installed.
                Some(h) => unsafe { task::run(h, |h| self.owned.push(h)) },
                None => break,
            }
            ran += 1;
        }
        self.tasks_run.set(self.tasks_run.get().wrapping_add(ran));
        // SAFETY: only the owning core drains its remote queue, and we are that core.
        unsafe { self.shared.remote.drain_into(&self.queue) };
        let ticks = self.ticks.get().wrapping_add(1);
        self.ticks.set(ticks);
        // A task used up its turn, so this pass took long: look at everything
        // now instead of after many more passes like it.
        let long = self.turn.cut.replace(false);
        if self.queue.is_empty() || long || ticks % 32 == 0 {
            self.take_injected();
        }

        let idle = self.queue.is_empty() && !self.shared.flags.main_woken.load(Acquire);
        if idle {
            self.park();
        } else {
            let r = if long {
                self.driver.borrow_mut().poll_now()
            } else {
                self.driver.borrow_mut().poll()
            };
            self.check_driver(r);
            // Reading the clock costs about as much as running a task, so a
            // busy core looks at its timers every 16 passes, as Tokio does
            // every 61 polls. An idle core checks them on every wake-up.
            if long || ticks % 16 == 0 {
                self.fire_timers();
            }
        }
    }

    /// Take a fair share of the unstarted tasks in the runtime-wide queue
    /// (at most 32, in one lock) and make them ours.
    #[inline]
    fn take_injected(&self) {
        let len = self.injector.len();
        if len == 0 {
            return;
        }
        let share = (len / self.siblings.len()).clamp(1, 32);
        let mut h = self.injector.pop_batch(share);
        while !h.is_null() {
            // SAFETY: `h` is a task chain `pop_batch` handed to us alone; each task is
            // unstarted and owned by nobody until `adopt`.
            unsafe {
                let next = *(*h).queue_next.get();
                self.adopt(h);
                h = next;
            }
        }
    }

    /// Become the owner of an unstarted, unbound task and queue it.
    unsafe fn adopt(&self, h: TaskRef) {
        // SAFETY: the caller upholds this function's safety contract.
        unsafe {
            (*h).owner.store(self.shared_ptr as *mut Shared, Relaxed);
            self.spawned.set(self.spawned.get() + 1);
            self.queue.push(h);
        }
    }

    /// Queue an unstarted task for whichever core is free first, and wake
    /// one sleeping core to take it.
    unsafe fn inject(&self, h: TaskRef) {
        // SAFETY: the caller upholds this function's safety contract.
        unsafe {
            if !self.injector.push(h) {
                self.adopt(h);
                return;
            }
            for s in self.siblings.iter() {
                if !ptr::eq(Arc::as_ptr(s), self.shared_ptr) && s.flags.sleeping.load(SeqCst) {
                    s.unpark();
                    return;
                }
            }
        }
    }

    #[inline]
    fn fire_timers(&self) {
        let mut timers = self.timers.borrow_mut();
        if !timers.is_empty() {
            timers.fire(Instant::now());
        }
    }

    /// Sleep in the kernel until I/O completes, a timer is due, or another
    /// thread wakes us. Uses no CPU while asleep.
    fn park(&self) {
        let timeout = self
            .timers
            .borrow_mut()
            .next_deadline()
            .map(|d| d.saturating_duration_since(Instant::now()));
        self.shared.flags.sleeping.store(true, SeqCst);
        let must_stay_awake = !self.shared.remote.is_empty()
            || self.shared.flags.main_woken.load(SeqCst)
            || self.injector.len() > 0;
        let r = if must_stay_awake {
            self.shared.flags.sleeping.store(false, Relaxed);
            self.driver.borrow_mut().poll()
        } else {
            // The gap starts here: polling and then sleeping are one spell.
            let t0 = (self.spin_max != 0).then(Instant::now);
            if t0.is_some_and(|t0| self.spin(timeout, t0)) {
                self.shared.flags.sleeping.store(false, Relaxed);
                Ok(())
            } else {
                if let Some(h) = &self.hooks.park {
                    h();
                }
                let r = self.driver.borrow_mut().park(timeout);
                self.shared.flags.sleeping.store(false, Relaxed);
                if let Some(t0) = t0 {
                    self.note_idle(t0.elapsed());
                }
                if let Some(h) = &self.hooks.unpark {
                    h();
                }
                r
            }
        };
        self.check_driver(r);
        self.fire_timers();
    }

    /// Handle the result of a call into the kernel's I/O interface.
    ///
    /// The calls already treat "interrupted", "try again" and "busy" as
    /// success, so an error here is something the kernel refused outright
    /// (out of memory, for instance). The core never stops for it: it counts
    /// the error (see [`Stats::io_errors`]), tells the
    /// [`on_io_error`](Builder::on_io_error) hook, and pauses briefly before
    /// trying again, so a persistent failure does not spin a CPU. The pause
    /// doubles with each failure in a row, up to 10 ms, and resets on the
    /// first success.
    #[inline]
    fn check_driver(&self, r: io::Result<()>) {
        match r {
            Ok(()) => {
                if self.io_failures.get() != 0 {
                    self.io_failures.set(0);
                }
            }
            Err(e) => self.driver_failed(&e),
        }
    }

    #[cold]
    fn driver_failed(&self, e: &io::Error) {
        self.driver.borrow_mut().note_error(e);
        if let Some(h) = &self.hooks.io_error {
            h(self.shared.index, e);
        }
        let n = self.io_failures.get().saturating_add(1);
        self.io_failures.set(n);
        let pause = Duration::from_micros(100u64 << n.min(7)).min(Duration::from_millis(10));
        std::thread::sleep(pause);
    }

    /// Before sleeping, poll for work for up to `spin_max`, if this core's
    /// recent idle gaps were short. `t0` is when the core ran out of work.
    /// Returns whether work arrived.
    ///
    /// Waking a sleeping thread costs the waker a few microseconds (an
    /// inter-processor interrupt, and a VM exit on virtual machines), which
    /// under a steady stream of requests is more than the work itself.
    /// When gaps are longer than that this does nothing, so an idle or
    /// lightly loaded core still sleeps at once and burns no CPU.
    fn spin(&self, timeout: Option<Duration>, t0: Instant) -> bool {
        let gap = self.idle_gap_ns.get();
        let short = self.spin_max / SPIN_GAP_SHARE;
        // Polling a gap costs its whole length in CPU and saves one sleep and
        // wake-up. While gaps are short that always pays. In the range above,
        // it pays only if it makes the next work come sooner, so try it out.
        // Once polling has proved itself, a long gap or two is no reason to
        // stop.
        let long = short.saturating_mul(if self.trial.wins() { 6 } else { 3 });
        let pays = if self.trial.running() || (short..long).contains(&gap) {
            self.trial.poll(clock(t0), self.tasks_run.get())
        } else {
            gap < short
        };
        if !pays {
            return false;
        }
        let mut budget = self.spin_max;
        if let Some(t) = timeout {
            budget = budget.min(t.as_nanos().min(u32::MAX as u128) as u32);
        }
        loop {
            for _ in 0..16 {
                // Cheap when idle: with io_uring this reads two ring
                // counters and a flag, and enters the kernel only if it has
                // task work or completions for us.
                let r = self.driver.borrow_mut().poll_now();
                if let Err(e) = r {
                    self.driver_failed(&e);
                    return false;
                }
                if !self.queue.is_empty()
                    || !self.shared.remote.is_empty()
                    || self.shared.flags.main_woken.load(Acquire)
                    || self.injector.len() > 0
                {
                    self.note_idle(t0.elapsed());
                    return true;
                }
                std::hint::spin_loop();
            }
            let spent = t0.elapsed();
            if spent.as_nanos() >= budget as u128 {
                // Nothing came; we are about to sleep. A waker may have
                // cleared `sleeping` while we polled (`unpark` does, e.g.
                // for an injected task another core then took), and then
                // later wakers would not write the eventfd. Set it again and
                // look once more, as the plain park path does.
                self.shared.flags.sleeping.store(true, SeqCst);
                if !self.queue.is_empty()
                    || !self.shared.remote.is_empty()
                    || self.shared.flags.main_woken.load(SeqCst)
                    || self.injector.len() > 0
                {
                    return true;
                }
                // The sleep that follows adds the rest of the gap to the
                // estimate.
                return false;
            }
        }
    }

    /// Fold one idle spell into the running estimate of idle gaps.
    #[inline]
    fn note_idle(&self, d: Duration) {
        let ns = d.as_nanos().min(u32::MAX as u128) as u32;
        let old = self.idle_gap_ns.get();
        self.idle_gap_ns
            .set(((old as u64 * 3 + ns as u64) / 4) as u32);
    }

    fn block_on<F: Future>(&self, future: F) -> F::Output {
        let waker = main_waker(&self.shared);
        let mut cx = Context::from_waker(&waker);
        let mut future = pin!(future);
        self.shared.flags.main_woken.store(true, Relaxed);
        loop {
            if self.shared.flags.main_woken.load(Acquire) {
                self.shared.flags.main_woken.store(false, Relaxed);
                self.tasks_run.set(self.tasks_run.get().wrapping_add(1));
                self.turn.start();
                if let Poll::Ready(v) = future.as_mut().poll(&mut cx) {
                    return v;
                }
            }
            self.tick();
        }
    }

    /// Cancel every task, then wait for the kernel to release all I/O.
    fn shutdown(&self) {
        self.shutting_down.set(true);
        // SAFETY: we are the owning core; after `close_into` no other thread can queue to us,
        // so every task reference handled below is ours.
        unsafe {
            // Nothing new can arrive from other threads after this.
            self.shared.remote.close_into(&self.queue);
            // The last core to stop takes every task nobody started.
            let mut h = self.injector.leave();
            while !h.is_null() {
                let next = *(*h).queue_next.get();
                self.adopt(h);
                h = next;
            }
            loop {
                while let Some(h) = self.queue.pop() {
                    if (*h).state.load(Acquire) & task::BOUND == 0 {
                        (*h).state.fetch_or(task::BOUND, Relaxed);
                        self.owned.push(h);
                    }
                    task::ref_dec(h);
                }
                match self.owned.pop() {
                    Some(h) => task::shutdown(h),
                    None => break,
                }
            }
        }
        self.driver.borrow_mut().shutdown();
    }
}

// ---------------------------------------------------------------------------
// The block_on waker
// ---------------------------------------------------------------------------

static MAIN_WAKER_VTABLE: RawWakerVTable = RawWakerVTable::new(
    main_waker_clone,
    main_waker_wake,
    main_waker_wake_by_ref,
    main_waker_drop,
);

fn main_waker(shared: &Arc<Shared>) -> Waker {
    let p = Arc::into_raw(shared.clone()) as *const ();
    // SAFETY: the vtable functions below treat `p` as an `Arc<Shared>` raw pointer, which is
    // what `into_raw` returned, and each clone/drop pair balances the count.
    unsafe { Waker::from_raw(RawWaker::new(p, &MAIN_WAKER_VTABLE)) }
}

unsafe fn main_waker_clone(p: *const ()) -> RawWaker {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        Arc::increment_strong_count(p as *const Shared);
        RawWaker::new(p, &MAIN_WAKER_VTABLE)
    }
}

unsafe fn main_waker_wake(p: *const ()) {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        main_waker_wake_by_ref(p);
        main_waker_drop(p);
    }
}

unsafe fn main_waker_wake_by_ref(p: *const ()) {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        let shared = &*(p as *const Shared);
        let c = current();
        if !c.is_null() && (*c).shared_ptr == p as *const Shared {
            // Woken from its own core: no other thread to synchronise with.
            shared.flags.main_woken.store(true, Relaxed);
        } else {
            shared.flags.main_woken.store(true, SeqCst);
            shared.unpark();
        }
    }
}

unsafe fn main_waker_drop(p: *const ()) {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        drop(Arc::from_raw(p as *const Shared));
    }
}

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

/// Callbacks run at points of a core's life. All are optional; a core that
/// has none pays one predictable branch at each point.
#[derive(Clone, Default)]
pub(crate) struct Hooks {
    thread_start: Option<Arc<dyn Fn(usize) + Send + Sync>>,
    thread_stop: Option<Arc<dyn Fn(usize) + Send + Sync>>,
    park: Option<Arc<dyn Fn() + Send + Sync>>,
    unpark: Option<Arc<dyn Fn() + Send + Sync>>,
    io_error: Option<IoErrorHook>,
}

type IoErrorHook = Arc<dyn Fn(usize, &io::Error) + Send + Sync>;

impl std::fmt::Debug for Hooks {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Hooks")
            .field("thread_start", &self.thread_start.is_some())
            .field("thread_stop", &self.thread_stop.is_some())
            .field("park", &self.park.is_some())
            .field("unpark", &self.unpark.is_some())
            .field("io_error", &self.io_error.is_some())
            .finish()
    }
}

/// Configures and creates runtimes.
#[derive(Clone, Debug)]
#[must_use = "a Builder does nothing until `build` or `run` is called"]
pub struct Builder {
    entries: u32,
    workers: usize,
    pin: bool,
    fixed_buffers: Option<(usize, usize)>,
    fixed_buffers_required: bool,
    timer_capacity: usize,
    driver: DriverKind,
    buffer_ring: Option<(usize, usize)>,
    cpus: Option<Vec<usize>>,
    hooks: Hooks,
    spin: Duration,
}

impl Default for Builder {
    fn default() -> Self {
        Self::new()
    }
}

impl Builder {
    /// A builder with the defaults: one worker per CPU this process may
    /// use, each pinned, 1024 submission entries, room for 1024 timers,
    /// [`DriverKind::Auto`], and no fixed or provided buffers.
    pub fn new() -> Builder {
        Builder {
            entries: 1024,
            workers: sys::allowed_cpus().len().max(1),
            pin: true,
            fixed_buffers: None,
            fixed_buffers_required: false,
            timer_capacity: 1024,
            driver: DriverKind::Auto,
            buffer_ring: None,
            cpus: None,
            hooks: Hooks::default(),
            spin: Duration::from_micros(50),
        }
    }

    /// How long an idle core may poll for new work before it sleeps in the
    /// kernel. Defaults to 50 µs. The core only polls while its idle gaps
    /// have lately averaged less than half of this, or up to one and a half
    /// times this if polling gets more work done, which it tries out for a
    /// moment now and then. So a quiet or lightly loaded core sleeps at
    /// once; under a steady stream of requests, or with clients that wait
    /// for each reply, this saves the cost of waking it for each one. `Duration::ZERO` turns it
    /// off, for the lowest CPU use at the price of throughput; a larger value
    /// keeps busier cores polling, for lower latency at the price of CPU.
    pub fn spin(mut self, max: Duration) -> Self {
        self.spin = max;
        self
    }

    /// Run the cores of [`Builder::run`] on these CPUs, one core per CPU in
    /// order (wrapping if there are more workers than CPUs). Defaults to
    /// every CPU this process may use. Combine with
    /// [`topology::numa_nodes`](crate::topology::numa_nodes) to keep a
    /// runtime on one NUMA node. Also sets the worker count to `cpus.len()`.
    pub fn cpus(mut self, cpus: Vec<usize>) -> Self {
        if !cpus.is_empty() {
            self.workers = cpus.len();
            self.cpus = Some(cpus);
        }
        self
    }

    /// Run `f(core_index)` on each worker thread of [`Builder::run`] once
    /// it is pinned and before its runtime starts, for example to set up
    /// thread-local state, logging or tracing context.
    pub fn on_thread_start(mut self, f: impl Fn(usize) + Send + Sync + 'static) -> Self {
        self.hooks.thread_start = Some(Arc::new(f));
        self
    }

    /// Run `f(core_index)` on each worker thread of [`Builder::run`] after
    /// its runtime has shut down.
    pub fn on_thread_stop(mut self, f: impl Fn(usize) + Send + Sync + 'static) -> Self {
        self.hooks.thread_stop = Some(Arc::new(f));
        self
    }

    /// Run `f` each time a core is about to sleep in the kernel for lack of
    /// work. Keep it short: it runs on the core.
    pub fn on_park(mut self, f: impl Fn() + Send + Sync + 'static) -> Self {
        self.hooks.park = Some(Arc::new(f));
        self
    }

    /// Run `f(core, error)` when a core's call into the kernel's I/O
    /// interface (`io_uring_enter`, `epoll_wait`, ...) fails. The core does
    /// not stop: it pauses briefly and tries again (see
    /// [`Stats::io_errors`]). Use this to log the failure. Keep it short:
    /// it runs on the core.
    pub fn on_io_error(mut self, f: impl Fn(usize, &io::Error) + Send + Sync + 'static) -> Self {
        self.hooks.io_error = Some(Arc::new(f));
        self
    }

    /// Run `f` each time a core wakes up from sleeping in the kernel.
    pub fn on_unpark(mut self, f: impl Fn() + Send + Sync + 'static) -> Self {
        self.hooks.unpark = Some(Arc::new(f));
        self
    }

    /// Size of each core's submission queue (rounded up to a power of two).
    pub fn entries(mut self, entries: u32) -> Self {
        self.entries = entries.max(8);
        self
    }

    /// Number of cores (threads) for [`Builder::run`]. Defaults to every CPU
    /// this process may use.
    pub fn workers(mut self, n: usize) -> Self {
        self.workers = n.max(1);
        self
    }

    /// The CPU each core will be pinned to, by core index: the list given
    /// to [`cpus`](Self::cpus) (or the CPUs this process may use), repeated
    /// if there are more workers than CPUs. Pass it to
    /// [`UdpGroup::bind`](crate::net::UdpGroup::bind) or
    /// [`TcpGroup::bind`](crate::net::TcpGroup::bind) so that each core
    /// receives the datagrams or connections its own CPU took in.
    pub fn core_cpus(&self) -> Vec<usize> {
        let cpus = self.cpus.clone().unwrap_or_else(sys::allowed_cpus);
        if cpus.is_empty() {
            return Vec::new();
        }
        (0..self.workers).map(|i| cpus[i % cpus.len()]).collect()
    }

    /// Pin each worker of [`Builder::run`] to its own CPU. On by default.
    ///
    /// On Linux and FreeBSD a thread may only run where the one that starts
    /// it may, so a thread a worker starts itself shares that worker's CPU.
    /// The threads of [`spawn_blocking`](crate::spawn_blocking) don't.
    pub fn pin_cores(mut self, pin: bool) -> Self {
        self.pin = pin;
        self
    }

    /// Give each core `count` registered buffers of `size` bytes, available
    /// through [`FixedBuf::get`](crate::buf::FixedBuf::get). If registration
    /// fails (for example because of `RLIMIT_MEMLOCK`) the pool is disabled
    /// unless [`require_fixed_buffers`](Self::require_fixed_buffers) is set.
    pub fn fixed_buffers(mut self, count: usize, size: usize) -> Self {
        self.fixed_buffers = Some((count, size));
        self
    }

    /// Make [`build`](Self::build) and [`run`](Self::run) fail, instead of
    /// running without the pool, when the buffers of
    /// [`fixed_buffers`](Self::fixed_buffers) cannot be registered.
    pub fn require_fixed_buffers(mut self, required: bool) -> Self {
        self.fixed_buffers_required = required;
        self
    }

    /// Give each core a pool of `count` buffers of `size` bytes for
    /// [`TcpStream::recv_stream`](crate::net::TcpStream::recv_stream). With
    /// io_uring (5.19+) it is registered as a provided-buffer ring, and
    /// receives stay armed as one multishot request; otherwise buffers are
    /// handed out from the pool one receive at a time. `count` is at most
    /// 32768.
    pub fn buffer_ring(mut self, count: usize, size: usize) -> Self {
        self.buffer_ring = Some((count, size));
        self
    }

    /// Which kernel I/O interface to use. [`DriverKind::Auto`] (the default)
    /// prefers io_uring and falls back to epoll where io_uring is missing or
    /// blocked; the `KINETIO_DRIVER` environment variable (`epoll` or
    /// `io_uring`) overrides `Auto`.
    pub fn driver(mut self, kind: DriverKind) -> Self {
        self.driver = kind;
        self
    }

    /// Timers that can be armed per core before the timer heap grows.
    pub fn timer_capacity(mut self, n: usize) -> Self {
        self.timer_capacity = n;
        self
    }

    /// Build a single-core runtime on the current thread.
    ///
    /// # Errors
    /// If the eventfd or the I/O driver cannot be created (for example
    /// io_uring is unavailable with [`DriverKind::IoUring`]), or the buffer
    /// pools cannot be set up.
    pub fn build(&self) -> io::Result<Runtime> {
        let shared = Shared::new(0)?;
        let siblings: Arc<[Arc<Shared>]> = Arc::from(vec![shared.clone()]);
        Ok(Runtime {
            core: Core::new(self, shared, siblings, Arc::new(Injector::new(1)))?,
            _not_send: PhantomData,
        })
    }

    /// Start one core per worker, each on its own (optionally pinned)
    /// thread, and run `f(core_index)` on every core. Returns each core's
    /// result once all of them finish.
    ///
    /// A core whose future finishes early keeps running its other tasks,
    /// and work sent to it (`spawn_on`, `spawn_balanced`), until every
    /// core's future has finished. Then all cores shut down together and
    /// tasks still running are cancelled.
    ///
    /// The futures need not be `Send`: each is created and polled on its
    /// own thread. Use [`spawn_on`] to move work between cores.
    pub fn run<F, Fut>(&self, f: F) -> io::Result<Vec<Fut::Output>>
    where
        F: Fn(usize) -> Fut + Sync,
        Fut: Future,
        Fut::Output: Send,
    {
        let n = self.workers;
        let shareds: Vec<Arc<Shared>> = (0..n).map(Shared::new).collect::<io::Result<_>>()?;
        let siblings: Arc<[Arc<Shared>]> = Arc::from(shareds);
        let injector = Arc::new(Injector::new(n));
        let cpus = self.cpus.clone().unwrap_or_else(sys::allowed_cpus);
        if self.pin {
            crate::blocking::stay_unpinned();
        }
        let f = &f;
        let finish = Arc::new(Finish {
            left: AtomicUsize::new(n),
            wakers: Mutex::new(Vec::new()),
        });
        std::thread::scope(|s| {
            let mut first_err = None;
            let handles: Vec<_> = (0..n)
                .filter_map(|i| {
                    let siblings = siblings.clone();
                    let injector = injector.clone();
                    let finish = finish.clone();
                    let failed_shared = siblings.get(i).cloned();
                    let failed_injector = injector.clone();
                    let failed_finish = finish.clone();
                    let cpu = cpus.get(i % cpus.len().max(1)).copied();
                    let spawned = std::thread::Builder::new()
                        .name(format!("kinetio-core-{i}"))
                        .spawn_scoped(s, move || -> io::Result<Fut::Output> {
                            if self.pin {
                                if let Some(cpu) = cpu {
                                    let _ = sys::pin_to_cpu(cpu);
                                }
                            }
                            if let Some(h) = &self.hooks.thread_start {
                                h(i);
                            }
                            // Counts this core as finished however it ends,
                            // including by error or panic, so no core waits
                            // forever for it.
                            let mut done = FinishGuard(Some(finish.clone()));
                            let Some(shared) = siblings.get(i).cloned() else {
                                return Err(io::Error::other("kinetio: core index out of range"));
                            };
                            let core =
                                match Core::new(self, shared.clone(), siblings, injector.clone()) {
                                    Ok(core) => core,
                                    Err(e) => {
                                        abandon_core(&shared, &injector);
                                        return Err(e);
                                    }
                                };
                            let rt = Runtime {
                                core,
                                _not_send: PhantomData,
                            };
                            let out = rt.block_on(f(i));
                            done.finish();
                            rt.block_on(AllFinished(&finish));
                            drop(rt);
                            if let Some(h) = &self.hooks.thread_stop {
                                h(i);
                            }
                            Ok(out)
                        });
                    match spawned {
                        Ok(h) => Some(h),
                        Err(e) => {
                            // The other cores still run; this one counts as
                            // finished at once, and work sent to it is
                            // cancelled instead of waiting forever.
                            if let Some(shared) = failed_shared {
                                abandon_core(&shared, &failed_injector);
                            }
                            FinishGuard(Some(failed_finish)).finish();
                            first_err.get_or_insert(e);
                            None
                        }
                    }
                })
                .collect();
            let mut out = Vec::with_capacity(n);
            for h in handles {
                match h.join() {
                    Ok(Ok(v)) => out.push(v),
                    Ok(Err(e)) => {
                        first_err.get_or_insert(e);
                    }
                    Err(p) => std::panic::resume_unwind(p),
                }
            }
            match first_err {
                Some(e) => Err(e),
                None => Ok(out),
            }
        })
    }
}

/// Retire a core of a `Builder::run` that never started: cancel tasks sent
/// to it, stop accepting more, and leave the shared queue as a stopped core
/// would.
fn abandon_core(shared: &Shared, injector: &Injector) {
    let local = LocalQueue::new();
    // SAFETY: the core never ran, so nobody else drains its remote queue; after `close_into`
    // nothing new can be queued there. Every task taken here, and from the injector below, is
    // unstarted and carries a queue reference, which `reject` consumes.
    unsafe {
        shared.remote.close_into(&local);
        while let Some(h) = local.pop() {
            task::reject(h);
        }
        let mut h = injector.leave();
        while !h.is_null() {
            let next = *(*h).queue_next.get();
            task::reject(h);
            h = next;
        }
    }
}

/// How many cores of a `Builder::run` are still running their future.
struct Finish {
    left: AtomicUsize,
    wakers: Mutex<Vec<Waker>>,
}

struct FinishGuard(Option<Arc<Finish>>);

impl FinishGuard {
    fn finish(&mut self) {
        if let Some(f) = self.0.take() {
            if f.left.fetch_sub(1, AcqRel) == 1 {
                let ws = std::mem::take(&mut *f.wakers.lock().unwrap_or_else(|e| e.into_inner()));
                for w in ws {
                    w.wake();
                }
            }
        }
    }
}

impl Drop for FinishGuard {
    fn drop(&mut self) {
        self.finish();
    }
}

/// Ready once every core's future has finished.
struct AllFinished<'a>(&'a Finish);

impl Future for AllFinished<'_> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let f = self.0;
        if f.left.load(Acquire) == 0 {
            return Poll::Ready(());
        }
        f.wakers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(cx.waker().clone());
        if f.left.load(Acquire) == 0 {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

/// A single-core runtime bound to the thread that created it.
///
/// Dropping it cancels every task still on it and waits (up to a few
/// seconds) for the kernel to release their I/O buffers.
pub struct Runtime {
    core: Box<Core>,
    _not_send: PhantomData<*const ()>,
}

struct EnterGuard(*const Core);

impl Drop for EnterGuard {
    fn drop(&mut self) {
        CURRENT.with(|c| c.set(self.0));
    }
}

impl std::fmt::Debug for Runtime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Runtime")
            .field("core", &self.core.shared.index)
            .finish_non_exhaustive()
    }
}

impl Runtime {
    /// A single-core runtime with default settings.
    ///
    /// # Errors
    /// As for [`Builder::build`].
    pub fn new() -> io::Result<Runtime> {
        Builder::new().build()
    }

    /// Make this runtime the current one, unless another runtime (or this
    /// one) already runs on this thread.
    fn enter(&self) -> io::Result<EnterGuard> {
        let prev = current();
        if std::ptr::eq(prev, &*self.core) {
            return Err(io::Error::other(
                "cannot call block_on from inside the same kinetio runtime",
            ));
        }
        if !prev.is_null() {
            return Err(io::Error::other(
                "cannot start a kinetio runtime from inside another runtime",
            ));
        }
        CURRENT.with(|c| c.set(&*self.core as *const Core));
        Ok(EnterGuard(prev))
    }

    /// Run `future` to completion on this thread, driving every spawned
    /// task, I/O operation and timer in the meantime.
    ///
    /// # Panics
    /// When called from inside a kinetio runtime (this one or another),
    /// which would deadlock. [`try_block_on`](Runtime::try_block_on) returns
    /// an error instead.
    #[allow(clippy::panic)]
    pub fn block_on<F: Future>(&self, future: F) -> F::Output {
        match self.try_block_on(future) {
            Ok(v) => v,
            Err(e) => panic!("{e}"),
        }
    }

    /// Like [`block_on`](Runtime::block_on), but returns an error instead of
    /// panicking when called from inside a kinetio runtime. Never panics
    /// itself.
    pub fn try_block_on<F: Future>(&self, future: F) -> io::Result<F::Output> {
        let _guard = self.enter()?;
        Ok(self.core.block_on(future))
    }

    /// Spawn a task onto this runtime. It runs when `block_on` is driving.
    pub fn spawn<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        self.core.spawn(future)
    }

    /// Counters for this core.
    pub fn stats(&self) -> Stats {
        self.core.stats()
    }
}

impl Core {
    fn stats(&self) -> Stats {
        let d = self.driver.borrow();
        Stats {
            core: self.shared.index,
            tasks: self.owned.len(),
            queued: self.queue.len(),
            spawned: self.spawned.get() + self.shared.remote_spawned.load(Relaxed),
            timers: self.timers.borrow().len(),
            io_in_flight: d.in_flight(),
            completions: d.completions,
            parks: d.parks,
            defer_taskrun: d.uses_defer_taskrun(),
            ring_fd: d.ring_fd(),
            driver: d.kind_name(),
            buffer_ring: d.pool().is_some_and(|p| p.kernel_mode()),
            incremental_buffers: d.pool().is_some_and(|p| p.incremental()),
            fixed_buffers: self.fixed.is_some(),
            io_errors: d.errors,
            last_io_error: d.last_error,
        }
    }
}

impl Drop for Runtime {
    fn drop(&mut self) {
        let prev = CURRENT.with(|c| c.replace(&*self.core as *const Core));
        self.core.shutdown();
        CURRENT.with(|c| c.set(prev));
        // Tasks still referenced from outside (a JoinHandle returned out of
        // block_on, a waker parked in another thread's data structure) keep
        // pointing at this core's shared state. Keep it alive for them by
        // leaking one reference; this is rare and bounded per runtime.
        let core = &self.core;
        let born = core.spawned.get() + core.shared.remote_spawned.load(Acquire);
        let gone = core.freed.get() + core.shared.remote_freed.load(Acquire);
        if born != gone {
            std::mem::forget(core.shared.clone());
        }
    }
}

/// Per-core counters, mostly for tests and tuning.
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub struct Stats {
    /// Index of the core within its runtime.
    pub core: usize,
    /// Live tasks owned by the core.
    pub tasks: usize,
    /// Tasks ever created on this core.
    pub spawned: u64,
    /// Timers (sleeps and timeouts) currently armed.
    pub timers: usize,
    /// Tasks waiting to run.
    pub queued: usize,
    /// I/O operations submitted and not yet completed.
    pub io_in_flight: usize,
    /// Completion queue entries processed.
    pub completions: u64,
    /// Times the core went to sleep in the kernel.
    pub parks: u64,
    /// Whether the ring uses `IORING_SETUP_DEFER_TASKRUN`.
    pub defer_taskrun: bool,
    /// The ring fd, or -1 on the epoll backend.
    pub ring_fd: i32,
    /// `"io_uring"` or `"epoll"`.
    pub driver: &'static str,
    /// Whether the core's buffer pool is a kernel-registered buffer ring.
    pub buffer_ring: bool,
    /// Whether small receives share pool buffers. True for the epoll
    /// driver's pool; false on io_uring, where each receive takes a whole
    /// buffer.
    pub incremental_buffers: bool,
    /// Whether the core has a registered fixed-buffer pool.
    pub fixed_buffers: bool,
    /// Calls into the kernel's I/O interface that failed. The core keeps
    /// running through them (see [`Builder::on_io_error`]).
    pub io_errors: u64,
    /// The OS error code of the last such failure.
    pub last_io_error: Option<i32>,
}

impl Stats {
    /// What [`stats`] reports outside a runtime.
    fn outside() -> Stats {
        Stats {
            core: 0,
            tasks: 0,
            spawned: 0,
            timers: 0,
            queued: 0,
            io_in_flight: 0,
            completions: 0,
            parks: 0,
            defer_taskrun: false,
            ring_fd: -1,
            driver: "none",
            buffer_ring: false,
            incremental_buffers: false,
            fixed_buffers: false,
            io_errors: 0,
            last_io_error: None,
        }
    }
}

/// Counters for the current core, from inside any kinetio runtime
/// (including each core of [`Builder::run`]). Reading them costs a few loads;
/// the counters themselves are plain per-core integers, so keeping them
/// costs nothing on the hot path.
///
/// Outside a kinetio runtime every counter is zero and `driver` is
/// `"none"`.
pub fn stats() -> Stats {
    match current_core_ref() {
        Some(core) => core.stats(),
        None => Stats::outside(),
    }
}

/// Spawn a task on the current core.
///
/// The future need not be `Send`: it never leaves this core.
///
/// Outside a kinetio runtime the task is not started: awaiting the handle
/// yields [`JoinError::Rejected`](crate::JoinError::Rejected).
pub fn spawn<F>(future: F) -> JoinHandle<F::Output>
where
    F: Future + 'static,
    F::Output: 'static,
{
    match current_core_ref() {
        Some(core) => core.spawn(future),
        None => JoinHandle::rejected(NO_RUNTIME),
    }
}

/// Spawn a task on core `index` of the current multi-core runtime.
///
/// `make` is sent to that core and called there to build the future, so only
/// the closure must be `Send`: the future it returns can hold `!Send` state
/// such as timers, sockets or `Rc`s, and never leaves that core. If `index`
/// is the current core the task is spawned locally.
///
/// Outside a runtime, or if `index >= num_cores()`, the task is not started:
/// awaiting the handle yields [`JoinError::Rejected`](crate::JoinError::Rejected).
pub fn spawn_on<F, Fut>(index: usize, make: F) -> JoinHandle<Fut::Output>
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: Future + 'static,
    Fut::Output: Send + 'static,
{
    let Some(core) = current_core_ref() else {
        return JoinHandle::rejected(NO_RUNTIME);
    };
    let Some(target) = core.siblings.get(index) else {
        return JoinHandle::rejected("spawn_on: no core with that index");
    };
    let future = SpawnOn::<F, Fut>::Init(Some(make));
    if Arc::ptr_eq(target, &core.shared) {
        return core.spawn(future);
    }
    target.remote_spawned.fetch_add(1, Relaxed);
    let (h, join) = task::new_task(future, Arc::as_ptr(target), false);
    // SAFETY: `h` is a fresh task carrying a queue reference, and its owner pointer is
    // `target`, which the runtime keeps alive.
    unsafe { schedule(h) };
    join
}

/// Spawn a task on whichever core of the current runtime is free first.
///
/// The task waits in a runtime-wide queue until a core takes it: an idle
/// core takes it at once (a sleeping one is woken for it), and busy cores
/// look at the queue every few scheduler passes. Once started, the task stays
/// on that core, so like [`spawn_on`] only `make` must be `Send` and the
/// future it builds can hold `!Send` state. Use it to spread uneven work,
/// such as CPU-heavy requests, across cores; plain [`spawn`] keeps work on
/// the current core, which is cheaper when the load is already even.
///
/// Outside a kinetio runtime the task is not started: awaiting the handle
/// yields [`JoinError::Rejected`](crate::JoinError::Rejected).
pub fn spawn_balanced<F, Fut>(make: F) -> JoinHandle<Fut::Output>
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: Future + 'static,
    Fut::Output: Send + 'static,
{
    let Some(core) = current_core_ref() else {
        return JoinHandle::rejected(NO_RUNTIME);
    };
    let future = SpawnOn::<F, Fut>::Init(Some(make));
    if core.siblings.len() == 1 {
        return core.spawn(future);
    }
    let (h, join) = task::new_task(future, core.shared_ptr, false);
    // SAFETY: `h` is a fresh, unbound task carrying a queue reference; we are on a core of the
    // runtime that owns the injector.
    unsafe { core.inject(h) };
    join
}

/// A future that is built on first poll. It crosses threads only before
/// that, while it holds nothing but the `Send` closure.
enum SpawnOn<F, Fut> {
    Init(Option<F>),
    Running(Fut),
}

impl<F, Fut> Future for SpawnOn<F, Fut>
where
    F: FnOnce() -> Fut,
    Fut: Future,
{
    type Output = Fut::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Fut::Output> {
        // SAFETY: `Init` holds only the closure, which is never pinned;
        // `Running` is never moved out of once set.
        let this = unsafe { self.get_unchecked_mut() };
        if let SpawnOn::Init(f) = this {
            match f.take() {
                Some(f) => *this = SpawnOn::Running(f()),
                // Only if `make` panicked on an earlier poll, which ended
                // the task; it is never polled again.
                None => return Poll::Pending,
            }
        }
        match this {
            // SAFETY: `this` is pinned (see above) and `Running` is never moved out of once
            // set.
            SpawnOn::Running(fut) => unsafe { Pin::new_unchecked(fut) }.poll(cx),
            SpawnOn::Init(_) => Poll::Pending,
        }
    }
}

/// Index of the core running the caller; 0 outside a kinetio runtime.
pub fn current_core() -> usize {
    current_core_ref().map_or(0, |c| c.shared.index)
}

/// Number of cores in the current runtime; 0 outside a kinetio runtime.
pub fn num_cores() -> usize {
    current_core_ref().map_or(0, |c| c.siblings.len())
}

/// Yield to the scheduler once, letting other tasks run.
pub fn yield_now() -> YieldNow {
    YieldNow { yielded: false }
}

/// Future returned by [`yield_now`].
#[derive(Debug)]
#[must_use = "futures do nothing unless polled"]
pub struct YieldNow {
    yielded: bool,
}

impl Future for YieldNow {
    type Output = ();
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.yielded {
            return Poll::Ready(());
        }
        self.yielded = true;
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

/// Create a single-core runtime, run `future` on it, and shut it down.
///
/// # Panics
/// If the runtime cannot be created (see [`Runtime::new`]), or when called
/// from inside a kinetio runtime. [`try_block_on`] returns an error instead.
#[allow(clippy::panic)]
pub fn block_on<F: Future>(future: F) -> F::Output {
    match try_block_on(future) {
        Ok(v) => v,
        Err(e) => panic!("kinetio::block_on: {e}"),
    }
}

/// Like [`block_on`], but returns an error instead of panicking if the
/// runtime cannot be created or the call comes from inside a kinetio
/// runtime. Never panics itself.
pub fn try_block_on<F: Future>(future: F) -> io::Result<F::Output> {
    Runtime::new()?.try_block_on(future)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    /// A failed call into the kernel is counted, reported to the hook, and
    /// does not stop the core.
    #[test]
    fn driver_failure_is_counted_and_reported() {
        let calls = Arc::new(AtomicUsize::new(0));
        let c = calls.clone();
        let rt = Builder::new()
            .on_io_error(move |core, e| {
                assert_eq!(core, 0);
                assert_eq!(e.raw_os_error(), Some(12));
                c.fetch_add(1, Relaxed);
            })
            .build()
            .unwrap();
        rt.core.check_driver(Err(io::Error::from_raw_os_error(12)));
        rt.core.check_driver(Err(io::Error::from_raw_os_error(12)));
        assert_eq!(rt.core.io_failures.get(), 2);
        rt.core.check_driver(Ok(()));
        assert_eq!(rt.core.io_failures.get(), 0);
        let s = rt.stats();
        assert_eq!(s.io_errors, 2);
        assert_eq!(s.last_io_error, Some(12));
        assert_eq!(calls.load(Relaxed), 2);
        // Still serves work.
        assert_eq!(
            rt.block_on(async { spawn(async { 7 }).await.ok() }),
            Some(7)
        );
    }
}
