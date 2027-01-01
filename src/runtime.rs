//! The executor: one core per thread, plus the multi-core launcher.

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::io;
use std::marker::PhantomData;
use std::pin::{pin, Pin};
use std::ptr::{self, NonNull};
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
use crate::trial::{Moved, Polling, Trial, Work};

/// Tasks run per scheduler tick before the core checks I/O, timers and
/// cross-thread work again.
const BUDGET: u64 = 64;

/// How many of these are the tasks that wait longest, if there are that
/// many. The others are those that I/O woke just now (see [`Core::fresh`]).
/// So where strict order would make a task wait for `n` others, it waits for
/// at most `n * BUDGET / SHARE`. A smaller share gives more requests per
/// second with thousands of connections, and a longer wait for the last ones.
const SHARE: u64 = 24;

/// Submission entries of a core, unless the program sets another number. Few
/// under Miri, where setting up a thousand takes seconds.
const ENTRIES: u32 = if cfg!(miri) { 16 } else { 1024 };

/// Reads, writes and channel messages one task may finish in one poll. A
/// task whose socket or channel always has more for it would otherwise never
/// return to the scheduler, and every other task, timer and connection on
/// its core would wait. Tokio uses the same number.
const TURN: u32 = 128;

/// The polling limit of a core for which the program sets none.
const SPIN: Duration = Duration::from_micros(50);

/// The same where that has proved to be worth it. If several cores wait for a
/// few clients, each has gaps now and then that are longer than 50 µs: with 64
/// HTTP clients on 3 cores, this gets 12% more done.
const SPIN_LONG: Duration = Duration::from_micros(200);

/// Idle gaps are short while they average less than the polling limit
/// divided by this, and long from three times that, or from six times once
/// polling has proved itself. A core does not poll long ones, and tries out
/// whether it is worth it for the others (see `trial`). Until it knows, it
/// polls only the short ones.
const SPIN_GAP_SHARE: u32 = 2;

#[cfg(test)]
thread_local! {
    /// How often this thread has read the clock for its core.
    static CLOCK_READ: Cell<u32> = const { Cell::new(0) };
}

/// The time. To read it takes about as long as to run a short task.
#[inline]
fn now() -> Instant {
    #[cfg(test)]
    CLOCK_READ.set(CLOCK_READ.get() + 1);
    Instant::now()
}

/// Reading the clock costs about as much as running a task, so a busy core
/// looks at its timers every 16 passes, as Tokio does every 61 polls.
const TIMERS_EVERY: u32 = 16;

/// The idle gap of a core that gets new work from the first call into the
/// kernel: about how long the call takes.
const LOOK: Duration = Duration::from_micros(1);

/// A core whose idle gaps are longer than this on average has time between one
/// request and the next: it does not find the next one at the first look.
const HAS_GAPS: u32 = 1_500;

/// Nanoseconds from the first call in this process to `t`.
fn clock(t: Instant) -> u64 {
    static START: OnceLock<Instant> = OnceLock::new();
    t.saturating_duration_since(*START.get_or_init(|| t))
        .as_nanos() as u64
}

// ---------------------------------------------------------------------------
// Shared state: the part of a core that other threads may touch
// ---------------------------------------------------------------------------

/// Nothing else is on its cache lines, and the owning core writes here only
/// to take what another thread brought, and around a sleep. If a busy core
/// wrote here in every pass, that would slow every push from another core,
/// and on ARM without LSE atomics it could stall one for seconds, because
/// each such store makes the pushing core start over. (128 bytes: x86 CPUs
/// fetch lines in pairs, and some ARM CPUs have lines that long.)
#[repr(align(128))]
pub(crate) struct Shared {
    /// Also says whether the core sleeps.
    remote: RemoteQueue,
    /// The `block_on` future was woken from another thread.
    main_woken: AtomicBool,
    /// Tasks of this core whose memory was freed on another thread. When the
    /// core ends, the tasks it has not seen freed are subtracted. So from
    /// then on this counts up to zero (see [`task_freed`]).
    remote_freed: AtomicU64,
    /// What wakes the core from its sleep in the driver (`sys::notifier`):
    /// an eventfd on Linux, the core's kqueue on macOS, its I/O completion
    /// port on Windows.
    eventfd: i32,
    index: usize,
}

impl Shared {
    fn new(index: usize) -> io::Result<Arc<Shared>> {
        let eventfd = sys::notifier()?;
        Ok(Arc::new(Shared {
            remote: RemoteQueue::new(),
            main_woken: AtomicBool::new(false),
            remote_freed: AtomicU64::new(0),
            eventfd,
            index,
        }))
    }

    /// Wake the core if it is asleep. Returns whether it was, and nobody
    /// else is waking it.
    #[inline]
    fn unpark(&self) -> bool {
        let asleep = self.remote.wake_owner();
        if asleep {
            // `eventfd` stays open as long as `self`.
            sys::notify(self.eventfd);
        }
        asleep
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
    home: Home,
    /// The next core of this thread (see `CORES`).
    next: Cell<*const Core>,
    shared: Arc<Shared>,
    shared_ptr: *const Shared,
    /// Tasks that can run, the longest waiting first.
    queue: LocalQueue,
    /// Tasks that the driver woke when it last had news. Most tasks of a
    /// pass are taken from here. When more connections are busy than fit in
    /// the CPU's cache, going round all of them in turn means that each finds
    /// nothing of its own there any more; the ones that are new find the
    /// most. It also keeps answers fast next to many tasks that only compute.
    /// What is still here at the next news goes to the end of `queue`.
    fresh: LocalQueue,
    owned: OwnedList,
    driver: RefCell<Driver>,
    timers: RefCell<Timers>,
    siblings: Arc<[Arc<Shared>]>,
    /// Unstarted tasks any core may take (`spawn_balanced`).
    injector: Arc<Injector>,
    /// Scheduler passes, to look at the injector now and then while busy.
    ticks: Cell<u32>,
    fixed: Option<Rc<FixedPool>>,
    /// The `block_on` future was woken from this thread.
    main_woken: Cell<bool>,
    /// Tasks that became this core's, and those of them freed on this
    /// thread. Tasks only point at `Shared` by raw pointer (no per-task
    /// refcount); these counters tell the runtime at drop whether any task
    /// memory still refers to it.
    spawned: Cell<u64>,
    freed: Cell<u64>,
    hooks: Hooks,
    /// Longest time to poll for work before sleeping, in ns; 0 disables.
    spin_max: u32,
    /// The same where that has proved to be worth it.
    spin_long: u32,
    /// Idle gaps shorter than this are polled without a trial, in ns.
    spin_untried: u32,
    /// Running estimate of how long this core stays idle, in ns.
    idle_gap_ns: Cell<u32>,
    /// What the task being polled has left of its [`TURN`].
    turn: Turn,
    /// Tasks this core has run, for `trial`.
    tasks_run: Cell<u64>,
    /// How often I/O, a timer or another thread made a task run.
    wakes: Cell<u64>,
    /// Whether polling is worth it when the gaps alone do not tell.
    trial: Trial,
    /// Whether the core polled when it last ran out of work.
    polls: Cell<bool>,
    /// Failed calls into the kernel's I/O interface in a row.
    io_failures: Cell<u32>,
}

/// Owns a core. A `Box` would claim to be the only way to its content each
/// time it is moved, but `CURRENT` and `CORES` point there too.
struct OwnedCore(NonNull<Core>);

impl OwnedCore {
    fn new(core: Core) -> OwnedCore {
        OwnedCore(NonNull::from(Box::leak(Box::new(core))))
    }
}

impl std::ops::Deref for OwnedCore {
    type Target = Core;

    fn deref(&self) -> &Core {
        // SAFETY: the pointer is from `new`, and only `drop` frees the core.
        unsafe { self.0.as_ref() }
    }
}

impl Drop for OwnedCore {
    fn drop(&mut self) {
        // SAFETY: `new` leaked this box, and nobody uses the core any more: it is not the
        // current one, and takes itself off the list of cores.
        drop(unsafe { Box::from_raw(self.0.as_ptr()) });
    }
}

/// Names a core. No two cores of a process ever have the same name, also not
/// one after the other. Operations and timers note where they were started,
/// because they can be polled or dropped somewhere else: outside the runtime,
/// or inside another one on the same thread.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Home(u64);

impl Home {
    /// Not started anywhere.
    pub(crate) const NONE: Home = Home(0);

    fn new() -> Home {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        Home(NEXT.fetch_add(1, Relaxed))
    }
}

/// Why an operation cannot get at the driver it was started on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Away {
    /// The driver is at work further up the stack: this is a waker it calls.
    Busy,
    /// The runtime has ended, and the kernel is done with its operations.
    Ended,
    /// The runtime has ended without waiting for the kernel any longer. It
    /// may still use the memory of its operations.
    Abandoned,
}

/// How much more the task being polled may do before it has to let others
/// run. Operations that find it used up stay pending and wake their task, so
/// the task continues after the others had their go, and nothing is lost.
pub(crate) struct Turn {
    left: Cell<u32>,
    /// 0 until the task moves something in this turn, then one more than the
    /// bytes counted in it.
    moved: Cell<u32>,
    /// A task was stopped since the scheduler last looked.
    cut: Cell<bool>,
    /// Messages that all tasks took from channels and datagram sockets and sent
    /// so far.
    messages: Cell<Moved>,
    /// Bytes that they read and wrote, as far as they count.
    bytes: Cell<Moved>,
}

/// How many bytes count at most in one turn. One large transfer would hide how
/// many small ones there were.
const BYTES: u32 = 16 << 10;

impl Turn {
    /// Before a task is polled.
    #[inline(always)]
    fn start(&self) {
        self.left.set(TURN);
        self.moved.set(0);
    }

    /// The task took `n` messages from a channel or a datagram socket, or sent
    /// them.
    #[inline(always)]
    fn messages(&self, n: u64) {
        let mut all = self.messages.get();
        all.amount = all.amount.wrapping_add(n);
        if self.moved.get() == 0 {
            self.moved.set(1);
            all.runs = all.runs.wrapping_add(1);
        }
        self.messages.set(all);
    }

    /// The task read or wrote `n` bytes.
    #[inline]
    fn bytes(&self, n: usize) {
        if n == 0 {
            return;
        }
        let mut all = self.bytes.get();
        let before = self.moved.get();
        if before == 0 {
            all.runs = all.runs.wrapping_add(1);
        }
        let now = n.saturating_add(before.max(1) as usize);
        let now = now.min(BYTES as usize + 1) as u32;
        all.amount = all.amount.wrapping_add((now - before.max(1)).into());
        self.moved.set(now);
        self.bytes.set(all);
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

/// An operation that has to wait must not count: a task that waits for
/// hundreds of things at once would use up its turn on the first ones each
/// time and never look at the rest.
impl Spend {
    /// The operation finished: a channel took a message, or gave one.
    #[inline(always)]
    pub(crate) fn message(self) {
        if let Some(turn) = self.0 {
            turn.take();
            turn.messages(1);
        }
    }

    /// The operation finished, and read or wrote `bytes`.
    #[inline(always)]
    pub(crate) fn moved(self, bytes: usize) {
        if let Some(turn) = self.0 {
            turn.take();
            turn.bytes(bytes);
        }
    }
}

/// The running task took or sent `n` messages without a [`Spend`].
#[inline]
pub(crate) fn count_messages(n: usize) {
    if let Some(core) = current_core_ref() {
        core.turn.messages(n as u64);
    }
}

/// The running task read or wrote `n` bytes without a [`Spend`].
#[inline]
pub(crate) fn count_bytes(n: usize) {
    if let Some(core) = current_core_ref() {
        core.turn.bytes(n);
    }
}

/// Ready if the running task may finish one more operation, otherwise
/// pending with the task woken. Tell the [`Spend`] if the operation did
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
    /// Every core of this thread, linked through `Core::next`. There is more
    /// than one only while a program keeps several runtimes on a thread.
    static CORES: Cell<*const Core> = const { Cell::new(ptr::null()) };
    /// A runtime of this thread ended while the kernel still held on to some
    /// of its operations.
    static ABANDONED: Cell<bool> = const { Cell::new(false) };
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

/// The core `home`, unless it is gone. Nearly always it is the current one.
#[inline]
fn core_at(home: Home) -> Option<&'static Core> {
    match current_core_ref() {
        Some(core) if core.home == home => Some(core),
        _ => find_core(home),
    }
}

#[cold]
fn find_core(home: Home) -> Option<&'static Core> {
    let mut c = CORES.with(Cell::get);
    while !c.is_null() {
        // SAFETY: every core on the list is alive: cores belong to their
        // thread, and take themselves off the list before they are freed. As
        // in `current_core_ref`, the reference is used only within the
        // current call.
        let core = unsafe { &*c };
        if core.home == home {
            return Some(core);
        }
        c = core.next.get();
    }
    None
}

/// What I/O started outside a runtime fails with.
pub(crate) fn no_runtime_error() -> io::Error {
    io::Error::other(NO_RUNTIME)
}

const NO_RUNTIME: &str = "not inside a kinetio runtime";

#[inline]
pub(crate) fn try_with_driver<R>(f: impl FnOnce(&mut Driver) -> R) -> Option<R> {
    let mut d = current_core_ref()?.driver.try_borrow_mut().ok()?;
    Some(f(&mut d))
}

/// Start something on the current core's driver, and note where. `None`
/// outside a runtime.
#[inline]
pub(crate) fn start_on_driver<R>(f: impl FnOnce(&mut Driver) -> R) -> Option<(Home, R)> {
    let core = current_core_ref()?;
    let mut d = core.driver.try_borrow_mut().ok()?;
    Some((core.home, f(&mut d)))
}

/// Run `f` on the driver an operation was started on.
#[inline]
pub(crate) fn with_driver_at<R>(home: Home, f: impl FnOnce(&mut Driver) -> R) -> Result<R, Away> {
    let Some(core) = core_at(home) else {
        return Err(if ABANDONED.with(Cell::get) {
            Away::Abandoned
        } else {
            Away::Ended
        });
    };
    let mut d = core.driver.try_borrow_mut().map_err(|_| Away::Busy)?;
    Ok(f(&mut d))
}

/// Whether the running task may finish one more operation, which this counts.
/// Outside a runtime nothing is counted.
#[inline]
pub(crate) fn take_turn() -> bool {
    current_core_ref().map_or(true, |c| c.turn.take())
}

/// Whether the running task is all that its core has to do for now: no other
/// one is ready, and hardly any will be before this one is done.
#[inline]
pub(crate) fn nothing_else() -> bool {
    current_core_ref().is_some_and(|c| {
        // Nobody measures the gaps if the core never polls. That is for programs
        // that want to use little CPU time, and hardly for busy ones.
        (c.idle_gap_ns.get() > HAS_GAPS || c.spin_max == 0)
            && c.queues_empty()
            && !c.main_is_woken()
    })
}

/// Run `f` on the current core's timers. `None` outside a runtime.
#[inline]
pub(crate) fn with_timers<R>(f: impl FnOnce(Home, &mut Timers) -> R) -> Option<R> {
    let core = current_core_ref()?;
    let mut t = core.timers.try_borrow_mut().ok()?;
    Some(f(core.home, &mut t))
}

/// Run `f` on the timers of `home`, unless its runtime has ended.
#[cold]
pub(crate) fn with_timers_at<R>(home: Home, f: impl FnOnce(&mut Timers) -> R) -> Option<R> {
    let mut t = core_at(home)?.timers.try_borrow_mut().ok()?;
    Some(f(&mut t))
}

pub(crate) fn fixed_pool() -> Option<Rc<FixedPool>> {
    current_core_ref()?.fixed.clone()
}

/// Whether `pool` is the current core's.
#[inline]
pub(crate) fn is_fixed_pool(pool: &Rc<FixedPool>) -> bool {
    let own = current_core_ref().and_then(|core| core.fixed.as_ref());
    own.is_some_and(|own| Rc::ptr_eq(own, pool))
}

/// Whether the current core is `home`.
#[inline]
pub(crate) fn at_home(home: Home) -> bool {
    current_core_ref().is_some_and(|core| core.home == home)
}

/// The current core, if `shared` belongs to it.
#[inline(always)]
pub(crate) fn current_with(shared: *const Shared) -> Option<&'static Core> {
    current_core_ref().filter(|core| ptr::eq(core.shared_ptr, shared))
}

/// Queue a task on the core `owner`, which is not the current one, and wake
/// it if it sleeps. Takes the reference of the entry.
pub(crate) unsafe fn send(owner: *const Shared, h: TaskRef) {
    // SAFETY: the caller upholds this function's safety contract. `owner` is alive when `push`
    // is called, as the task points to it or the caller has it, and also whenever `push` calls
    // back. Not afterwards: the core may have run the task and ended.
    unsafe {
        let queued = (*owner).remote.push(h, || {
            #[cfg(test)]
            tests::before_wake();
            sys::notify((*owner).eventfd);
        });
        if !queued {
            // The core has shut down.
            task::reject(h);
        }
    }
}

/// A task's memory was released. Must be the task's last access to `owner`,
/// which is null for a task that no core ever took.
#[inline]
pub(crate) unsafe fn task_freed(owner: *const Shared) {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        if let Some(core) = current_with(owner) {
            core.freed.set(core.freed.get() + 1);
        } else if !owner.is_null() {
            // `AcqRel`: whoever frees `owner` must come after all others.
            let before = (*owner).remote_freed.fetch_add(1, AcqRel);
            if before == u64::MAX {
                // Zero: the core has ended and this was the last of its
                // tasks. `Runtime::drop` left a reference for us to drop.
                drop(Arc::from_raw(owner));
            }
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
    fn create(
        builder: &Builder,
        shared: Arc<Shared>,
        siblings: Arc<[Arc<Shared>]>,
        injector: Arc<Injector>,
    ) -> io::Result<OwnedCore> {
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
        let ns = |d: Duration| d.as_nanos().min(u32::MAX as u128) as u32;
        let spin_max = ns(builder.spin.unwrap_or(SPIN));
        let core = OwnedCore::new(Core {
            home: Home::new(),
            next: Cell::new(CORES.with(Cell::get)),
            shared,
            shared_ptr,
            queue: LocalQueue::new(),
            fresh: LocalQueue::new(),
            owned: OwnedList::new(),
            driver: RefCell::new(driver),
            timers: RefCell::new(Timers::new(builder.timer_capacity)),
            siblings,
            injector,
            ticks: Cell::new(0),
            fixed,
            main_woken: Cell::new(false),
            spawned: Cell::new(0),
            freed: Cell::new(0),
            hooks: builder.hooks.clone(),
            spin_max,
            spin_long: ns(builder.spin.unwrap_or(SPIN_LONG)),
            spin_untried: match builder.spin {
                Some(_) => spin_max / SPIN_GAP_SHARE,
                None => 0,
            },
            // Start at the limit: no polling until a short gap is seen.
            idle_gap_ns: Cell::new(spin_max),
            turn: Turn {
                left: Cell::new(TURN),
                moved: Cell::new(0),
                cut: Cell::new(false),
                messages: Cell::default(),
                bytes: Cell::default(),
            },
            wakes: Cell::new(0),
            tasks_run: Cell::new(0),
            trial: Trial::default(),
            polls: Cell::new(false),
            io_failures: Cell::new(0),
        });
        CORES.with(|c| c.set(&*core));
        Ok(core)
    }

    fn spawn<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        self.spawned.set(self.spawned.get() + 1);
        let (h, join) = task::new_task(future, self.shared_ptr);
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
        for (queue, until) in [
            (&self.queue, SHARE),
            (&self.fresh, BUDGET),
            (&self.queue, BUDGET),
        ] {
            while ran < until {
                self.turn.start();
                match queue.pop() {
                    // SAFETY: `h` came off one of this core's own queues, carrying the queue's
                    // reference, and we are on its owner thread with the core installed.
                    Some(h) => unsafe { task::run(h) },
                    None => break,
                }
                ran += 1;
            }
        }
        self.tasks_run.set(self.tasks_run.get().wrapping_add(ran));
        // SAFETY: tasks in this core's remote queue are its own, or have no owner yet.
        self.shared.remote.drain(|h| unsafe { self.receive(h) });
        let ticks = self.ticks.get().wrapping_add(1);
        self.ticks.set(ticks);
        // A task used up its turn, so this pass took long: look at everything
        // now instead of after many more passes like it.
        let long = self.turn.cut.replace(false);
        if self.queues_empty() || long || ticks % 32 == 0 {
            self.take_injected();
        }

        if self.queues_empty() && !self.main_is_woken() {
            self.park();
        } else {
            let r = if long {
                self.drive(Driver::poll_now)
            } else {
                self.drive(Driver::poll)
            };
            self.check_driver(r);
            // An idle core checks its timers on every wake-up.
            if long || ticks % TIMERS_EVERY == 0 {
                self.fire_timers(None);
            }
        }
    }

    #[inline]
    fn queues_empty(&self) -> bool {
        self.queue.is_empty() && self.fresh.is_empty()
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
            // unstarted and has no owner yet.
            unsafe {
                let next = (*h).queue_next.get();
                self.receive(h);
                h = next;
            }
        }
    }

    /// Put a task on the run queue. Takes the reference of the entry.
    ///
    /// # Safety
    /// This must be the task's own core, and the task not in the queue yet.
    #[inline(always)]
    pub(crate) unsafe fn enqueue(&self, h: TaskRef) {
        // SAFETY: the caller upholds this function's safety contract.
        unsafe { self.queue.push(h) };
    }

    /// Take in a task that was queued for this core from elsewhere, or for
    /// any core, with the reference of the entry.
    ///
    /// # Safety
    /// This must be the current core, and the task its own or without an
    /// owner.
    unsafe fn receive(&self, h: TaskRef) {
        // SAFETY: the caller upholds this function's safety contract.
        unsafe {
            if (*h).owner.load(Relaxed).is_null() {
                // It is new, and becomes ours.
                (*h).owner.store(self.shared_ptr as *mut Shared, Relaxed);
                self.spawned.set(self.spawned.get() + 1);
                self.owned.push(h);
            }
            if task::arrived(h) {
                self.queue.push(h);
                self.count_wakes(1);
            }
        }
    }

    /// Queue an unstarted task for whichever core is free first, and wake
    /// one sleeping core to take it.
    unsafe fn inject(&self, h: TaskRef) {
        // SAFETY: the caller upholds this function's safety contract.
        unsafe {
            if !self.injector.push(h) {
                // All cores are shutting down, this one too: it cancels the
                // task.
                self.receive(h);
                return;
            }
            // A core that is awake looks at the injector before it sleeps.
            for s in self.siblings.iter() {
                if !ptr::eq(Arc::as_ptr(s), self.shared_ptr) && s.unpark() {
                    return;
                }
            }
        }
    }

    /// Let the driver work, then see to what that left behind: receivers
    /// that can have a buffer now, and what operations had lent to the
    /// kernel, which is done with it.
    #[inline]
    fn drive(&self, f: impl FnOnce(&mut Driver) -> io::Result<()>) -> io::Result<()> {
        let mut driver = self.driver.borrow_mut();
        let end = self.queue.end();
        let main = self.main_woken.get();
        let r = f(&mut driver);
        // SAFETY: the driver only wakes tasks. They are taken off the queue in `tick`,
        // which nothing calls from in there.
        let new = unsafe { self.queue.move_new(end, &self.fresh) };
        self.count_wakes(new + usize::from(self.main_woken.get() && !main));
        let trash = !driver.trash.is_empty();
        let pool = driver.pool().filter(|pool| pool.owes_wakes()).cloned();
        drop(driver);
        if let Some(pool) = pool {
            pool.end_round();
        }
        if trash {
            self.empty_trash();
        }
        r
    }

    /// Returns whether there was any.
    #[cold]
    fn empty_trash(&self) -> bool {
        let mut any = false;
        loop {
            // One at a time: a destructor may leave more behind.
            let Some(keep) = self.driver.borrow_mut().trash.pop() else {
                return any;
            };
            any = true;
            task::contain(|| drop(keep));
        }
    }

    /// Wake the tasks whose timers are due. `at` is the time, if the caller has
    /// just read it.
    #[inline]
    fn fire_timers(&self, at: Option<Instant>) {
        let mut timers = self.timers.borrow_mut();
        if !timers.is_empty() {
            let before = self.queue.len() + usize::from(self.main_woken.get());
            timers.fire(at.unwrap_or_else(now));
            let after = self.queue.len() + usize::from(self.main_woken.get());
            self.count_wakes(after.saturating_sub(before));
        }
    }

    /// Tasks were woken, but not by another one of this core.
    #[inline]
    fn count_wakes(&self, n: usize) {
        self.wakes.set(self.wakes.get().wrapping_add(n as u64));
    }

    /// Sleep in the kernel until I/O completes, a timer is due, or another
    /// thread wakes us. Uses no CPU while asleep.
    fn park(&self) {
        let owes_wakes = || self.driver.borrow().pool().is_some_and(|p| p.owes_wakes());
        if self.has_work() || owes_wakes() {
            let r = self.drive(Driver::poll);
            self.check_driver(r);
            self.fire_timers(None);
            return;
        }
        if self.polls.get() && !self.trial.running() && self.look() {
            return;
        }
        let due = self.timers.borrow_mut().next_deadline();
        // The gap starts here: polling and then sleeping are one spell.
        let t0 = (self.spin_max != 0).then(now);
        // The last time the clock was read.
        let mut at = t0;
        let mut work = false;
        if let Some(t0) = t0 {
            let (found, end) = self.spin(due, t0);
            (work, at) = (found, Some(end));
        }
        if work || !self.fall_asleep() {
            self.check_driver(Ok(()));
            self.fire_timers(at);
            return;
        }
        if let Some(h) = &self.hooks.park {
            h();
            at = None;
        }
        // Not before polling, which takes some of this time.
        let timeout = due.map(|due| due.saturating_duration_since(at.unwrap_or_else(now)));
        let r = self.drive(|d| d.park(timeout));
        self.shared.remote.set_awake();
        at = (t0.is_some() || due.is_some()).then(now);
        if let (Some(t0), Some(at)) = (t0, at) {
            self.note_idle(at - t0);
        }
        if let Some(h) = &self.hooks.unpark {
            h();
        }
        self.check_driver(r);
        self.fire_timers(at);
    }

    /// For a core that polls anyway when it has nothing to do: ask the kernel
    /// first, and read the clock only if there is nothing. Often there is, such
    /// as the result of a send that was just queued. Returns whether there was.
    fn look(&self) -> bool {
        let r = self.drive(Driver::poll_now);
        let failed = r.is_err();
        self.check_driver(r);
        if !self.has_work() {
            return failed;
        }
        self.note_idle(LOOK);
        if self.ticks.get() % TIMERS_EVERY == 0 {
            self.fire_timers(None);
        }
        true
    }

    /// Whether there is something to do besides I/O and timers.
    #[inline]
    fn has_work(&self) -> bool {
        !self.queues_empty()
            || !self.shared.remote.is_empty()
            || self.main_is_woken()
            || self.injector.len() > 0
    }

    /// From now on other threads have to wake this core. Returns false if
    /// there is work, and then they do not.
    fn fall_asleep(&self) -> bool {
        if !self.shared.remote.set_asleep() {
            return false;
        }
        // Whoever brought work just before did not know it had to wake us.
        if self.has_work() {
            self.shared.remote.set_awake();
            return false;
        }
        true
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

    /// How long to poll before sleeping, at the time `now`.
    ///
    /// Polling a gap costs its whole length in CPU and saves one sleep and
    /// wake-up. That is worth it if the next work comes sooner for it, so
    /// try it out, unless the gaps are so long that it cannot be, or so short
    /// that the program's own limit already says yes. Before the first trial
    /// only short gaps are polled. Once polling has proved itself, a long gap
    /// or two is no reason to stop.
    fn polling(&self, now: u64) -> Polling {
        let gap = self.idle_gap_ns.get();
        let short = self.spin_max / SPIN_GAP_SHARE;
        let long = short.saturating_mul(if self.trial.wins() { 6 } else { 3 });
        if self.trial.running() || (self.spin_untried..long).contains(&gap) {
            let work = self.work();
            let untried = if gap < short {
                Polling::Short
            } else {
                Polling::No
            };
            self.trial.poll(now, work, untried, sys::thread_cpu)
        } else if gap < self.spin_untried {
            Polling::Short
        } else {
            Polling::No
        }
    }

    /// What came to this core so far.
    fn work(&self) -> Work {
        Work {
            wakes: self.wakes.get(),
            moved: [self.turn.messages.get(), self.turn.bytes.get()],
        }
    }

    /// Before sleeping, poll for work for up to `spin_max` or `spin_long`, if
    /// that is worth it. `t0` is when the core ran out of work, and `due` when
    /// the next timer fires. Returns whether work arrived or a timer is due,
    /// and the time.
    ///
    /// Waking a sleeping thread costs the waker a few microseconds (an
    /// inter-processor interrupt, and a VM exit on virtual machines), which
    /// under a steady stream of requests is more than the work itself.
    /// When gaps are longer than that this does nothing, so an idle or
    /// lightly loaded core still sleeps at once and burns no CPU. The same
    /// goes for a core that polls in vain (see [`polling`](Self::polling)).
    fn spin(&self, due: Option<Instant>, t0: Instant) -> (bool, Instant) {
        let polling = self.polling(clock(t0));
        self.polls.set(polling != Polling::No);
        let limit = match polling {
            Polling::No => return (false, t0),
            Polling::Short => self.spin_max,
            Polling::Long => self.spin_long,
        };
        let end = t0 + Duration::from_nanos(limit.into());
        loop {
            for _ in 0..16 {
                // Cheap when idle: with io_uring this reads two ring
                // counters and a flag, and enters the kernel only if it has
                // task work or completions for us.
                let r = self.drive(Driver::poll_now);
                if let Err(e) = r {
                    self.driver_failed(&e);
                    return (false, now());
                }
                if self.has_work() {
                    let now = now();
                    self.note_idle(now - t0);
                    return (true, now);
                }
                std::hint::spin_loop();
            }
            let now = now();
            if due.is_some_and(|due| due <= now) {
                self.note_idle(now - t0);
                return (true, now);
            }
            if now >= end {
                // Nothing came. The sleep that follows adds the rest of the
                // gap to the estimate.
                return (false, now);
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
        self.main_woken.set(true);
        loop {
            if self.take_main_wake() {
                self.tasks_run.set(self.tasks_run.get().wrapping_add(1));
                self.turn.start();
                if let Poll::Ready(v) = future.as_mut().poll(&mut cx) {
                    return v;
                }
            }
            self.tick();
        }
    }

    /// Whether the `block_on` future was woken, here or on another thread.
    #[inline]
    fn main_is_woken(&self) -> bool {
        self.main_woken.get() || self.shared.main_woken.load(SeqCst)
    }

    /// Like [`main_is_woken`](Self::main_is_woken), and forget it. The caller
    /// polls the future next.
    #[inline]
    fn take_main_wake(&self) -> bool {
        let here = self.main_woken.replace(false);
        // This has to be a swap. A store could wipe out a wake-up that came
        // after the load, and the poll could still miss what that one was
        // for, even on x86.
        let there =
            self.shared.main_woken.load(Relaxed) && self.shared.main_woken.swap(false, AcqRel);
        if there {
            self.count_wakes(1);
        }
        here || there
    }

    /// Cancel every task, then wait for the kernel to release all I/O.
    fn shutdown(&self) {
        // Nothing new can arrive from other threads after this.
        // SAFETY: tasks in this core's remote queue are its own, or have no owner yet.
        self.shared.remote.close(|h| unsafe { self.receive(h) });
        // The last core to stop takes every task nobody started.
        let mut h = self.injector.leave();
        while !h.is_null() {
            // SAFETY: as in `take_injected`.
            unsafe {
                let next = (*h).queue_next.get();
                self.receive(h);
                h = next;
            }
        }
        loop {
            self.cancel_tasks();
            {
                let mut driver = self.driver.borrow_mut();
                driver.shutdown();
                if driver.abandoned {
                    ABANDONED.with(|a| a.set(true));
                }
            }
            // The destructors of the buffers in there may start new tasks.
            if !self.empty_trash() {
                break;
            }
        }
    }

    fn cancel_tasks(&self) {
        loop {
            while let Some(h) = self.queue.pop().or_else(|| self.fresh.pop()) {
                // SAFETY: `h` came off one of this core's own queues, with the entry's reference.
                unsafe { task::unqueue(h) };
            }
            match self.owned.pop() {
                // SAFETY: `pop` unlinked the task, whose list reference is ours to use up.
                Some(h) => unsafe { task::shutdown(h) },
                None => break,
            }
        }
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
        match current_core_ref() {
            // Woken from its own core: no other thread to synchronise with.
            Some(core) if ptr::eq(core.shared_ptr, shared) => core.main_woken.set(true),
            _ => {
                // Not a store: that would hide an earlier wake-up which the
                // core has not taken yet, and what that one was for.
                shared.main_woken.swap(true, SeqCst);
                shared.unpark();
            }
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
    /// None if the program does not say.
    spin: Option<Duration>,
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
            entries: ENTRIES,
            workers: sys::allowed_cpus().len().max(1),
            pin: true,
            fixed_buffers: None,
            fixed_buffers_required: false,
            timer_capacity: 1024,
            driver: DriverKind::Auto,
            buffer_ring: None,
            cpus: None,
            hooks: Hooks::default(),
            spin: None,
        }
    }

    /// How long an idle core may poll for new work before it sleeps in the
    /// kernel.
    ///
    /// Without this call it is up to 200 µs, and only if that is worth it: for
    /// a moment now and then the core tries out whether it gets enough more
    /// done that way for the CPU time it takes, first with up to 50 µs, and
    /// with up to 200 once 50 have proved to be worth it. So it polls for
    /// clients that wait for each reply, which then send the next request
    /// sooner. It does not where requests arrive at their own pace, or rarely.
    ///
    /// Set it for lower latency at the price of CPU time. The core then polls
    /// whenever its idle gaps have lately averaged less than half of `max`. For
    /// gaps of up to one and a half times `max`, or three times while polling
    /// is worth it, it tries that out. A reply under a steady load comes some
    /// 10 µs sooner, and a core can be busy all the time. `Duration::ZERO` turns
    /// polling off.
    pub fn spin(mut self, max: Duration) -> Self {
        self.spin = Some(max);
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

    /// Size of each core's submission queue (rounded up to a power of two,
    /// and at most 32768).
    pub fn entries(mut self, entries: u32) -> Self {
        self.entries = entries.max(8);
        self
    }

    /// Number of cores (threads) for [`Builder::run`], at most 65536.
    /// Defaults to every CPU this process may use.
    pub fn workers(mut self, n: usize) -> Self {
        self.workers = n.clamp(1, crate::topology::MAX_CPUS);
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

    /// Give each core `count` registered buffers (at most 65535) of `size`
    /// bytes, available through
    /// [`FixedBuf::get`](crate::buf::FixedBuf::get). If there cannot be such
    /// a pool, or its registration fails (for example because of
    /// `RLIMIT_MEMLOCK`), the pool is disabled unless
    /// [`require_fixed_buffers`](Self::require_fixed_buffers) is set.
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
            core: Core::create(self, shared, siblings, Arc::new(Injector::new(1)))?,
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
                            let core = match Core::create(
                                self,
                                shared.clone(),
                                siblings,
                                injector.clone(),
                            ) {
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
    // SAFETY: the core never ran, so every task in its remote queue is unstarted and has no
    // owner, and comes with the reference of its entry.
    shared.remote.close(|h| unsafe { task::reject(h) });
    let mut h = injector.leave();
    while !h.is_null() {
        // SAFETY: as above, and `leave` handed the chain to us alone.
        unsafe {
            let next = (*h).queue_next.get();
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
        let mut wakers = f.wakers.lock().unwrap_or_else(|e| e.into_inner());
        if !wakers.iter().any(|w| w.will_wake(cx.waker())) {
            wakers.push(cx.waker().clone());
        }
        drop(wakers);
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
    core: OwnedCore,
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
        // Asked for by a waker that the driver or the timers are calling:
        // there is nothing to read then.
        let (Ok(d), Ok(timers)) = (self.driver.try_borrow(), self.timers.try_borrow()) else {
            return Stats {
                core: self.shared.index,
                ..Stats::outside()
            };
        };
        Stats {
            core: self.shared.index,
            tasks: self.owned.len(),
            queued: self.queue.len() + self.fresh.len(),
            spawned: self.spawned.get(),
            timers: timers.len(),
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

impl Drop for Core {
    fn drop(&mut self) {
        // Take the core off its thread's list.
        let me: *const Core = self;
        CORES.with(|head| {
            let mut at = head;
            while !at.get().is_null() && at.get() != me {
                // SAFETY: the list holds only live cores of this thread (see `find_core`).
                at = unsafe { &(*at.get()).next };
            }
            if at.get() == me {
                at.set(self.next.get());
            }
        });
    }
}

impl Drop for Runtime {
    fn drop(&mut self) {
        let prev = CURRENT.with(|c| c.replace(&*self.core as *const Core));
        self.core.shutdown();
        CURRENT.with(|c| c.set(prev));
        // Tasks still referenced from outside (a JoinHandle returned out of
        // block_on, a waker parked in another thread's data structure) keep
        // pointing at this core's shared state. Keep it alive for them with a
        // reference that the last of them drops (see `task_freed`).
        let core = &self.core;
        let left = core.spawned.get() - core.freed.get();
        let kept = Arc::into_raw(core.shared.clone());
        if core.shared.remote_freed.fetch_sub(left, AcqRel) == left {
            // There are none.
            // SAFETY: this takes back the reference from `into_raw`, which no task drops: the
            // count is zero, and grows only when a task of this core is freed.
            drop(unsafe { Arc::from_raw(kept) });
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
    let (h, join) = task::new_task(future, ptr::null());
    // SAFETY: `h` is a fresh task carrying a queue reference, and we are on a core of the
    // runtime, which keeps `target` alive.
    unsafe { send(Arc::as_ptr(target), h) };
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
    let (h, join) = task::new_task(future, ptr::null());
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

    thread_local! {
        /// Runs once, when this thread has queued a task on another core
        /// and is about to wake that core.
        static BEFORE_WAKE: Cell<Option<Box<dyn FnOnce()>>> = const { Cell::new(None) };
    }

    pub(crate) fn before_wake() {
        if let Some(f) = BEFORE_WAKE.take() {
            f();
        }
    }

    /// What I/O wakes runs first, but however much that is, those that wait
    /// longest get their share of every pass, and are taken in order.
    #[test]
    fn new_io_does_not_starve_the_queue() {
        const WAITING: u64 = 5 * SHARE + 3;
        const { assert!(SHARE > 0 && SHARE < BUDGET) };
        let rt = Builder::new().build().unwrap();
        let _guard = rt.enter().unwrap();
        let ran = Rc::new(RefCell::new(Vec::new()));
        let queue = |name: u64| {
            let ran = ran.clone();
            drop(rt.spawn(async move { ran.borrow_mut().push(name) }));
        };
        (0..WAITING).for_each(queue);
        // As if the driver woke more tasks after each pass than fit in one.
        for pass in 0..7 {
            let new = 1000 * (pass + 1)..1000 * (pass + 1) + 2 * BUDGET;
            let end = rt.core.queue.end();
            new.clone().for_each(queue);
            // SAFETY: no task has left the queue since `end`.
            unsafe { rt.core.queue.move_new(end, &rt.core.fresh) };
            assert_eq!(rt.core.fresh.len() as u64, 2 * BUDGET);

            ran.borrow_mut().clear();
            rt.core.tick();
            let ran = ran.borrow();
            assert_eq!(ran.len() as u64, BUDGET);
            let (old, rest) = ran.split_at(SHARE as usize);
            let first = pass * SHARE;
            let old_ones = (first..WAITING).chain((WAITING.max(first) - WAITING..).map(|i| {
                // What the first pass left over follows.
                1000 + BUDGET - SHARE + i
            }));
            assert!(
                old.iter().copied().eq(old_ones.take(SHARE as usize)),
                "{old:?}"
            );
            assert!(rest.iter().copied().eq(new.take(rest.len())), "{rest:?}");
        }
        // Nothing got lost on the way.
        let left = rt.core.stats().queued as u64;
        assert_eq!(left, WAITING + 7 * 2 * BUDGET - 7 * BUDGET);
        ran.borrow_mut().clear();
        while !rt.core.queues_empty() {
            // Or the last pass would go to sleep.
            rt.core.main_woken.set(true);
            rt.core.tick();
        }
        assert_eq!(ran.borrow().len() as u64, left);
    }

    /// However short the idle gaps are, a core tries out whether polling is
    /// worth it. Until then it polls only if they are short.
    #[test]
    fn a_core_tries_out_polling_for_all_but_long_gaps() {
        let own = || Builder::new().spin(Duration::from_micros(50));
        for (builder, gap, polls, tries) in [
            (Builder::new(), 0, true, true),
            (Builder::new(), 24_000, true, true),
            (Builder::new(), 26_000, false, true),
            (Builder::new(), 74_000, false, true),
            (Builder::new(), 76_000, false, false),
            // A program that sets the limit has made its choice for these.
            (own(), 0, true, false),
            (own(), 24_000, true, false),
            (own(), 26_000, false, true),
            (own(), 74_000, false, true),
            (own(), 76_000, false, false),
        ] {
            let rt = builder.build().unwrap();
            rt.core.idle_gap_ns.set(gap);
            // Trials start every 96 ms, with a slice that polls.
            let polling = |now| rt.core.polling(now) != Polling::No;
            assert_eq!(polling(5_000_000), polls, "gap {gap}");
            assert_eq!(polling(96_000_000), polls || tries, "gap {gap}");
            assert_eq!(rt.core.trial.running(), tries, "gap {gap}");
        }
    }

    /// The program's own limit holds, whatever the trials say.
    #[test]
    fn a_core_polls_for_as_long_as_has_proved_to_be_worth_it() {
        let own = || Builder::new().spin(Duration::from_micros(50));
        for (builder, proved, limit) in [
            (Builder::new(), Polling::No, 0),
            (Builder::new(), Polling::Short, 50_000),
            (Builder::new(), Polling::Long, 200_000),
            (own(), Polling::Short, 50_000),
            (own(), Polling::Long, 50_000),
        ] {
            let rt = builder.build().unwrap();
            rt.core.trial.settle(proved);
            rt.core.idle_gap_ns.set(30_000);
            // No work comes.
            let t0 = Instant::now();
            assert!(!rt.core.spin(None, t0).0);
            assert!(t0.elapsed() >= Duration::from_nanos(limit));
        }
        let rt = own().build().unwrap();
        assert_eq!([rt.core.spin_max, rt.core.spin_long], [50_000; 2]);
    }

    #[test]
    fn a_core_that_polls_until_a_timer_is_due_does_not_sleep() {
        let parks = Arc::new(AtomicU64::new(0));
        let count = parks.clone();
        let rt = Builder::new()
            .spin(Duration::from_secs(4))
            .on_park(move || {
                count.fetch_add(1, Relaxed);
            })
            .build()
            .unwrap();
        rt.core.idle_gap_ns.set(0);
        rt.block_on(crate::time::sleep(Duration::from_millis(3)));
        assert_eq!(parks.load(Relaxed), 0);
    }

    /// What a task waits for is often there as soon as the kernel is asked. Other
    /// systems than Linux take their time to hand it over.
    #[cfg(target_os = "linux")]
    #[cfg_attr(miri, ignore = "needs sockets")]
    #[test]
    fn a_core_that_is_never_idle_seldom_reads_the_clock() {
        for kind in [DriverKind::Auto, DriverKind::Epoll] {
            let rt = Builder::new().driver(kind).build().unwrap();
            rt.core.trial.settle(Polling::Short);
            rt.core.idle_gap_ns.set(0);
            rt.block_on(async {
                // Something that needs the clock, now and then.
                let timer = spawn(crate::time::sleep(Duration::from_secs(3600)));
                let l = crate::net::TcpListener::bind("127.0.0.1:0").unwrap();
                let a = crate::net::TcpStream::connect(l.local_addr().unwrap());
                let (a, b) = (a.await.unwrap(), l.accept().await.unwrap().0);
                let (mut msg, mut buf) = (vec![1; 8], Vec::with_capacity(8));
                let before = CLOCK_READ.get();
                for _ in 0..1000 {
                    msg = a.write_all(msg).await.1;
                    buf.clear();
                    buf = b.read(buf).await.1;
                    assert_eq!(buf, msg);
                }
                let read = CLOCK_READ.get() - before;
                assert!(read <= 500, "{read} times, {kind:?}");
                timer.abort();
            });
        }
    }

    /// A core that has one request to answer, and then nothing to do, sends the
    /// answer without the way through the ring. A busy one does not.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_core_with_nothing_else_to_do_sends_at_once() {
        use crate::net::UnixStream;
        // Whether the write is done when it is first polled.
        async fn at_once(a: &UnixStream, b: &UnixStream) -> bool {
            let mut write = std::pin::pin!(a.write_all(vec![1; 8]));
            let mut first = None;
            let (r, _) = std::future::poll_fn(|cx| {
                let p = write.as_mut().poll(cx);
                first.get_or_insert(p.is_ready());
                p
            })
            .await;
            r.unwrap();
            let (n, _) = b.read(Vec::with_capacity(100)).await;
            assert_eq!(n.unwrap(), 8);
            first.unwrap()
        }
        let builder = Builder::new().driver(DriverKind::IoUring);
        let Ok(rt) = builder.build() else {
            return;
        };
        let gap = &rt.core.idle_gap_ns;
        rt.block_on(async {
            let (a, b) = UnixStream::pair().unwrap();
            for _ in 0..100 {
                gap.set(30_000);
                assert!(at_once(&a, &b).await, "nothing else to do");
                // The first look into the ring finds something each time.
                gap.set(LOOK.as_nanos() as u32);
                assert!(!at_once(&a, &b).await, "never idle");
                gap.set(30_000);
                let other = spawn(async {});
                assert!(!at_once(&a, &b).await, "another task is ready");
                other.await.unwrap();
            }
        });
        // One that never polls does not know its gaps. There it is for the least
        // CPU time.
        let rt = builder.spin(Duration::ZERO).build().unwrap();
        rt.block_on(async {
            let (a, b) = UnixStream::pair().unwrap();
            assert!(at_once(&a, &b).await, "no polling");
        });
    }

    /// Nor does a datagram that is already there have to wait for the next pass.
    #[cfg(target_os = "linux")]
    #[cfg_attr(miri, ignore = "needs sockets")]
    #[test]
    fn datagrams_that_are_there_take_no_pass_of_the_scheduler() {
        use crate::net::{UdpSocket, UnixDatagram};
        let ticks = || current_core_ref().unwrap().ticks.get();
        // No task may go on for ever, and the kernel may be late at times.
        let few = |before: u32, what: &str| {
            let ticks = ticks() - before;
            assert!((4000 / TURN..1000).contains(&ticks), "{what}: {ticks}");
        };
        for kind in [DriverKind::Auto, DriverKind::Epoll] {
            let rt = Builder::new().driver(kind).build().unwrap();
            rt.block_on(async {
                let bind = || UdpSocket::bind("127.0.0.1:0").unwrap();
                let (a, b) = (bind(), bind());
                let (to_a, to_b) = (a.local_addr().unwrap(), b.local_addr().unwrap());
                let mut buf = vec![1; 8];
                let before = ticks();
                for _ in 0..1000 {
                    for (from, to, addr) in [(&a, &b, to_b), (&b, &a, to_a)] {
                        buf = from.send_to(buf, addr).await.1;
                        buf.clear();
                        let (got, back) = to.recv_from(buf).await;
                        assert_eq!(got.unwrap(), (8, from.local_addr().unwrap()));
                        buf = back;
                    }
                }
                few(before, "UDP");

                let (a, b) = UnixDatagram::pair().unwrap();
                let before = ticks();
                for _ in 0..1000 {
                    for (from, to) in [(&a, &b), (&b, &a)] {
                        buf = from.send(buf).await.1;
                        buf.clear();
                        buf = to.recv(buf).await.1;
                        assert_eq!(buf, [1; 8]);
                    }
                }
                few(before, "Unix");
            });
        }
    }

    /// What came to the core that runs the caller, and in how many runs.
    fn came() -> Work {
        current_core_ref().unwrap().work()
    }

    #[cfg_attr(miri, ignore = "needs sockets")]
    #[test]
    fn a_core_counts_what_it_moves() {
        use crate::{io::PollStream, net};
        const N: usize = 1000;
        let kinds = [
            DriverKind::Auto,
            #[cfg(target_os = "linux")]
            DriverKind::Epoll,
        ];
        for kind in kinds {
            let Ok(rt) = Builder::new().driver(kind).buffer_ring(8, 4096).build() else {
                continue;
            };
            rt.block_on(async {
                let l = net::TcpListener::bind("127.0.0.1:0").unwrap();
                let a = net::TcpStream::connect(l.local_addr().unwrap())
                    .await
                    .unwrap();
                let (b, _) = l.accept().await.unwrap();
                // Waiting for a socket to be ready moves nothing.
                let moved = |before: Work, bytes: usize, by: &str| {
                    let [messages, moved] = came().since(before).moved;
                    assert_eq!(moved.amount, bytes as u64, "{by}, {kind:?}");
                    assert!(moved.runs <= 2 && messages.amount == 0);
                };

                let before = came();
                a.write_all(vec![1; N]).await.0.unwrap();
                moved(before, N, "write_all");
                crate::yield_now().await;
                let mut got = 0;
                while got < N {
                    got += b.read(Vec::with_capacity(N)).await.0.unwrap();
                }
                moved(before, 2 * N, "read");

                crate::yield_now().await;
                let before = came();
                a.write_all(vec![1; N]).await.0.unwrap();
                let mut stream = b.recv_stream().unwrap();
                let mut got = 0;
                while got < N {
                    got += stream.next().await.unwrap().unwrap().len();
                }
                drop(stream);
                moved(before, 2 * N, "recv_stream");

                crate::yield_now().await;
                let (mut a, mut b) = (PollStream::new(a), PollStream::new(b));
                let before = came();
                a.write_all(&[1; N]).await.unwrap();
                moved(before, N, "PollStream::write_all");
                let mut got = 0;
                while got < N {
                    got += b.read(&mut [0; N]).await.unwrap();
                }
                moved(before, 2 * N, "PollStream::read");

                // A large transfer does not count for more than its first part.
                crate::yield_now().await;
                let before = came();
                a.write_all(&[1; 20_000]).await.unwrap();
                moved(before, 16_384, "a large write");
            });
        }
    }

    #[test]
    fn a_core_counts_messages_and_the_runs_that_move_them() {
        use crate::sync::mpsc;
        Builder::new().build().unwrap().block_on(async {
            let (tx, mut rx) = mpsc::channel(8);
            (0..5).for_each(|i| tx.try_send(i).unwrap());
            // All in one turn, whichever way they are taken.
            crate::yield_now().await;
            let before = came();
            assert_eq!(rx.recv().await, Some(0));
            while let Ok(Some(_)) = rx.try_recv() {}
            let [messages, bytes] = came().since(before).moved;
            assert_eq!([messages.amount, messages.runs], [5, 1]);
            assert_eq!([bytes.amount, bytes.runs], [0, 0]);
            // And each in a turn of its own.
            (0..3).for_each(|i| tx.try_send(i).unwrap());
            for _ in 0..3 {
                crate::yield_now().await;
                rx.recv().await.unwrap();
            }
            let [messages, _] = came().since(before).moved;
            assert_eq!([messages.amount, messages.runs], [8, 4]);
            crate::yield_now().await;
            tx.send(1).await.unwrap();
            let [messages, _] = came().since(before).moved;
            assert_eq!([messages.amount, messages.runs], [9, 5]);
        });
    }

    #[cfg_attr(miri, ignore = "needs sockets")]
    #[test]
    fn a_core_counts_datagrams_as_messages() {
        use crate::net::UdpSocket;
        let kinds = [
            DriverKind::Auto,
            #[cfg(target_os = "linux")]
            DriverKind::Epoll,
        ];
        for kind in kinds {
            let rt = Builder::new().driver(kind).build().unwrap();
            rt.block_on(async {
                let before = came();
                let moved = || came().since(before).moved.map(|m| m.amount);
                let bind = || UdpSocket::bind("127.0.0.1:0").unwrap();
                let (a, b) = (bind(), bind());
                let to = b.local_addr().unwrap();
                let room = || Vec::with_capacity(8);
                a.send_to(vec![1; 8], to).await.0.unwrap();
                // Cut into five.
                a.send_segments(vec![1; 9], 2, to).await.0.unwrap();
                assert_eq!(moved(), [6, 0], "sent, {kind:?}");
                b.recv_from(room()).await.0.unwrap();
                b.recv_segments(room()).await.0.unwrap();
                assert_eq!(moved(), [8, 0], "received, {kind:?}");
                let (a, b) = (bind(), bind());
                a.connect(b.local_addr().unwrap()).unwrap();
                b.connect(a.local_addr().unwrap()).unwrap();
                a.send(vec![1; 8]).await.0.unwrap();
                b.recv(room()).await.0.unwrap();
                assert_eq!(moved(), [10, 0], "connected, {kind:?}");

                #[cfg(unix)]
                {
                    use crate::net::UnixDatagram;
                    let (a, b) = UnixDatagram::pair().unwrap();
                    a.send(vec![1; 8]).await.0.unwrap();
                    b.recv(room()).await.0.unwrap();
                    assert_eq!(moved(), [12, 0], "Unix, {kind:?}");
                    let name = format!("kinetio-{}-{kind:?}", std::process::id());
                    let path = std::env::temp_dir().join(name);
                    let b = UnixDatagram::bind(&path).unwrap();
                    let a = UnixDatagram::unbound().unwrap();
                    let sent = a.send_to(vec![1; 8], &path).await.0;
                    std::fs::remove_file(&path).unwrap();
                    sent.unwrap();
                    b.recv_from(room()).await.0.unwrap();
                    assert_eq!(moved(), [14, 0], "Unix with a path, {kind:?}");
                }
            });
        }
    }

    /// What tasks of the same core wake comes from within.
    #[test]
    fn a_core_counts_wake_ups_from_outside() {
        // Woken once, by another thread.
        async fn woken() {
            let mut thread = None;
            std::future::poll_fn(|cx| {
                if thread.is_some() {
                    return Poll::Ready(());
                }
                let waker = cx.waker().clone();
                thread = Some(std::thread::spawn(|| waker.wake()));
                Poll::Pending
            })
            .await;
        }
        Builder::new().build().unwrap().block_on(async {
            let before = came().wakes;
            for _ in 0..10 {
                crate::spawn(crate::yield_now()).await.unwrap();
                crate::yield_now().await;
            }
            assert_eq!(came().wakes, before);
            // The time can be over before the sleep begins, but not every time.
            while came().wakes == before {
                crate::time::sleep(Duration::from_millis(1)).await;
            }
            assert_eq!(came().wakes, before + 1, "by a timer");
            woken().await;
            assert_eq!(came().wakes, before + 2, "the main future");
            crate::spawn(woken()).await.unwrap();
            assert_eq!(came().wakes, before + 3, "a task");
        });
    }

    #[cfg_attr(miri, ignore = "its clock counts what it does, not the time")]
    #[test]
    fn polling_before_a_sleep_does_not_delay_timers() {
        let ms = Duration::from_millis;
        // It can be late for other reasons, but not every time.
        assert!((0..50).any(|_| {
            let rt = Builder::new().spin(ms(10)).build().unwrap();
            rt.core.idle_gap_ns.set(0);
            let t0 = Instant::now();
            rt.block_on(crate::time::sleep(ms(20)));
            t0.elapsed() < ms(30)
        }));
    }

    /// Once a task is in the queue of another core, that core may run it,
    /// end, and be gone. It must be there still if it has to be woken.
    #[test]
    fn a_core_that_is_being_woken_stays_until_then() {
        let (send, on_core) = std::sync::mpsc::channel();
        let ready = Arc::new(AtomicBool::new(false));
        let done = ready.clone();
        let core = std::thread::spawn(move || {
            let rt = Builder::new().spin(Duration::ZERO).build().unwrap();
            let shared = Arc::downgrade(&rt.core.shared);
            let core = shared.clone();
            rt.block_on(async move {
                // Ends the sleep without help from the other thread.
                let bell = crate::net::TcpListener::bind("127.0.0.1:0").unwrap();
                let addr = bell.local_addr().unwrap();
                let task = spawn(std::future::poll_fn(move |cx| {
                    if done.load(Acquire) {
                        return Poll::Ready(());
                    }
                    let waker = cx.waker().clone();
                    send.send((waker, core.clone(), addr)).unwrap();
                    Poll::Pending
                }));
                bell.accept().await.unwrap();
                task.await.unwrap();
            });
            drop(rt);
            shared
        });
        let (waker, shared, bell) = on_core.recv().unwrap();
        while !shared.upgrade().unwrap().remote.is_asleep() {
            std::thread::yield_now();
        }
        ready.store(true, Release);
        let gone = Rc::new(RefCell::new(None));
        BEFORE_WAKE.set(Some(Box::new({
            let gone = gone.clone();
            move || {
                std::net::TcpStream::connect(bell).unwrap();
                let shared = core.join().unwrap();
                assert!(shared.strong_count() > 0, "about to use freed memory");
                *gone.borrow_mut() = Some(shared);
            }
        })));
        // Uses up the last reference to the task from outside its core.
        waker.wake();
        let shared = gone.take().expect("the core was asleep");
        assert_eq!(shared.strong_count(), 0, "leaked");
    }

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
