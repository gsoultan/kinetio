//! A task is known to its core, to its `JoinHandle` and to wakers, and those
//! can be anywhere: on the task's core, on other threads, outside the runtime,
//! inside another one, or left over when the runtime has ended. These tests
//! make, use and drop them in all those places, in every order. The future and
//! its output must be dropped once each, and no wake-up may get lost.
//!
//! Whether the task's memory is freed once, and not too early, is for Miri and
//! AddressSanitizer to see.

mod common;

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::*};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use common::times;
use kinetio::{spawn, spawn_balanced, spawn_on, yield_now, Builder, JoinHandle, Runtime};

/// Counts the values that exist.
#[derive(Clone, Default)]
struct Count(Arc<AtomicUsize>);

struct Counted(Count);

impl Count {
    fn one(&self) -> Counted {
        self.0.fetch_add(1, Relaxed);
        Counted(self.clone())
    }

    fn get(&self) -> usize {
        self.0.load(Relaxed)
    }
}

impl Drop for Counted {
    fn drop(&mut self) {
        let before = self.0 .0.fetch_sub(1, Relaxed);
        assert!(before > 0, "dropped twice");
    }
}

/// Runs until `done` is set. Each poll leaves another waker in `wakers`.
struct Waits {
    done: Rc<Cell<bool>>,
    wakers: Rc<RefCell<Vec<Waker>>>,
    /// What the future owns, and later the output.
    value: Option<Counted>,
}

impl Future for Waits {
    type Output = Counted;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Counted> {
        if self.done.get() {
            return Poll::Ready(self.value.take().unwrap());
        }
        self.wakers.borrow_mut().push(cx.waker().clone());
        Poll::Pending
    }
}

/// Wakers for whoever comes first.
#[derive(Default)]
struct Pile {
    wakers: Mutex<Vec<Waker>>,
    /// Tells the other threads to end.
    stop: AtomicBool,
}

impl Pile {
    /// A pile that `n` threads play with.
    fn with_threads(n: u64) -> (Arc<Pile>, Vec<std::thread::JoinHandle<()>>) {
        let pile = Arc::new(Pile::default());
        let threads = (1..=n).map(|n| {
            let pile = pile.clone();
            std::thread::spawn(move || {
                let mut seed = 0x9E37_79B9_7F4A_7C15_u64.wrapping_mul(n);
                while !pile.stop.load(Relaxed) {
                    pile.play(&mut seed);
                    std::thread::yield_now();
                }
            })
        });
        let threads = threads.collect();
        (pile, threads)
    }

    /// A future that has to be woken `left` times, and leaves wakers here.
    fn future(self: &Arc<Pile>, mut left: usize, value: Counted) -> impl Future<Output = ()> {
        let pile = self.clone();
        std::future::poll_fn(move |cx| {
            let _keep = &value;
            if left == 0 {
                return Poll::Ready(());
            }
            left -= 1;
            pile.put(cx.waker().clone());
            pile.put(cx.waker().clone());
            // To go on for sure, whatever becomes of the others.
            cx.waker().wake_by_ref();
            Poll::Pending
        })
    }

    fn put(&self, waker: Waker) {
        self.wakers.lock().unwrap().push(waker);
    }

    /// Do one of many things with a waker of the pile.
    fn play(&self, seed: &mut u64) {
        *seed ^= *seed << 13;
        *seed ^= *seed >> 7;
        *seed ^= *seed << 17;
        let mut wakers = self.wakers.lock().unwrap();
        if wakers.is_empty() {
            return;
        }
        let i = (*seed >> 8) as usize % wakers.len();
        match *seed % 5 {
            0 => {
                let copy = wakers[i].clone();
                wakers.push(copy);
            }
            1 => {
                let waker = wakers.swap_remove(i);
                drop(wakers);
                waker.wake();
            }
            2 => {
                let waker = wakers.swap_remove(i);
                drop(wakers);
                waker.wake_by_ref();
                self.put(waker);
            }
            3 => {
                let waker = wakers.swap_remove(i);
                drop(wakers);
                let copy = waker.clone();
                drop(waker);
                self.put(copy);
            }
            _ => {
                let waker = wakers.swap_remove(i);
                drop(wakers);
                drop(waker);
            }
        }
    }
}

/// A task that waits, with everything needed to end it.
struct Task {
    handle: Option<JoinHandle<Counted>>,
    done: Rc<Cell<bool>>,
    wakers: Rc<RefCell<Vec<Waker>>>,
}

impl Task {
    /// On the current runtime.
    fn start(count: &Count) -> Task {
        let mut task = Task {
            handle: None,
            done: Rc::default(),
            wakers: Rc::default(),
        };
        task.handle = Some(spawn(Waits {
            done: Rc::clone(&task.done),
            wakers: Rc::clone(&task.wakers),
            value: Some(count.one()),
        }));
        task
    }

    fn waker(&self) -> Waker {
        self.wakers.borrow().last().unwrap().clone()
    }
}

/// `f` on another thread, which has ended when this returns.
fn elsewhere<R: Send>(f: impl FnOnce() -> R + Send) -> R {
    std::thread::scope(|s| s.spawn(f).join().unwrap())
}

/// Wakers made here and dropped there, and the other way round, before and
/// after the task has finished, with and without its handle.
#[test]
fn wakers_change_threads() {
    let rt = Runtime::new().unwrap();
    for order in 0..16 {
        let bit = |n: usize| order >> n & 1 != 0;
        let count = Count::default();
        rt.block_on(async {
            let mut task = Task::start(&count);
            yield_now().await;
            // Three made here, of which one goes elsewhere for good.
            let here: Vec<_> = (0..3).map(|_| task.waker()).collect();
            // Two made elsewhere.
            let there = elsewhere(|| [here[0].clone(), here[0].clone()]);
            let mut here = here.into_iter();
            let gone = here.next();
            elsewhere(move || drop(gone));
            if bit(0) {
                // More are dropped here than were made here.
                drop((here, there));
                task.wakers.borrow_mut().truncate(1);
            } else {
                elsewhere(move || drop((here, there)));
            }
            if bit(1) {
                task.handle = None;
            }
            let last = task.waker();
            task.done.set(true);
            task.wakers.borrow_mut().clear();
            let kept = bit(2).then(|| last.clone());
            match bit(3) {
                true => last.wake(),
                false => elsewhere(move || last.wake()),
            }
            for _ in 0..4 {
                yield_now().await;
            }
            assert_eq!(count.get(), usize::from(!bit(1)), "order {order}");
            // The task has finished, and this waker is still there.
            if let Some(waker) = kept {
                let copy = waker.clone();
                elsewhere(move || copy.wake());
                waker.wake_by_ref();
                drop(waker);
            }
            if let Some(handle) = task.handle {
                assert!(handle.is_finished());
                assert!(handle.await.is_ok());
            }
        });
        assert_eq!(count.get(), 0, "order {order}");
    }
}

/// A task woken here and elsewhere at the same time is in two queues at once.
/// It may finish while it is in the second.
#[test]
fn a_task_may_be_in_two_queues() {
    let rt = Runtime::new().unwrap();
    for order in 0..8 {
        let bit = |n: usize| order >> n & 1 != 0;
        let count = Count::default();
        rt.block_on(async {
            let mut task = Task::start(&count);
            yield_now().await;
            let waker = task.waker();
            if bit(0) {
                task.handle = None;
            }
            if bit(1) {
                task.done.set(true);
            }
            if bit(2) {
                waker.wake_by_ref();
                elsewhere(|| waker.wake_by_ref());
            } else {
                elsewhere(|| waker.wake_by_ref());
                waker.wake_by_ref();
            }
            task.wakers.borrow_mut().clear();
            drop(waker);
            for _ in 0..4 {
                yield_now().await;
            }
            assert_eq!(count.get(), usize::from(!(bit(0) && bit(1))));
            let polls = task.wakers.borrow().len();
            assert!(bit(1) || polls >= 1, "never polled");
            if !bit(1) {
                task.done.set(true);
                task.waker().wake();
                yield_now().await;
            }
            if let Some(handle) = task.handle {
                assert!(handle.await.is_ok());
            }
        });
        assert_eq!(count.get(), 0, "order {order}");
    }
}

/// Handles and wakers are used while their runtime is not running, or while
/// another one of the same thread is.
#[test]
fn tasks_are_ended_from_outside_their_runtime() {
    #[derive(Clone, Copy, Debug)]
    enum End {
        Wake,
        Abort,
        DropHandleAndWake,
        AbortAndDropHandle,
        DropHandleAndRuntime,
        DropRuntime,
    }
    use End::*;
    for inside_another in [false, true] {
        for end in [
            Wake,
            Abort,
            DropHandleAndWake,
            AbortAndDropHandle,
            DropHandleAndRuntime,
            DropRuntime,
        ] {
            let count = Count::default();
            let rt = Runtime::new().unwrap();
            let other = Runtime::new().unwrap();
            let mut task = rt.block_on(async {
                let task = Task::start(&count);
                yield_now().await;
                task
            });
            let mut rt = Some(rt);
            let mut act = || {
                let waker = task.waker();
                match end {
                    Wake => {
                        task.done.set(true);
                        waker.wake_by_ref();
                    }
                    Abort => task.handle.as_ref().unwrap().abort(),
                    DropHandleAndWake => {
                        task.done.set(true);
                        task.handle = None;
                        waker.wake_by_ref();
                    }
                    AbortAndDropHandle => {
                        let handle = task.handle.take().unwrap();
                        handle.abort();
                        handle.abort();
                    }
                    DropHandleAndRuntime => {
                        task.handle = None;
                        rt = None;
                    }
                    DropRuntime => rt = None,
                }
                assert!(count.get() <= 1);
                waker
            };
            let waker = match inside_another {
                true => other.block_on(async { act() }),
                false => act(),
            };
            if let Some(rt) = &rt {
                rt.block_on(async {
                    for _ in 0..3 {
                        yield_now().await;
                    }
                });
            }
            // Nothing is left to wake, wherever that happens.
            waker.wake_by_ref();
            let copies = [waker.clone(), waker.clone()];
            let [one, two] = copies;
            other.block_on(async { one.wake() });
            elsewhere(|| two.wake());
            let result = task.handle.take().map(|handle| {
                assert!(handle.is_finished(), "{end:?}");
                other.block_on(handle)
            });
            match (end, result) {
                (Wake, Some(Ok(_))) => {}
                (Abort | DropRuntime, Some(Err(e))) => assert!(e.is_cancelled()),
                (DropHandleAndWake | AbortAndDropHandle | DropHandleAndRuntime, None) => {}
                (end, _) => panic!("{end:?} ended in another way"),
            }
            assert_eq!(count.get(), 0, "{end:?}");
            drop(rt);
            task.wakers.borrow_mut().clear();
            elsewhere(move || drop(waker));
        }
    }
}

/// The output of a task is a waker of that task, so the task holds on to
/// itself until somebody takes it.
#[test]
fn a_task_may_return_its_own_waker() {
    for keep_handle in [false, true] {
        kinetio::block_on(async {
            let handle =
                spawn(async { std::future::poll_fn(|cx| Poll::Ready(cx.waker().clone())).await });
            if !keep_handle {
                drop(handle);
                yield_now().await;
                return;
            }
            yield_now().await;
            let waker = handle.await.unwrap();
            waker.wake_by_ref();
            elsewhere(move || waker.wake());
        });
    }
}

/// A task ends just when another thread lets go of it. Only the task itself
/// can tell its core that this has happened: the two do nothing else together
/// until its memory is gone.
#[test]
fn another_thread_lets_go_of_a_task_that_ends() {
    let count = Count::default();
    kinetio::block_on(async {
        for i in 0..times(1_000) {
            let mut task = Task::start(&count);
            yield_now().await;
            let waker = task.waker();
            let thread = std::thread::spawn(move || match i % 4 {
                0 => drop(waker),
                1 => drop(waker.clone()),
                2 => waker.wake_by_ref(),
                _ => waker.wake(),
            });
            for _ in 0..i / 4 % 4 {
                yield_now().await;
            }
            task.done.set(true);
            task.waker().wake();
            task.wakers.borrow_mut().clear();
            if i % 3 == 0 {
                task.handle = None;
                yield_now().await;
            } else if let Some(handle) = task.handle.take() {
                assert!(handle.await.is_ok());
            }
            thread.join().unwrap();
        }
        yield_now().await;
    });
    assert_eq!(count.get(), 0);
}

/// Give up `handle` in one of several ways.
async fn end(handle: JoinHandle<()>, how: usize) {
    match how % 5 {
        0 => handle.abort(),
        1 => drop(handle),
        2 => {
            handle.abort();
            assert!(handle.await.map_or_else(|e| e.is_cancelled(), |()| true));
        }
        _ => handle.await.unwrap(),
    }
}

/// Two other threads and the core itself clone, use and drop the wakers of
/// the same tasks, at random, while the tasks finish, are aborted, or lose
/// their handles.
#[test]
fn wakers_are_used_everywhere_at_once() {
    let (pile, threads) = Pile::with_threads(2);
    let count = Count::default();
    kinetio::block_on(async {
        let mut seed = 77;
        for i in 0..times(20_000) {
            let handle = spawn(pile.future(i % 4, count.one()));
            for _ in 0..i % 3 {
                yield_now().await;
                pile.play(&mut seed);
            }
            end(handle, i).await;
        }
        for _ in 0..8 {
            yield_now().await;
        }
        assert_eq!(count.get(), 0, "futures of finished tasks are left");
    });
    pile.stop.store(true, Relaxed);
    for thread in threads {
        thread.join().unwrap();
    }
}

/// The same with tasks that run on another core than their handles, or on
/// whichever is free. At the end some are still on their way there.
#[test]
fn wakers_and_handles_are_used_on_different_cores() {
    let (pile, threads) = Pile::with_threads(1);
    let count = Count::default();
    for round in 0..if cfg!(miri) { 2 } else { 20 } {
        Builder::new()
            .workers(2)
            .run(|core| {
                let (pile, count) = (pile.clone(), count.clone());
                async move {
                    let mut seed = 77 + core as u64;
                    for i in round..round + times(1_000) {
                        let (pile2, value) = (pile.clone(), count.one());
                        let make = move || pile2.future(i % 4, value);
                        let handle = match i % 2 {
                            0 => spawn_on(1 - core, make),
                            _ => spawn_balanced(make),
                        };
                        for _ in 0..i % 3 {
                            yield_now().await;
                            pile.play(&mut seed);
                        }
                        end(handle, i / 2).await;
                    }
                }
            })
            .unwrap();
        assert_eq!(count.get(), 0, "futures of an ended runtime are left");
    }
    pile.stop.store(true, Relaxed);
    for thread in threads {
        thread.join().unwrap();
    }
}
