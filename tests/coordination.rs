//! Core-local Semaphore, Notify, CancellationToken; join!/select!;
//! JoinSet; BufStream.

mod common;

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::rc::Rc;
use std::time::Duration;

use common::times;
use kinetio::io::{BufStream, PollStream};
use kinetio::net::{TcpListener, TcpStream};
use kinetio::sync::{CancellationToken, Notify, Semaphore};
use kinetio::time::sleep;
use kinetio::{spawn, JoinSet};

#[test]
fn semaphore_limits_and_is_fifo() {
    kinetio::block_on(async {
        let sem = Semaphore::new(2);
        let running = Rc::new(Cell::new(0usize));
        let peak = Rc::new(Cell::new(0usize));
        let order = Rc::new(RefCell::new(Vec::new()));
        let mut set = JoinSet::new();
        for i in 0..8 {
            let (sem, running, peak, order) =
                (sem.clone(), running.clone(), peak.clone(), order.clone());
            set.spawn(async move {
                let _p = sem.acquire().await.unwrap();
                order.borrow_mut().push(i);
                running.set(running.get() + 1);
                peak.set(peak.get().max(running.get()));
                sleep(Duration::from_millis(2)).await;
                running.set(running.get() - 1);
            });
        }
        set.join_all().await;
        assert_eq!(peak.get(), 2);
        assert_eq!(*order.borrow(), (0..8).collect::<Vec<_>>());
        assert_eq!(sem.available_permits(), 2);
    });
}

#[test]
fn semaphore_many_try_and_close() {
    kinetio::block_on(async {
        let sem = Semaphore::new(3);
        let a = sem.try_acquire_many(2).unwrap();
        assert!(sem.try_acquire_many(2).is_none());
        let s2 = sem.clone();
        let big = spawn(async move { s2.acquire_many(3).await.map(|p| p.count()) });
        sleep(Duration::from_millis(1)).await;
        // A waiter is queued, so try_acquire must not jump the queue.
        assert!(sem.try_acquire().is_none());
        drop(a);
        assert_eq!(big.await.unwrap(), Ok(3));

        // A dropped (cancelled) waiter gives its place up.
        let hold = sem.try_acquire_many(3).unwrap();
        let s3 = sem.clone();
        let w = spawn(async move { s3.acquire().await.is_ok() });
        sleep(Duration::from_millis(1)).await;
        w.abort();
        let _ = w.await;
        drop(hold);
        assert_eq!(sem.available_permits(), 3);

        sem.close();
        assert!(sem.acquire().await.is_err());
    });
}

#[test]
fn notify_one_stores_a_permit_and_notify_waiters_wakes_all() {
    kinetio::block_on(async {
        let n = Notify::new();
        n.notify_one();
        n.notified().await; // permit consumed, no wait

        let woke = Rc::new(Cell::new(0));
        let mut set = JoinSet::new();
        for _ in 0..3 {
            let (n, woke) = (n.clone(), woke.clone());
            set.spawn(async move {
                n.notified().await;
                woke.set(woke.get() + 1);
            });
        }
        sleep(Duration::from_millis(2)).await;
        n.notify_waiters();
        set.join_all().await;
        assert_eq!(woke.get(), 3);
    });
}

#[test]
fn cancellation_reaches_children_only() {
    kinetio::block_on(async {
        let parent = CancellationToken::new();
        let child = parent.child_token();
        let grandchild = child.child_token();
        let sibling = parent.child_token();

        child.cancel();
        assert!(child.is_cancelled() && grandchild.is_cancelled());
        assert!(!parent.is_cancelled() && !sibling.is_cancelled());

        let s = sibling.clone();
        let waiter = spawn(async move { s.cancelled().await });
        sleep(Duration::from_millis(1)).await;
        drop(parent.clone().drop_guard());
        waiter.await.unwrap();
        assert!(sibling.is_cancelled());
    });
}

#[test]
fn join_and_select_macros() {
    kinetio::block_on(async {
        let (a, b, c) = kinetio::join!(
            async {
                sleep(Duration::from_millis(3)).await;
                1
            },
            async { "two" },
            async {
                sleep(Duration::from_millis(1)).await;
                3u8
            },
        );
        assert_eq!((a, b, c), (1, "two", 3));

        let token = CancellationToken::new();
        let r = kinetio::select! {
            _c = token.cancelled() => "cancelled",
            v = async { sleep(Duration::from_millis(2)).await; 5 } => if v == 5 { "value" } else { "?" },
            _t = sleep(Duration::from_secs(5)) => "timeout",
        };
        assert_eq!(r, "value");

        token.cancel();
        let r = kinetio::select! {
            _c = token.cancelled() => 1,
            _v = async { 2 } => 2,
        };
        assert_eq!(r, 1, "first ready branch wins");
    });
}

#[test]
fn join_set_collects_in_completion_order_and_aborts_on_drop() {
    kinetio::block_on(async {
        // Each task finishes only when told to, so a core that stalls cannot
        // make two of them ready at once.
        let gates: Vec<_> = (0..3).map(|_| Rc::new(Notify::new())).collect();
        let mut set = JoinSet::new();
        for (i, gate) in gates.iter().cloned().enumerate() {
            set.spawn(async move {
                gate.notified().await;
                i
            });
        }
        for i in [1, 2, 0] {
            gates[i].notify_one();
            assert_eq!(set.join_next().await.unwrap().unwrap(), i);
        }
        assert!(set.join_next().await.is_none());

        let flag = Rc::new(Cell::new(false));
        let mut set = JoinSet::new();
        let f = flag.clone();
        set.spawn(async move {
            sleep(Duration::from_millis(20)).await;
            f.set(true);
        });
        drop(set);
        sleep(Duration::from_millis(40)).await;
        assert!(!flag.get(), "dropping the set aborts its tasks");
    });
}

#[test]
fn buf_stream_reads_lines_and_batches_writes() {
    kinetio::block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = spawn(async move {
            let (s, _) = listener.accept().await.unwrap();
            let mut s = BufStream::new(PollStream::new(s));
            s.write_all(b"220 hello\r\n250-one\r\n250 two\r\n")
                .await
                .unwrap();
            s.flush().await.unwrap();
            let mut line = Vec::new();
            s.read_line(&mut line, 1000).await.unwrap();
            assert_eq!(line, b"QUIT\r\n");
            // A line longer than the limit is refused.
            s.write_all(&[b'x'; 200]).await.unwrap();
            s.write_all(b"\r\n").await.unwrap();
            s.shutdown().await.unwrap();
        });
        let c = TcpStream::connect(addr).await.unwrap();
        let mut c = BufStream::with_capacity(64, PollStream::new(c));
        let mut lines = Vec::new();
        for _ in 0..3 {
            let mut l = Vec::new();
            c.read_line(&mut l, 1000).await.unwrap();
            lines.push(String::from_utf8(l).unwrap());
        }
        assert_eq!(lines, ["220 hello\r\n", "250-one\r\n", "250 two\r\n"]);
        c.write_all(b"QUIT\r\n").await.unwrap();
        c.flush().await.unwrap();
        let mut l = Vec::new();
        let e = c.read_line(&mut l, 100).await.unwrap_err();
        assert_eq!(e.kind(), std::io::ErrorKind::InvalidData);
        server.await.unwrap();
    });
}

/// Fails if `work` takes more than `limit`: for work whose cost must grow
/// with the number of items, not with its square. The limits are many times
/// what the linear version needs in a debug build on a slow machine.
fn quick(what: &str, limit: Duration, work: impl Future<Output = ()>) {
    let start = std::time::Instant::now();
    kinetio::block_on(work);
    let took = start.elapsed();
    assert!(took < limit, "{what} took {took:?}");
}

#[test]
fn a_large_join_set_costs_its_size_not_its_square() {
    quick("collecting 50000 tasks", Duration::from_secs(5), async {
        const N: usize = times(50_000);
        let gate = Notify::new();
        let mut set = JoinSet::new();
        for i in 0..N {
            let gate = gate.clone();
            set.spawn(async move {
                gate.notified().await;
                i
            });
        }
        kinetio::yield_now().await;
        // One finishes at a time, the oldest first.
        let mut sum = 0;
        for _ in 0..N {
            gate.notify_one();
            sum += set.join_next().await.unwrap().unwrap();
        }
        assert_eq!(sum, N * (N - 1) / 2);
        assert!(set.join_next().await.is_none());
    });
}

/// A runtime with two cores: `test` runs on core 0, and core 1 is there for
/// `spawn_on`.
fn with_a_second_core<Fut: Future<Output = ()>>(test: impl Fn() -> Fut + Send + Sync + 'static) {
    kinetio::Builder::new()
        .workers(2)
        .pin_cores(false)
        .run(move |core| {
            let test = (core == 0).then(&test);
            async move {
                if let Some(test) = test {
                    test.await;
                }
            }
        })
        .unwrap();
}

#[test]
fn a_large_join_set_of_another_core_is_cheap() {
    let start = std::time::Instant::now();
    with_a_second_core(|| async {
        const N: usize = times(50_000);
        let mut set = JoinSet::new();
        let mut gates = Vec::new();
        for i in 0..N {
            let (open, gate) = kinetio::sync::oneshot::channel::<()>();
            gates.push(open);
            set.push(kinetio::spawn_on(1, move || async move {
                gate.await.unwrap();
                i
            }));
        }
        // One finishes at a time.
        let mut sum = 0;
        for open in gates {
            open.send(()).unwrap();
            sum += set.join_next().await.unwrap().unwrap();
        }
        assert_eq!(sum, N * (N - 1) / 2);
        assert!(set.join_next().await.is_none());
    });
    let took = start.elapsed();
    // Looking at every task each time took 30 s on a fast machine. This takes
    // 0.1 s there, but the cores have to wait for each other 50,000 times.
    assert!(took < Duration::from_secs(20), "collecting took {took:?}");
}

#[test]
fn a_set_takes_tasks_from_everywhere() {
    with_a_second_core(|| async {
        let mut set = JoinSet::new();
        // Again and again: the set uses its places anew.
        for round in 0..times(200) {
            set.spawn(async { 1 });
            set.push(kinetio::spawn_on(1, || async { 10 }));
            set.push(kinetio::spawn_on(0, || async { 100 }));
            set.push(kinetio::spawn_balanced(|| async { 1000 }));
            // There is no such core.
            set.push(kinetio::spawn_on(7, || async { 0 }));
            let finished = spawn(async { 10_000 });
            kinetio::yield_now().await;
            assert!(finished.is_finished());
            set.push(finished);
            // Somebody looked at this one before the set got it.
            let gate = Notify::new();
            let mut watched = spawn({
                let gate = gate.clone();
                async move {
                    gate.notified().await;
                    100_000
                }
            });
            assert!(poll_once(&mut watched).await.is_pending());
            set.push(watched);
            gate.notify_one();

            assert_eq!(set.len(), 7);
            let (mut sum, mut rejected) = (0, 0);
            for left in (0..7).rev() {
                match set.join_next().await.unwrap() {
                    Ok(n) => sum += n,
                    Err(kinetio::JoinError::Rejected(_)) => rejected += 1,
                    Err(e) => panic!("{e}"),
                }
                assert_eq!(set.len(), left);
            }
            assert_eq!((sum, rejected), (111_111, 1), "in round {round}");
            assert!(set.is_empty());
            assert!(set.join_next().await.is_none());
        }
    });
}

#[test]
fn aborting_a_set_reaches_every_task() {
    with_a_second_core(|| async {
        let mut set = JoinSet::<()>::new();
        for _ in 0..10 {
            set.spawn(std::future::pending());
            set.push(kinetio::spawn_on(1, std::future::pending));
        }
        set.spawn(async {});
        sleep(Duration::from_millis(5)).await;
        set.abort_all();
        let (mut finished, mut cancelled) = (0, 0);
        while let Some(r) = set.join_next().await {
            match r {
                Ok(()) => finished += 1,
                Err(e) => {
                    assert!(e.is_cancelled());
                    cancelled += 1;
                }
            }
        }
        assert_eq!((finished, cancelled), (1, 20));
    });
}

#[test]
fn a_dropped_set_stops_its_tasks_and_drops_their_outputs() {
    /// Counts how many are alive, on whatever core.
    struct Alive(std::sync::Arc<std::sync::atomic::AtomicIsize>);
    impl Alive {
        fn new(count: &std::sync::Arc<std::sync::atomic::AtomicIsize>) -> Alive {
            count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Alive(count.clone())
        }
    }
    impl Drop for Alive {
        fn drop(&mut self) {
            self.0.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
        }
    }
    with_a_second_core(|| async {
        let count = std::sync::Arc::new(std::sync::atomic::AtomicIsize::new(0));
        let mut set = JoinSet::new();
        for _ in 0..10 {
            let (output, held) = (Alive::new(&count), Alive::new(&count));
            // Done before the set goes: its output waits in the task.
            set.spawn(async move { Some(output) });
            // Not done.
            set.spawn(async move {
                std::future::pending::<()>().await;
                Some(held)
            });
            let (output, held) = (Alive::new(&count), Alive::new(&count));
            set.push(kinetio::spawn_on(1, move || async move { Some(output) }));
            set.push(kinetio::spawn_on(1, move || async move {
                std::future::pending::<()>().await;
                Some(held)
            }));
        }
        sleep(Duration::from_millis(5)).await;
        let alive = || count.load(std::sync::atomic::Ordering::SeqCst);
        assert_eq!(alive(), 40);
        drop(set);
        let start = std::time::Instant::now();
        while alive() != 0 {
            assert!(start.elapsed() < Duration::from_secs(5), "{} left", alive());
            sleep(Duration::from_millis(1)).await;
        }
    });
}

/// Tasks of a set may finish while nobody waits, and the set may move.
#[test]
fn a_set_may_move_between_waits() {
    kinetio::block_on(async {
        let mut set = JoinSet::new();
        for i in 0..100 {
            set.spawn(async move { i });
        }
        assert!(poll_once(&mut Box::pin(set.join_next())).await.is_pending());
        let mut moved = Box::new(set);
        kinetio::yield_now().await;
        // In the order in which they finished.
        for i in 0..100 {
            assert_eq!(moved.join_next().await.unwrap().unwrap(), i);
        }
        // Somebody else waits for the rest.
        moved.spawn(async {
            sleep(Duration::from_millis(1)).await;
            100
        });
        assert!(poll_once(&mut Box::pin(moved.join_next()))
            .await
            .is_pending());
        let last = spawn(async move { moved.join_next().await.unwrap().unwrap() });
        assert_eq!(last.await.unwrap(), 100);
    });
}

/// The waker in a task belongs to somebody else, whose memory it keeps.
#[test]
fn a_dropped_handle_leaves_no_waker_behind() {
    struct Nobody;
    impl std::task::Wake for Nobody {
        fn wake(self: std::sync::Arc<Self>) {}
    }
    kinetio::block_on(async {
        let nobody = std::sync::Arc::new(Nobody);
        let mut handle = spawn(std::future::pending::<()>());
        let waker = nobody.clone().into();
        let mut cx = std::task::Context::from_waker(&waker);
        assert!(std::pin::Pin::new(&mut handle).poll(&mut cx).is_pending());
        drop(waker);
        assert_eq!(std::sync::Arc::strong_count(&nobody), 2);
        drop(handle);
        assert_eq!(std::sync::Arc::strong_count(&nobody), 1);
    });
}

#[test]
fn giving_up_on_a_crowded_semaphore_is_cheap() {
    quick("dropping 50000 waiters", Duration::from_secs(5), async {
        let sem = Semaphore::new(0);
        let mut waiters: Vec<_> = (0..times(50_000))
            .map(|_| Box::pin(sem.acquire()))
            .collect();
        std::future::poll_fn(|cx| {
            for w in &mut waiters {
                assert!(w.as_mut().poll(cx).is_pending());
            }
            std::task::Poll::Ready(())
        })
        .await;
        // Newest first, which is the far end of the queue.
        while waiters.pop().is_some() {}
        sem.add_permits(1);
        drop(sem.acquire().await.unwrap());
    });
}

#[test]
fn many_tasks_can_watch_one_token() {
    quick(
        "50000 watchers and children",
        Duration::from_secs(5),
        async {
            const N: usize = times(50_000);
            let shutdown = CancellationToken::new();
            let children: Vec<_> = (0..N).map(|_| shutdown.child_token()).collect();
            let mut watchers = Vec::new();
            for child in &children {
                let (own, all) = (child.clone(), shutdown.clone());
                watchers.push(spawn(async move {
                    own.cancelled().await;
                    all.cancelled().await;
                }));
            }
            kinetio::yield_now().await;
            shutdown.cancel();
            for w in watchers {
                w.await.unwrap();
            }
        },
    );
}

/// Each token is the child of the one before. Neither cancelling the first
/// nor dropping the last, which keeps all others, may use stack for each.
#[test]
fn a_long_chain_of_tokens_can_be_cancelled() {
    kinetio::block_on(async {
        let first = CancellationToken::new();
        let mut chain = vec![first.clone()];
        for i in 0..times(200_000) {
            let next = chain[i].child_token();
            chain.push(next);
        }
        first.cancel();
        assert!(chain.last().unwrap().is_cancelled());
        drop(first);
        drop(chain);

        let first = CancellationToken::new();
        let mut last = first.child_token();
        for _ in 0..times(200_000) {
            last = last.child_token();
        }
        drop(last);
        first.cancel();
    });
}

/// A token wakes every waiter exactly as long as it waits: one that went
/// away is forgotten, and one that moved to another task wakes that task.
#[test]
fn a_token_wakes_the_task_that_waits_now() {
    kinetio::block_on(async {
        let token = CancellationToken::new();
        let mut moved = Box::pin({
            let token = token.clone();
            async move { token.cancelled().await }
        });
        // Polled here first, then handed to another task.
        std::future::poll_fn(|cx| {
            assert!(moved.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        let waiter = spawn(moved);
        kinetio::yield_now().await;
        token.cancel();
        let r = kinetio::time::timeout(Duration::from_secs(2), waiter).await;
        assert!(r.is_ok(), "the task that waited last was not woken");
    });
}

/// Polls `f` once, for a waiter that then goes on in other ways.
async fn poll_once<F: Future + Unpin>(f: &mut F) -> std::task::Poll<F::Output> {
    std::future::poll_fn(|cx| std::task::Poll::Ready(std::pin::Pin::new(&mut *f).poll(cx))).await
}

#[test]
fn a_permit_granted_before_the_close_is_not_lost() {
    kinetio::block_on(async {
        let sem = Semaphore::new(3);
        for taken in [false, true] {
            let sem = if taken {
                Semaphore::new(3)
            } else {
                sem.clone()
            };
            let held = sem.try_acquire_many(3).unwrap();
            let mut waiting = sem.acquire_many(2);
            assert!(poll_once(&mut waiting).await.is_pending());
            // Grants the waiter its two, which it does not see before the close.
            drop(held);
            assert_eq!(sem.available_permits(), 1);
            sem.close();
            if taken {
                assert!(waiting.await.is_err());
            } else {
                drop(waiting);
            }
            assert_eq!(sem.available_permits(), 3, "taken: {taken}");
        }
    });
}

#[test]
fn notify_waiters_leaves_no_permit_behind() {
    kinetio::block_on(async {
        let n = Notify::new();
        let mut gone = n.notified();
        assert!(poll_once(&mut gone).await.is_pending());
        n.notify_waiters();
        // It gives up before it learns that it was woken. That was for it
        // alone, so there is nothing to pass on.
        drop(gone);
        assert!(poll_once(&mut n.notified()).await.is_pending());

        // One notification for one waiter does go on to the next.
        let mut gone = n.notified();
        let mut next = n.notified();
        assert!(poll_once(&mut gone).await.is_pending());
        assert!(poll_once(&mut next).await.is_pending());
        n.notify_one();
        drop(gone);
        assert!(poll_once(&mut next).await.is_ready());
    });
}

/// A token made from a token made from a token, where only the outer two are
/// kept: as when a function makes its own token and hands children of it out.
#[test]
fn cancelling_reaches_past_a_token_that_is_gone() {
    kinetio::block_on(async {
        let first = CancellationToken::new();
        let third = first.child_token().child_token().child_token();
        let watcher = {
            let third = third.clone();
            spawn(async move { third.cancelled().await })
        };
        kinetio::yield_now().await;
        first.cancel();
        assert!(third.is_cancelled());
        let r = kinetio::time::timeout(Duration::from_secs(2), watcher).await;
        assert!(r.is_ok(), "nobody told the watcher");
        // A token that is cancelled already makes cancelled ones.
        assert!(third.child_token().child_token().is_cancelled());
    });
}

/// A waker may do anything, such as run the task it is for at once. That
/// task may use whatever woke it.
#[test]
fn a_waker_may_use_what_woke_it() {
    use std::task::{Context, RawWaker, RawWakerVTable, Waker};
    type Action = Box<dyn FnMut()>;
    thread_local! {
        static ACTION: RefCell<Option<Action>> = const { RefCell::new(None) };
        static RUNS: Cell<usize> = const { Cell::new(0) };
    }
    fn act() {
        let action = ACTION.with(|a| a.borrow_mut().take());
        if let Some(mut act) = action {
            RUNS.set(RUNS.get() + 1);
            act();
            ACTION.with(|a| *a.borrow_mut() = Some(act));
        }
    }
    static ACTING: RawWakerVTable = RawWakerVTable::new(
        |_| RawWaker::new(std::ptr::null(), &ACTING),
        |_| act(),
        |_| act(),
        |_| act(),
    );
    // SAFETY: the functions do not use the pointer. They keep to this thread,
    // as everything in this test does.
    let waker = unsafe { Waker::from_raw(RawWaker::new(std::ptr::null(), &ACTING)) };
    let poll = |f: std::pin::Pin<&mut dyn Future<Output = ()>>| {
        assert!(f.poll(&mut Context::from_waker(&waker)).is_pending());
    };
    let runs = |action: Action, event: &dyn Fn()| {
        ACTION.with(|a| *a.borrow_mut() = Some(action));
        let before = RUNS.get();
        event();
        assert!(RUNS.get() > before, "the waker did not run");
        ACTION.with(|a| a.borrow_mut().take());
    };

    let sem = Semaphore::new(0);
    let mut waiting = Box::pin(async { drop(sem.acquire().await) });
    poll(waiting.as_mut());
    let other = sem.clone();
    runs(
        Box::new(move || {
            assert!(other.try_acquire().is_none());
            let mut more = Box::pin(other.acquire());
            assert!(more
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending());
        }),
        &|| sem.add_permits(1),
    );

    let notify = Notify::new();
    let mut waiting = Box::pin(notify.notified());
    poll(waiting.as_mut());
    let other = notify.clone();
    runs(
        Box::new(move || {
            let mut more = Box::pin(other.notified());
            assert!(more
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending());
            other.notify_waiters();
        }),
        &|| notify.notify_waiters(),
    );

    let token = CancellationToken::new();
    let child = token.child_token();
    let mut waiting = Box::pin(async {
        token.cancelled().await;
        child.cancelled().await;
    });
    poll(waiting.as_mut());
    let (other, below) = (token.clone(), child.clone());
    runs(
        Box::new(move || {
            assert!(other.is_cancelled() && below.is_cancelled());
            assert!(other.child_token().is_cancelled());
            other.cancel();
            let mut more = Box::pin(other.cancelled());
            assert!(more
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_ready());
        }),
        &|| token.cancel(),
    );
}

#[test]
fn a_set_does_not_wait_for_a_handle_that_was_awaited_already() {
    kinetio::block_on(async {
        let mut set = JoinSet::new();
        let mut done = spawn(async { 1 });
        assert_eq!((&mut done).await.unwrap(), 1);
        set.push(done);
        set.spawn(async { 2 });
        let all = async {
            let mut sum = 0;
            while let Some(r) = set.join_next().await {
                sum += r.unwrap();
            }
            sum
        };
        let r = kinetio::time::timeout(Duration::from_secs(2), all).await;
        assert_eq!(r.expect("the set waits for ever"), 2);
    });
}
