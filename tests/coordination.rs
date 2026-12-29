//! Core-local Semaphore, Notify, CancellationToken; join!/select!;
//! JoinSet; BufStream.

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::time::Duration;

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
