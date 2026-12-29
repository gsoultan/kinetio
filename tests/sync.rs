mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use common::times;
use kinetio::sync::{mpsc, oneshot};
use kinetio::{spawn, Builder};

struct Counted(Arc<AtomicUsize>);
impl Drop for Counted {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn oneshot_delivers() {
    kinetio::block_on(async {
        let (tx, rx) = oneshot::channel();
        spawn(async move {
            kinetio::time::sleep(Duration::from_millis(2)).await;
            tx.send(String::from("hi")).unwrap();
        });
        assert_eq!(rx.await.unwrap(), "hi");
    });
}

#[test]
fn oneshot_sender_dropped() {
    kinetio::block_on(async {
        let (tx, rx) = oneshot::channel::<u32>();
        spawn(async move { drop(tx) });
        assert_eq!(rx.await, Err(oneshot::RecvError));
    });
}

#[test]
fn oneshot_receiver_dropped_returns_value() {
    let (tx, rx) = oneshot::channel::<u32>();
    assert!(!tx.is_closed());
    drop(rx);
    assert!(tx.is_closed());
    assert_eq!(tx.send(5), Err(5));
}

#[test]
fn oneshot_unread_value_is_dropped() {
    let n = Arc::new(AtomicUsize::new(0));
    let (tx, rx) = oneshot::channel();
    assert!(tx.send(Counted(n.clone())).is_ok());
    assert_eq!(n.load(Ordering::SeqCst), 0);
    drop(rx);
    assert_eq!(n.load(Ordering::SeqCst), 1);
}

#[test]
fn oneshot_across_threads() {
    for _ in 0..times(1000) {
        let (tx, rx) = oneshot::channel();
        let t = std::thread::spawn(move || tx.send(7u64).unwrap());
        assert_eq!(kinetio::block_on(rx), Ok(7));
        t.join().unwrap();
    }
}

#[test]
fn mpsc_in_order_and_ends() {
    const N: usize = times(1_000);
    kinetio::block_on(async {
        let (tx, mut rx) = mpsc::channel(4);
        spawn(async move {
            for i in 0..N {
                tx.send(i).await.unwrap();
            }
        });
        let mut next = 0;
        while let Some(v) = rx.recv().await {
            assert_eq!(v, next);
            next += 1;
        }
        assert_eq!(next, N);
    });
}

#[test]
fn mpsc_try_send_full_and_closed() {
    let (tx, mut rx) = mpsc::channel(2);
    assert_eq!(tx.capacity(), 2);
    tx.try_send(1).unwrap();
    tx.try_send(2).unwrap();
    assert_eq!(tx.try_send(3), Err(mpsc::TrySendError::Full(3)));
    assert_eq!(rx.try_recv(), Ok(Some(1)));
    tx.try_send(3).unwrap();
    rx.close();
    assert_eq!(tx.try_send(4), Err(mpsc::TrySendError::Closed(4)));
    assert_eq!(rx.try_recv(), Ok(Some(2)));
    assert_eq!(rx.try_recv(), Ok(Some(3)));
    drop(tx);
    assert_eq!(rx.try_recv(), Err(()));
}

#[test]
fn mpsc_many_producers_across_cores() {
    const PER: u64 = times(50_000) as u64;
    let (tx, rx) = mpsc::channel::<u64>(64);
    let rx = std::sync::Mutex::new(Some(rx));
    let senders = std::sync::Mutex::new(vec![tx.clone(), tx.clone(), tx]);
    let out = Builder::new()
        .workers(4)
        .run(|i| {
            let rx = if i == 0 {
                rx.lock().unwrap().take()
            } else {
                None
            };
            let tx = if i == 0 {
                None
            } else {
                senders.lock().unwrap().pop()
            };
            async move {
                if let Some(mut rx) = rx {
                    let (mut n, mut sum) = (0u64, 0u64);
                    while let Some(v) = rx.recv().await {
                        n += 1;
                        sum += v;
                    }
                    return (n, sum);
                }
                let tx = tx.unwrap();
                for v in 0..PER {
                    tx.send(v).await.unwrap();
                }
                (0, 0)
            }
        })
        .unwrap();
    assert_eq!(out[0].0, 3 * PER);
    assert_eq!(out[0].1, 3 * (PER * (PER - 1) / 2));
}

#[test]
fn mpsc_dropping_receiver_drops_values_and_frees_senders() {
    let n = Arc::new(AtomicUsize::new(0));
    kinetio::block_on(async {
        let (tx, rx) = mpsc::channel(2);
        assert!(tx.try_send(Counted(n.clone())).is_ok());
        assert!(tx.try_send(Counted(n.clone())).is_ok());
        let tx2 = tx.clone();
        let n2 = n.clone();
        let blocked = spawn(async move { tx2.send(Counted(n2)).await.is_err() });
        kinetio::yield_now().await;
        drop(rx);
        assert!(blocked.await.unwrap());
        assert!(tx.is_closed());
    });
    assert_eq!(n.load(Ordering::SeqCst), 3);
}

/// A tiny ring keeps both sides waiting on each other all the time, which
/// exercises the receiver's waiting bit and the senders' wait queue.
#[test]
fn mpsc_tiny_ring_stress_across_cores() {
    const PER: u64 = times(50_000) as u64;
    for cap in [1usize, 2, 8] {
        let (tx, rx) = kinetio::sync::mpsc::channel::<u64>(cap);
        // One sender per producing core; the original is dropped here.
        let senders: Vec<_> = (0..3)
            .map(|_| std::sync::Mutex::new(Some(tx.clone())))
            .collect();
        drop(tx);
        let rx = std::sync::Mutex::new(Some(rx));
        let out = kinetio::Builder::new()
            .workers(4)
            .run(|core| {
                let rx = if core == 0 {
                    rx.lock().unwrap().take()
                } else {
                    None
                };
                let tx = if core > 0 {
                    senders[core - 1].lock().unwrap().take()
                } else {
                    None
                };
                async move {
                    if let Some(mut rx) = rx {
                        let (mut n, mut sum) = (0u64, 0u64);
                        while let Some(v) = rx.recv().await {
                            n += 1;
                            sum += v;
                        }
                        (n, sum)
                    } else {
                        let tx = tx.unwrap();
                        for i in 0..PER {
                            tx.send(i).await.unwrap();
                        }
                        (0, 0)
                    }
                }
            })
            .unwrap();
        let (n, sum) = out[0];
        assert_eq!(n, 3 * PER, "capacity {cap}");
        assert_eq!(sum, 3 * (PER * (PER - 1) / 2));
    }
}

#[test]
fn mpsc_repolled_sender_does_not_starve_others() {
    // A sender future polled again while still waiting must not queue a
    // second wake-up for itself, or the receiver's wakes can all go to it
    // and a real waiter never hears about the room.
    use std::future::Future;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::task::{Context, Poll, Wake, Waker};

    struct Count(AtomicUsize);
    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    let (tx, mut rx) = kinetio::sync::mpsc::channel::<u32>(2);
    tx.try_send(1).unwrap();
    tx.try_send(2).unwrap();

    let a_wakes = Arc::new(Count(AtomicUsize::new(0)));
    let a_waker = Waker::from(a_wakes.clone());
    let mut a = Box::pin(tx.send(10));
    for _ in 0..3 {
        assert!(a
            .as_mut()
            .poll(&mut Context::from_waker(&a_waker))
            .is_pending());
    }

    let b_wakes = Arc::new(Count(AtomicUsize::new(0)));
    let b_waker = Waker::from(b_wakes.clone());
    let mut b = std::pin::pin!(tx.send(20));
    assert!(b
        .as_mut()
        .poll(&mut Context::from_waker(&b_waker))
        .is_pending());

    // A gives up; its place in line must go with it.
    drop(a);
    assert_eq!(rx.try_recv(), Ok(Some(1)));
    assert_eq!(b_wakes.0.load(Ordering::SeqCst), 1, "B was not woken");
    assert_eq!(
        b.as_mut().poll(&mut Context::from_waker(&b_waker)),
        Poll::Ready(Ok(()))
    );
    assert_eq!(rx.try_recv(), Ok(Some(2)));
    assert_eq!(rx.try_recv(), Ok(Some(20)));
    assert_eq!(a_wakes.0.load(Ordering::SeqCst), 0);
}

/// A value sent at the very moment the receiver goes away is either handed
/// back or dropped. Left in the ring it would live as long as the last
/// sender, and a sender that waits for a reply through it would wait
/// forever.
#[test]
fn mpsc_a_value_does_not_outlive_the_receiver() {
    let rounds = times(20_000);
    for round in 0..rounds {
        let (tx, rx) = mpsc::channel::<oneshot::Sender<()>>(4);
        let start = Arc::new(std::sync::Barrier::new(2));
        let go = start.clone();
        let receiver = std::thread::spawn(move || {
            go.wait();
            for _ in 0..round % 64 {
                std::hint::spin_loop();
            }
            drop(rx);
        });
        let (reply, mut answered) = oneshot::channel();
        start.wait();
        let _ = tx.try_send(reply);
        receiver.join().unwrap();
        // The receiver never answers, so its end of the reply must be gone.
        assert!(
            answered.try_recv().is_err(),
            "round {round}: the value is stuck in the channel"
        );
        drop(tx);
    }
}

/// After `close` no value can follow what is in the ring, so the receiver
/// is done once it is empty, whether or not senders still exist.
#[test]
fn mpsc_a_closed_channel_ends_once_drained() {
    kinetio::block_on(async {
        let (tx, mut rx) = mpsc::channel(8);
        tx.try_send(1).unwrap();
        tx.try_send(2).unwrap();
        rx.close();
        assert!(tx.try_send(3).is_err());
        assert_eq!(rx.recv().await, Some(1));
        assert_eq!(rx.recv().await, Some(2));
        let end = kinetio::time::timeout(Duration::from_secs(2), rx.recv()).await;
        assert_eq!(end, Ok(None), "waits for senders that cannot send");
        drop(tx);
    });
}

/// Serving a sender that waits must not cost more the more others wait.
#[test]
fn mpsc_a_crowd_of_waiting_senders_is_served() {
    const N: usize = times(50_000);
    let start = std::time::Instant::now();
    kinetio::block_on(async {
        let (tx, mut rx) = mpsc::channel(2);
        for i in 0..N {
            let tx = tx.clone();
            spawn(async move { tx.send(i).await.unwrap() });
        }
        drop(tx);
        kinetio::yield_now().await;
        let mut sum = 0;
        while let Some(i) = rx.recv().await {
            sum += i;
        }
        assert_eq!(sum, N * (N - 1) / 2);
    });
    let took = start.elapsed();
    assert!(took < Duration::from_secs(5), "took {took:?}");
}

/// Senders that wait are served in the order they came, also if one has to
/// try more than once because a newcomer took the room it was woken for.
#[test]
fn mpsc_a_waiting_sender_keeps_its_place() {
    use std::future::Future;
    use std::task::{Context, Waker};
    let poll = |f: std::pin::Pin<&mut mpsc::Sending<'_, u32>>| {
        f.poll(&mut Context::from_waker(Waker::noop()))
    };
    let (tx, mut rx) = mpsc::channel(2);
    tx.try_send(0).unwrap();
    tx.try_send(1).unwrap();
    let mut first = Box::pin(tx.send(10));
    let mut second = Box::pin(tx.send(11));
    assert!(poll(first.as_mut()).is_pending());
    assert!(poll(second.as_mut()).is_pending());
    // Room for one: the first is woken, but somebody else is quicker.
    assert_eq!(rx.try_recv(), Ok(Some(0)));
    tx.try_send(2).unwrap();
    assert!(poll(first.as_mut()).is_pending());
    // The next room is for the first again, not for the second.
    assert_eq!(rx.try_recv(), Ok(Some(1)));
    assert!(poll(second.as_mut()).is_pending());
    assert!(poll(first.as_mut()).is_ready());
    assert_eq!(rx.try_recv(), Ok(Some(2)));
    assert!(poll(second.as_mut()).is_ready());
    assert_eq!(rx.try_recv(), Ok(Some(10)));
    assert_eq!(rx.try_recv(), Ok(Some(11)));
}
