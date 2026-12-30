//! A task whose socket or channel always has more for it must not keep its
//! core from everything else, and nor may a long queue of tasks.

mod common;

use std::cell::Cell;
use std::future::Future;
use std::io::Write;
use std::pin::{pin, Pin};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::Arc;
use std::task::Poll;
use std::time::{Duration, Instant};

use kinetio::io::PollStream;
use kinetio::net::{TcpListener, TcpStream};
use kinetio::sync::mpsc;
use kinetio::time::sleep;
use kinetio::{spawn, Builder, DriverKind, Runtime};

/// Far above what a loaded test machine adds, far below the flood's length.
const LATE: Duration = Duration::from_secs(1);
const FLOOD: Duration = Duration::from_secs(4);

fn runtime(kind: DriverKind) -> Runtime {
    Builder::new().workers(1).driver(kind).build().unwrap()
}

/// Sleep 1 ms at a time next to whatever else runs, and return the longest
/// time one sleep took.
async fn longest_sleep(stop: Rc<Cell<bool>>) -> Duration {
    let start = Instant::now();
    let mut longest = Duration::ZERO;
    while start.elapsed() < Duration::from_millis(300) {
        let t = Instant::now();
        sleep(Duration::from_millis(1)).await;
        longest = longest.max(t.elapsed());
    }
    stop.set(true);
    longest
}

/// Accept one connection from a thread that sends without pause.
async fn flooded() -> TcpStream {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        let mut s = std::net::TcpStream::connect(addr).unwrap();
        let data = vec![7u8; 256 * 1024];
        let start = Instant::now();
        while start.elapsed() < FLOOD && s.write_all(&data).is_ok() {}
    });
    let (stream, _) = listener.accept().await.unwrap();
    // Let the socket fill up, so that the reader starts behind.
    sleep(Duration::from_millis(50)).await;
    stream
}

#[test]
fn a_flooded_poll_stream_lets_others_run() {
    for (kind, name) in common::drivers() {
        let longest = runtime(kind).block_on(async {
            let mut stream = PollStream::new(flooded().await);
            let stop = Rc::new(Cell::new(false));
            let stopped = stop.clone();
            let reader = spawn(async move {
                let mut buf = [0u8; 16];
                while !stopped.get() && stream.read(&mut buf).await.unwrap() > 0 {}
            });
            let longest = longest_sleep(stop).await;
            reader.await.unwrap();
            longest
        });
        assert!(longest < LATE, "{name}: a 1 ms sleep took {longest:?}");
    }
}

#[test]
fn a_flooded_tcp_stream_lets_others_run() {
    for (kind, name) in common::drivers() {
        let longest = runtime(kind).block_on(async {
            let stream = flooded().await;
            let stop = Rc::new(Cell::new(false));
            let stopped = stop.clone();
            let reader = spawn(async move {
                let mut buf = Vec::with_capacity(16);
                while !stopped.get() {
                    buf.clear();
                    let (n, b) = stream.read(buf).await;
                    assert!(n.unwrap() > 0);
                    buf = b;
                }
            });
            let longest = longest_sleep(stop).await;
            reader.await.unwrap();
            longest
        });
        assert!(longest < LATE, "{name}: a 1 ms sleep took {longest:?}");
    }
}

/// The future given to `block_on` takes turns with tasks as well.
#[test]
fn a_flooded_main_future_lets_tasks_run() {
    for (kind, name) in common::drivers() {
        let longest = runtime(kind).block_on(async {
            let mut stream = PollStream::new(flooded().await);
            let stop = Rc::new(Cell::new(false));
            let sleeper = spawn(longest_sleep(stop.clone()));
            let mut buf = [0u8; 16];
            while !stop.get() && stream.read(&mut buf).await.unwrap() > 0 {}
            sleeper.await.unwrap()
        });
        assert!(longest < LATE, "{name}: a 1 ms sleep took {longest:?}");
    }
}

#[test]
fn a_full_channel_lets_others_run() {
    let (tx, mut rx) = mpsc::channel::<u64>(1024);
    let done = Arc::new(AtomicBool::new(false));
    let finished = done.clone();
    let sender = std::thread::spawn(move || {
        let start = Instant::now();
        while start.elapsed() < FLOOD && !finished.load(Relaxed) {
            let _ = tx.try_send(1);
        }
    });
    let longest = kinetio::block_on(async move {
        let stop = Rc::new(Cell::new(false));
        let stopped = stop.clone();
        let receiver = spawn(async move {
            while !stopped.get() && rx.recv().await.is_some() {
                // Slower than the sender, so the channel never runs empty.
                let t = Instant::now();
                while t.elapsed() < Duration::from_micros(5) {}
            }
        });
        let longest = longest_sleep(stop).await;
        receiver.await.unwrap();
        longest
    });
    done.store(true, Relaxed);
    sender.join().unwrap();
    assert!(longest < LATE, "a 1 ms sleep took {longest:?}");
}

/// Nothing is lost or reordered where a task is made to wait its turn.
#[test]
fn messages_keep_their_order_across_turns() {
    kinetio::block_on(async {
        let (tx, mut rx) = mpsc::channel::<u32>(1000);
        let sender = spawn(async move {
            for i in 0..100_000 {
                tx.send(i).await.unwrap();
            }
        });
        for i in 0..100_000 {
            assert_eq!(rx.recv().await, Some(i));
        }
        assert_eq!(rx.recv().await, None);
        sender.await.unwrap();
    });
}

/// Operations that have to wait do not use up the turn: one task can wait
/// for more things at once than a turn has room for.
#[test]
fn one_task_waits_for_many_channels() {
    const N: usize = 1000;
    kinetio::block_on(async {
        let (txs, mut rxs): (Vec<_>, Vec<_>) = (0..N).map(|_| mpsc::channel::<usize>(2)).unzip();
        spawn(async move {
            // The last ones first: those the turn would never get to.
            for (i, tx) in txs.iter().enumerate().rev() {
                tx.send(i).await.unwrap();
                kinetio::yield_now().await;
            }
            std::future::pending::<()>().await;
        });
        let mut got = vec![false; N];
        let mut all = pin!(std::future::poll_fn(|cx| {
            for (i, rx) in rxs.iter_mut().enumerate() {
                if !got[i] {
                    if let Poll::Ready(v) = Pin::new(&mut *rx).get_mut().poll_recv(cx) {
                        assert_eq!(v, Some(i));
                        got[i] = true;
                    }
                }
            }
            if got.iter().all(|g| *g) {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        }));
        let r = kinetio::time::timeout(
            Duration::from_secs(20),
            std::future::poll_fn(|cx| all.as_mut().poll(cx)),
        );
        assert!(r.await.is_ok(), "some channels were never looked at");
    });
}

/// Two ends of one connection.
async fn pair() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let connect = TcpStream::connect(listener.local_addr().unwrap());
    let connect = spawn(async move { connect.await.unwrap() });
    let (accepted, _) = listener.accept().await.unwrap();
    let connected = connect.await.unwrap();
    accepted.set_nodelay(true).unwrap();
    connected.set_nodelay(true).unwrap();
    (accepted, connected)
}

/// Send one byte, or wait for one.
async fn send(s: &TcpStream) {
    s.write_all(vec![1u8]).await.0.unwrap();
}
async fn receive(s: &TcpStream) {
    assert_eq!(s.read(Vec::with_capacity(1)).await.0.unwrap(), 1);
}

/// Start `n` tasks that never stop, and count how often they run.
fn busy_tasks(n: usize) -> Rc<Cell<usize>> {
    let runs = Rc::new(Cell::new(0));
    for _ in 0..n {
        let runs = runs.clone();
        spawn(async move {
            loop {
                runs.set(runs.get() + 1);
                kinetio::yield_now().await;
            }
        });
    }
    runs
}

/// Whoever waits for I/O goes on soon after it is there, however many tasks
/// are in the queue already.
#[test]
fn an_answer_does_not_wait_for_a_long_queue() {
    const QUEUE: usize = 20_000;
    const ROUNDS: usize = 20;
    for (kind, name) in common::drivers() {
        let runs = runtime(kind).block_on(async {
            let (here, there) = pair().await;
            spawn(async move {
                for _ in 0..ROUNDS {
                    receive(&there).await;
                    send(&there).await;
                }
            });
            let runs = busy_tasks(QUEUE);
            let asking = spawn(async move {
                for _ in 0..ROUNDS {
                    send(&here).await;
                    receive(&here).await;
                }
            });
            asking.await.unwrap();
            runs.get()
        });
        // Once for the tasks that were in the queue before the first
        // question, and not again for every answer.
        let most = QUEUE + ROUNDS * QUEUE / 4;
        assert!(runs < most, "{name}: {runs} tasks ran for {ROUNDS} answers");
    }
}

/// The same for new connections: there may be many at once, and each is
/// accepted by itself.
#[test]
fn new_connections_do_not_wait_for_a_long_queue() {
    const QUEUE: usize = 20_000;
    const CONNECTIONS: usize = 50;
    for (kind, name) in common::drivers() {
        let runs = runtime(kind).block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let connect = || std::net::TcpStream::connect(addr).unwrap();
            let _connections: Vec<_> = (0..CONNECTIONS).map(|_| connect()).collect();
            let runs = busy_tasks(QUEUE);
            let accepting = spawn(async move {
                for _ in 0..CONNECTIONS {
                    listener.accept().await.unwrap();
                }
            });
            accepting.await.unwrap();
            runs.get()
        });
        let most = QUEUE + CONNECTIONS * QUEUE / 4;
        assert!(
            runs < most,
            "{name}: {runs} tasks ran for {CONNECTIONS} connections"
        );
    }
}
