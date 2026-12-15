use std::collections::HashSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use kinetio::{current_core, spawn_balanced, Builder};

/// Busy work that does not yield, so the core running it stays occupied.
fn spin(d: Duration) {
    let end = Instant::now() + d;
    while Instant::now() < end {
        std::hint::spin_loop();
    }
}

#[test]
fn balanced_tasks_spread_across_cores() {
    let cores = Arc::new(Mutex::new(HashSet::new()));
    let c = cores.clone();
    let out = Builder::new()
        .workers(4)
        .run(move |i| {
            let cores = c.clone();
            async move {
                if i != 0 {
                    // Stay alive long enough to take work.
                    kinetio::time::sleep(Duration::from_millis(300)).await;
                    return 0;
                }
                let handles: Vec<_> = (0..32)
                    .map(|n| {
                        let cores = cores.clone();
                        spawn_balanced(move || async move {
                            spin(Duration::from_millis(5));
                            cores.lock().unwrap().insert(current_core());
                            n
                        })
                    })
                    .collect();
                let mut sum = 0;
                for h in handles {
                    sum += h.await.unwrap();
                }
                sum
            }
        })
        .unwrap();
    assert_eq!(out[0], (0..32).sum::<usize>());
    let used = cores.lock().unwrap().len();
    assert!(used >= 2, "all balanced tasks ran on {used} core(s)");
}

#[test]
fn balanced_on_one_core_runs_locally() {
    let rt = kinetio::Runtime::new().unwrap();
    let v = rt.block_on(async { spawn_balanced(|| async { 41 + 1 }).await.unwrap() });
    assert_eq!(v, 42);
}

#[test]
fn balanced_tasks_left_at_shutdown_are_dropped() {
    struct Flag(Arc<AtomicUsize>);
    impl Drop for Flag {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let dropped = Arc::new(AtomicUsize::new(0));
    let d = dropped.clone();
    Builder::new()
        .workers(2)
        .run(move |i| {
            let d = d.clone();
            async move {
                if i == 0 {
                    for _ in 0..100 {
                        let flag = Flag(d.clone());
                        // Detached: nobody awaits these.
                        drop(spawn_balanced(move || async move {
                            let _f = flag;
                            std::future::pending::<()>().await;
                        }));
                    }
                }
            }
        })
        .unwrap();
    assert_eq!(dropped.load(Ordering::SeqCst), 100);
}

#[test]
fn balanced_task_can_hold_non_send_state() {
    let out = Builder::new()
        .workers(2)
        .run(|_| async {
            spawn_balanced(|| async {
                let rc = std::rc::Rc::new(5);
                kinetio::yield_now().await;
                *rc * 2
            })
            .await
            .unwrap()
        })
        .unwrap();
    assert_eq!(out, vec![10, 10]);
}
