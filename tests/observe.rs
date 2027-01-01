//! Hooks, per-core stats and CPU selection.
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::Arc;
use std::time::Duration;

#[test]
fn thread_hooks_run_once_per_core() {
    let started = Arc::new(AtomicUsize::new(0));
    let stopped = Arc::new(AtomicUsize::new(0));
    let parks = Arc::new(AtomicUsize::new(0));
    let unparks = Arc::new(AtomicUsize::new(0));
    let (s1, s2, p1, u1) = (
        started.clone(),
        stopped.clone(),
        parks.clone(),
        unparks.clone(),
    );
    let out = kinetio::Builder::new()
        .workers(2)
        // A core that polls until the timer is due does not sleep.
        .spin(Duration::ZERO)
        .on_thread_start(move |_| {
            s1.fetch_add(1, SeqCst);
        })
        .on_thread_stop(move |_| {
            s2.fetch_add(1, SeqCst);
        })
        .on_park(move || {
            p1.fetch_add(1, SeqCst);
        })
        .on_unpark(move || {
            u1.fetch_add(1, SeqCst);
        })
        .run(|i| async move {
            // Sleeping parks the core at least once.
            kinetio::time::sleep(Duration::from_millis(3)).await;
            i
        })
        .unwrap();
    assert_eq!(out, vec![0, 1]);
    assert_eq!(started.load(SeqCst), 2);
    assert_eq!(stopped.load(SeqCst), 2);
    assert!(parks.load(SeqCst) >= 2);
    assert_eq!(parks.load(SeqCst), unparks.load(SeqCst));
}

#[test]
fn stats_count_tasks_and_timers() {
    kinetio::block_on(async {
        let before = kinetio::stats();
        let hs: Vec<_> = (0..10).map(|i| kinetio::spawn(async move { i })).collect();
        for h in hs {
            h.await.unwrap();
        }
        let sleep = kinetio::spawn(kinetio::time::sleep(Duration::from_secs(60)));
        kinetio::yield_now().await;
        let after = kinetio::stats();
        assert_eq!(after.spawned - before.spawned, 11);
        assert_eq!(after.timers, before.timers + 1);
        assert_eq!(after.core, 0);
        sleep.abort();
    });
}

// macOS can neither pin a thread nor say which CPU it runs on.
#[cfg(not(any(target_os = "macos", target_os = "freebsd")))]
#[test]
fn cpus_picks_where_cores_run() {
    let cpus = kinetio::topology::cpus();
    let pick = vec![*cpus.last().unwrap()];
    let seen = kinetio::Builder::new()
        .cpus(pick.clone())
        .run(|_| async { kinetio::topology::current_cpu().unwrap() })
        .unwrap();
    assert_eq!(seen, pick);
}
