//! The threads that `spawn_blocking` starts. They belong to the whole
//! process, so this is the only test here.

use std::collections::HashSet;
use std::sync::mpsc;
use std::time::Duration;

use kinetio::{spawn_blocking, Runtime};

#[test]
#[cfg_attr(miri, ignore = "threads leave at once there")]
fn a_thread_that_is_done_takes_the_next_call() {
    let here = || std::thread::current().id();
    Runtime::new().unwrap().block_on(async {
        // One call after another. Whoever gets a result finds the thread that
        // made it free again.
        let mut threads = HashSet::new();
        for _ in 0..5000 {
            threads.insert(spawn_blocking(here).await);
        }
        assert_eq!(threads.len(), 1);

        // A thread that still drops a result nobody wants is not free. This
        // one waits for the next call.
        struct Waits(mpsc::Receiver<()>);
        impl Drop for Waits {
            fn drop(&mut self) {
                let _ = self.0.recv_timeout(Duration::from_secs(5));
            }
        }
        for _ in 0..500 {
            let (tell, told) = mpsc::channel();
            let (start, started) = mpsc::channel::<()>();
            let unwanted = spawn_blocking(move || {
                started.recv().unwrap();
                Waits(told)
            });
            drop(unwanted);
            start.send(()).unwrap();
            let in_time = spawn_blocking(move || tell.send(()).is_ok()).await;
            assert!(in_time, "the next call had to wait");
        }
    });
}
