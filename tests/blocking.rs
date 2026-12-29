//! The threads that `spawn_blocking` starts. They belong to the whole
//! process, so only one test here uses them in this one.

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

/// The limit for threads or for memory may be reached.
#[test]
#[cfg(target_os = "linux")]
#[cfg_attr(miri, ignore = "starts a process")]
fn calls_run_even_if_no_thread_can_be_started() {
    const NAME: &str = "calls_run_even_if_no_thread_can_be_started";
    if std::env::var_os("RUST_MIN_STACK").is_none() {
        // In a process where no thread gets the stack it asks for.
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", NAME, "--test-threads=1"])
            .env("RUST_MIN_STACK", (1u64 << 60).to_string())
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        return;
    }
    assert!(std::thread::Builder::new().spawn(|| ()).is_err());
    Runtime::new().unwrap().block_on(async {
        let here = std::thread::current().id();
        let call = spawn_blocking(move || {
            assert_eq!(std::thread::current().id(), here);
            spawn_blocking(|| 1)
        });
        assert_eq!(call.await.await, 1);
    });
}
