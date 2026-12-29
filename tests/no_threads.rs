//! Blocking calls in a process that can't start a thread, because the limit
//! for threads or for memory is reached. Its own harness-less binary: how
//! large a stack to ask for is decided once, before the first thread starts.

#[cfg(target_os = "linux")]
fn main() {
    use std::time::Duration;

    use kinetio::{spawn_blocking, Runtime};

    // Fail with a message rather than hang until the CI job times out.
    std::thread::Builder::new()
        .stack_size(256 * 1024)
        .spawn(|| {
            std::thread::sleep(Duration::from_secs(60));
            eprintln!("still running after 60 s: a blocking call never ran");
            std::process::exit(1);
        })
        .unwrap();
    // More than there are addresses.
    std::env::set_var("RUST_MIN_STACK", (isize::MAX / 8).to_string());
    assert!(std::thread::Builder::new().spawn(|| ()).is_err());

    Runtime::new().unwrap().block_on(async {
        let here = std::thread::current().id();
        let call = spawn_blocking(move || {
            assert_eq!(std::thread::current().id(), here);
            // This one is queued while the first still runs.
            spawn_blocking(|| 1)
        });
        assert_eq!(call.await.await, 1);
    });
    println!("blocking calls ran without a thread");
}

#[cfg(not(target_os = "linux"))]
fn main() {}
