//! Signals end to end. Its own harness-less binary: signals must be blocked
//! before any other thread starts, which the default test harness does not
//! allow.

#[cfg(unix)]
fn main() {
    use kinetio::signal::{self, Signal, Signals};
    use kinetio::{Builder, DriverKind};

    signal::block(&[Signal::User1, Signal::User2, Signal::Hangup]).unwrap();
    // Fail with a message rather than hang until the CI job times out.
    std::thread::spawn(|| {
        std::thread::sleep(std::time::Duration::from_secs(60));
        eprintln!("signal test still running after 60 s: a wait never woke");
        std::process::exit(1);
    });
    fn send(name: &str) {
        let pid = std::process::id().to_string();
        let ok = std::process::Command::new("kill")
            .args([format!("-{name}").as_str(), pid.as_str()])
            .status()
            .unwrap()
            .success();
        assert!(ok, "kill -{name} failed");
    }

    #[cfg(target_os = "linux")]
    let kinds = [DriverKind::Auto, DriverKind::Epoll];
    #[cfg(not(target_os = "linux"))]
    let kinds = [DriverKind::Auto];
    for kind in kinds {
        let rt = Builder::new().driver(kind).build().unwrap();
        rt.block_on(async {
            let mut sigs = Signals::new(&[Signal::User1, Signal::User2]).unwrap();
            // Delivered while nobody waits: kept.
            send("USR1");
            assert_eq!(sigs.recv().await.unwrap(), Signal::User1);
            // Delivered while waiting, from another task.
            let sender = kinetio::spawn(async move {
                kinetio::time::sleep(std::time::Duration::from_millis(20)).await;
                send("USR2");
            });
            assert_eq!(sigs.recv().await.unwrap(), Signal::User2);
            sender.await.unwrap();
            // The next wait is no different, and does nothing until then.
            let before = kinetio::stats().completions;
            let sender = kinetio::spawn(async move {
                kinetio::time::sleep(std::time::Duration::from_millis(20)).await;
                send("USR1");
            });
            assert_eq!(sigs.recv().await.unwrap(), Signal::User1);
            sender.await.unwrap();
            let done = kinetio::stats().completions - before;
            assert!(done < 10, "{done} completions for one signal");
            // A blocked signal nobody watches does not end the process.
            send("HUP");
            kinetio::time::sleep(std::time::Duration::from_millis(20)).await;
            // Dropping a waiting `Signals` cancels cleanly.
            let mut s2 = Signals::new(&[Signal::User1]).unwrap();
            let w = kinetio::time::timeout(std::time::Duration::from_millis(10), s2.recv()).await;
            assert!(w.is_err(), "nothing was sent");
            drop(s2);
        });
        println!("signals ok on {}", rt.stats().driver);
    }
    assert_eq!(
        Signal::from_number(Signal::Terminate.number()),
        Some(Signal::Terminate)
    );
    assert_eq!(Signal::from_number(0), None);
    assert!(signal::block(&[]).is_ok());
}

#[cfg(not(unix))]
fn main() {}
