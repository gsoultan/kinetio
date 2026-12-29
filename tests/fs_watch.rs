//! Changes to files, end to end on each driver.

use kinetio::fs::Watcher;

#[cfg(not(target_os = "linux"))]
#[test]
fn says_so_where_files_cannot_be_watched() {
    let e = Watcher::new().unwrap_err();
    assert_eq!(e.kind(), std::io::ErrorKind::Unsupported);
}

#[cfg(target_os = "linux")]
mod linux {
    use std::cell::Cell;
    use std::ffi::OsStr;
    use std::fs::{self, OpenOptions};
    use std::future::Future;
    use std::io::{ErrorKind, Write};
    use std::path::{Path, PathBuf};
    use std::rc::Rc;
    use std::time::Duration;

    use kinetio::fs::{Changes, WatchId};
    use kinetio::time::{sleep, timeout};
    use kinetio::{Builder, DriverKind};

    use super::Watcher;

    /// A new, empty directory, removed at the end.
    struct Dir(PathBuf);

    impl Dir {
        fn new(name: &str) -> Dir {
            let name = format!("kinetio-watch-{}-{name}", std::process::id());
            let path = std::env::temp_dir().join(name);
            let _ = fs::remove_dir_all(&path);
            fs::create_dir(&path).unwrap();
            Dir(path)
        }
    }

    impl Drop for Dir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    /// Run `test` on each driver. A wait that never ends fails it.
    fn each<F: Future<Output = ()>>(name: &str, test: impl Fn(PathBuf) -> F) {
        for kind in [DriverKind::Auto, DriverKind::Epoll] {
            let dir = Dir::new(&format!("{name}-{kind:?}"));
            let rt = Builder::new().driver(kind).build().unwrap();
            rt.block_on(async {
                let limit = Duration::from_secs(20);
                assert!(timeout(limit, test(dir.0.clone())).await.is_ok(), "stuck");
            });
        }
    }

    fn append(path: &Path, text: &str) {
        let mut f = OpenOptions::new().append(true).open(path).unwrap();
        f.write_all(text.as_bytes()).unwrap();
    }

    /// The next change, copied out of the watcher.
    async fn next(w: &mut Watcher) -> (Option<WatchId>, Changes, Option<String>) {
        let c = w.next().await.unwrap();
        let name = c.name().and_then(OsStr::to_str).map(str::to_owned);
        (c.id(), c.what(), name)
    }

    #[test]
    fn a_write_wakes_who_waits_for_it() {
        each("write", |dir| async move {
            let (a, b) = (dir.join("a"), dir.join("b"));
            fs::write(&a, "").unwrap();
            fs::write(&b, "").unwrap();
            let mut w = Watcher::new().unwrap();
            let a_id = w.add(&a, Changes::MODIFIED).unwrap();
            let b_id = w.add(&b, Changes::MODIFIED).unwrap();
            assert_ne!(a_id, b_id);
            // While it waits, from another task; then with nobody waiting.
            let writer = kinetio::spawn({
                let b = b.clone();
                async move {
                    sleep(Duration::from_millis(20)).await;
                    append(&b, "x");
                }
            });
            assert_eq!(next(&mut w).await, (Some(b_id), Changes::MODIFIED, None));
            writer.await.unwrap();
            append(&a, "x");
            append(&b, "x");
            assert_eq!(next(&mut w).await, (Some(a_id), Changes::MODIFIED, None));
            assert_eq!(next(&mut w).await, (Some(b_id), Changes::MODIFIED, None));
        });
    }

    #[test]
    fn a_directory_says_which_name_is_new() {
        each("directory", |dir| async move {
            let mut w = Watcher::new().unwrap();
            let what = Changes::CREATED | Changes::MOVED_IN | Changes::MOVED_OUT;
            let id = Some(w.add(&dir, what).unwrap());
            let name = |s: &str| Some(s.to_owned());
            fs::write(dir.join("app.log"), "x").unwrap();
            assert_eq!(next(&mut w).await, (id, Changes::CREATED, name("app.log")));
            // Names of every length up to the longest, so of every padding.
            for n in 1..=255 {
                let long = "n".repeat(n);
                fs::create_dir(dir.join(&long)).unwrap();
                let what = Changes::CREATED | Changes::DIRECTORY;
                assert_eq!(next(&mut w).await, (id, what, name(&long)));
            }
            fs::rename(dir.join("app.log"), dir.join("app.log.1")).unwrap();
            assert_eq!(
                next(&mut w).await,
                (id, Changes::MOVED_OUT, name("app.log"))
            );
            assert_eq!(
                next(&mut w).await,
                (id, Changes::MOVED_IN, name("app.log.1"))
            );
        });
    }

    #[test]
    fn a_watch_goes_with_the_file_and_ends_with_it() {
        each("end", |dir| async move {
            let (path, moved) = (dir.join("f"), dir.join("g"));
            fs::write(&path, "").unwrap();
            let mut w = Watcher::new().unwrap();
            let what = Changes::MODIFIED | Changes::MOVED | Changes::GONE;
            let id = w.add(&path, what).unwrap();
            fs::rename(&path, &moved).unwrap();
            assert_eq!(next(&mut w).await, (Some(id), Changes::MOVED, None));
            append(&moved, "x");
            assert_eq!(next(&mut w).await, (Some(id), Changes::MODIFIED, None));
            // The same file by its new name is the same watch.
            assert_eq!(w.add(&moved, what).unwrap(), id);
            fs::remove_file(&moved).unwrap();
            assert_eq!(next(&mut w).await, (Some(id), Changes::GONE, None));
            assert_eq!(next(&mut w).await, (Some(id), Changes::ENDED, None));
            assert_eq!(w.remove(id).unwrap_err().kind(), ErrorKind::InvalidInput);

            // Another file at that path is another watch, until it is removed.
            fs::write(&moved, "").unwrap();
            let other = w.add(&moved, what).unwrap();
            assert_ne!(other, id);
            w.remove(other).unwrap();
            append(&moved, "x");
            assert_eq!(next(&mut w).await, (Some(other), Changes::ENDED, None));
            let more = timeout(Duration::from_millis(20), w.next()).await;
            assert!(more.is_err(), "{more:?}");
        });
    }

    #[test]
    fn a_wait_given_up_loses_nothing() {
        each("dropped", |dir| async move {
            let path = dir.join("f");
            fs::write(&path, "").unwrap();
            let mut w = Watcher::new().unwrap();
            let id = w.add(&path, Changes::MODIFIED).unwrap();
            for _ in 0..50 {
                let none = timeout(Duration::from_millis(1), w.next()).await;
                assert!(none.is_err(), "nothing was written: {none:?}");
                append(&path, "x");
                assert_eq!(next(&mut w).await, (Some(id), Changes::MODIFIED, None));
            }
            // Dropped while a wait is under way.
            let _ = timeout(Duration::from_millis(1), w.next()).await;
            drop(w);
        });
    }

    #[test]
    fn what_cannot_be_watched_is_an_error() {
        each("errors", |dir| async move {
            let mut w = Watcher::new().unwrap();
            let e = w.add(dir.join("none"), Changes::MODIFIED).unwrap_err();
            assert_eq!(e.kind(), ErrorKind::NotFound);
            for what in [Changes::default(), Changes::ENDED | Changes::MISSED] {
                let e = w.add(&dir, what).unwrap_err();
                assert_eq!(e.kind(), ErrorKind::InvalidInput, "{what:?}");
            }
            let nul = Path::new("a\0b");
            let e = w.add(nul, Changes::MODIFIED).unwrap_err();
            assert_eq!(e.kind(), ErrorKind::InvalidInput);
        });
    }

    #[test]
    fn a_burst_too_large_for_the_system_is_reported() {
        each("burst", |dir| async move {
            let paths = [dir.join("a"), dir.join("b")];
            let mut w = Watcher::new().unwrap();
            for p in &paths {
                fs::write(p, "").unwrap();
                w.add(p, Changes::MODIFIED).unwrap();
            }
            let limit = fs::read_to_string("/proc/sys/fs/inotify/max_queued_events").unwrap();
            let limit: usize = limit.trim().parse().unwrap();
            let mut files = paths.map(|p| OpenOptions::new().append(true).open(p).unwrap());
            // Alternating, or the system reports them as one.
            for _ in 0..limit / 2 + 10 {
                for f in &mut files {
                    f.write_all(b"x").unwrap();
                }
            }
            // Meanwhile another task on this core gets its turns.
            let turns = Rc::new(Cell::new(0));
            let other = kinetio::spawn({
                let turns = Rc::clone(&turns);
                async move {
                    loop {
                        turns.set(turns.get() + 1);
                        kinetio::yield_now().await;
                    }
                }
            });
            let mut seen = 0;
            loop {
                let (id, what, _) = next(&mut w).await;
                if what == Changes::MISSED {
                    assert_eq!(id, None);
                    break;
                }
                seen += 1;
            }
            assert_eq!(seen, limit);
            assert!(turns.get() >= limit / 256, "{} turns", turns.get());
            other.abort();
            // And it goes on afterwards.
            files[0].write_all(b"x").unwrap();
            assert!(next(&mut w).await.1.has(Changes::MODIFIED));
        });
    }
}
