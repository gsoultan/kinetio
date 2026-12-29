//! Renaming, removing, creating and listing.

use std::collections::BTreeSet;
use std::future::Future;
use std::io::ErrorKind;
use std::path::PathBuf;

use kinetio::fs::{self, File, FileType, OpenOptions};

/// A new, empty directory, removed at the end.
struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Dir {
        let path = std::env::temp_dir().join(format!("kinetio-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir(&path).unwrap();
        Dir(path)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

async fn list(path: PathBuf) -> std::io::Result<Vec<(String, Option<FileType>)>> {
    let mut names = Vec::new();
    let mut dir = fs::read_dir(path).await?;
    while let Some(entry) = dir.next_entry().await? {
        let name = entry.file_name().to_str().unwrap().to_owned();
        names.push((name, entry.file_type()));
    }
    // The end stays the end.
    assert!(dir.next_entry().await?.is_none());
    Ok(names)
}

#[test]
fn rename_replaces_and_reports() {
    let dir = Dir::new("rename");
    let (a, b) = (dir.0.join("a"), dir.0.join("b"));
    kinetio::block_on(async move {
        fs::write(&a, b"new".to_vec()).await.unwrap();
        fs::write(&b, b"old".to_vec()).await.unwrap();
        let old = File::open(&b).await.unwrap();
        fs::rename(&a, &b).await.unwrap();
        assert_eq!(fs::read(&b).await.unwrap(), b"new");
        assert_eq!(
            fs::metadata(&a).await.unwrap_err().kind(),
            ErrorKind::NotFound
        );
        // Who had it open keeps the old one.
        if cfg!(unix) {
            assert_eq!(old.read_at(Vec::with_capacity(8), 0).await.1, b"old");
        }
        let e = fs::rename(&a, &b).await.unwrap_err();
        assert_eq!(e.kind(), ErrorKind::NotFound);
        assert_eq!(fs::read(&b).await.unwrap(), b"new");
    });
}

#[test]
fn create_and_remove() {
    let dir = Dir::new("remove");
    let (sub, file) = (dir.0.join("sub"), dir.0.join("sub").join("file"));
    kinetio::block_on(async move {
        fs::create_dir(&sub).await.unwrap();
        let e = fs::create_dir(&sub).await.unwrap_err();
        assert_eq!(e.kind(), ErrorKind::AlreadyExists);
        fs::write(&file, b"x".to_vec()).await.unwrap();
        assert!(fs::remove_dir(&sub).await.is_err(), "not empty");
        assert!(fs::remove_file(&sub).await.is_err(), "a directory");
        fs::remove_file(&file).await.unwrap();
        let e = fs::remove_file(&file).await.unwrap_err();
        assert_eq!(e.kind(), ErrorKind::NotFound);
        fs::sync_dir(&sub).await.unwrap();
        fs::remove_dir(&sub).await.unwrap();
        let e = fs::remove_dir(&sub).await.unwrap_err();
        assert_eq!(e.kind(), ErrorKind::NotFound);
        if cfg!(unix) {
            assert!(fs::sync_dir(&sub).await.is_err());
            let e = fs::remove_file("a\0b").await.unwrap_err();
            assert_eq!(e.kind(), ErrorKind::InvalidInput);
        }
    });
}

#[test]
fn lists_every_entry_once() {
    let dir = Dir::new("list");
    // More than one batch, with names of every length.
    let mut want = BTreeSet::new();
    for i in 0..3000 {
        let name = format!("{i}-{}", "n".repeat(i % 200));
        std::fs::write(dir.0.join(&name), b"").unwrap();
        want.insert(name);
    }
    std::fs::create_dir(dir.0.join("sub")).unwrap();
    let path = dir.0.clone();
    kinetio::block_on(async move {
        assert_eq!(list(path.join("sub")).await.unwrap(), []);
        let all = list(path.clone()).await.unwrap();
        assert_eq!(all.len(), 3001);
        for (name, kind) in all {
            let expected = if name == "sub" {
                FileType::Dir
            } else {
                FileType::File
            };
            assert!(kind.is_none() || kind == Some(expected), "{name}: {kind:?}");
            assert!(name == "sub" || want.remove(&name), "{name} twice");
        }
        assert!(want.is_empty());

        let missing = fs::read_dir(path.join("missing")).await.unwrap_err();
        assert_eq!(missing.kind(), ErrorKind::NotFound);
        assert!(
            list(path.join("0-")).await.is_err(),
            "a file is no directory"
        );
    });
}

/// A listing whose read was abandoned must not pass for a short one.
#[test]
fn a_dropped_listing_fails() {
    let dir = Dir::new("dropped");
    std::fs::write(dir.0.join("file"), b"").unwrap();
    let path = dir.0.clone();
    kinetio::block_on(async move {
        // The pool may finish a read before it is first polled, and then
        // nothing is abandoned: try until one is under way.
        for _ in 0..1000 {
            let mut listing = fs::read_dir(&path).await.unwrap();
            let pending = {
                let mut next = Box::pin(listing.next_entry());
                std::future::poll_fn(|cx| {
                    std::task::Poll::Ready(next.as_mut().poll(cx).is_pending())
                })
                .await
            };
            if pending {
                assert!(listing.next_entry().await.is_err());
                return;
            }
        }
    });
}

#[test]
fn start_sync_changes_nothing() {
    let dir = Dir::new("start_sync");
    let path = dir.0.join("file");
    kinetio::block_on(async move {
        let mut options = OpenOptions::new();
        options.read(true).write(true).create(true);
        let file = options.open(&path).await.unwrap();
        for (pos, len) in [(0, 1), (0, 0), (1 << 20, u32::MAX)] {
            let (result, _) = file.write_all_at(vec![7; 100_000], pos).await;
            result.unwrap();
            file.start_sync(pos, len).await.unwrap();
        }
        assert_eq!(file.metadata().await.unwrap().len(), (1 << 20) + 100_000);
        let (result, content) = file.read_at(Vec::with_capacity(10), 1 << 20).await;
        assert_eq!((result.unwrap(), &content[..]), (10, &[7; 10][..]));
    });
}

#[test]
fn allocate_keeps_the_length() {
    let dir = Dir::new("allocate");
    let path = dir.0.join("file");
    kinetio::block_on(async move {
        let mut options = OpenOptions::new();
        let file = options.write(true).create(true).open(&path).await.unwrap();
        match file.allocate(0, 1 << 20).await {
            Ok(()) => {
                #[cfg(unix)]
                assert!(file.metadata().await.unwrap().blocks() >= 2048);
                assert!(file.allocate(0, 0).await.is_err());
            }
            Err(e) => assert_eq!(e.kind(), ErrorKind::Unsupported),
        }
        assert_eq!(file.metadata().await.unwrap().len(), 0);
        file.write_all_at(b"abc".to_vec(), 0).await.0.unwrap();
        assert_eq!(fs::read(&path).await.unwrap(), b"abc");
    });
}
