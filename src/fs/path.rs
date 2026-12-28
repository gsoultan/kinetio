//! Changing what is at a path: rename, remove, create.

use std::io;
use std::path::Path;

#[cfg(unix)]
use super::CPath;
use super::File;
#[cfg(target_os = "linux")]
use crate::driver::Op;
#[cfg(target_os = "linux")]
use crate::sys::{self, uring::*};

/// Rename `from` to `to`, replacing what is at `to`. Both must be on the
/// same file system, and then the change is atomic: whoever opens `to` gets
/// the old file or the new one, whole.
///
/// The new name survives a power loss only after [`sync_dir`] on the
/// directory that holds it.
///
/// On io_uring this runs on a kernel worker thread, on epoll on the core, and
/// on other systems on the blocking pool. So do the other functions here.
#[cfg(target_os = "linux")]
pub async fn rename(from: impl AsRef<Path>, to: impl AsRef<Path>) -> io::Result<()> {
    let paths = (CPath::new(from.as_ref())?, CPath::new(to.as_ref())?);
    let op = Op::submit(paths, |(from, to), _| {
        let mut sqe = io_uring_sqe::new(IORING_OP_RENAMEAT, sys::AT_FDCWD);
        sqe.addr = from.as_ptr() as u64;
        sqe.off = to.as_ptr() as u64;
        // The directory that `to` is relative to.
        sqe.len = sys::AT_FDCWD as u32;
        sqe
    });
    op.await.0.result().map(|_| ())
}

/// Remove the file at `path`. Its space is freed once nobody has it open.
#[cfg(target_os = "linux")]
pub async fn remove_file(path: impl AsRef<Path>) -> io::Result<()> {
    unlink(path.as_ref(), 0).await
}

/// Remove the empty directory at `path`.
#[cfg(target_os = "linux")]
pub async fn remove_dir(path: impl AsRef<Path>) -> io::Result<()> {
    unlink(path.as_ref(), sys::AT_REMOVEDIR).await
}

#[cfg(target_os = "linux")]
async fn unlink(path: &Path, flags: u32) -> io::Result<()> {
    let op = Op::submit(CPath::new(path)?, |path, _| {
        let mut sqe = io_uring_sqe::new(IORING_OP_UNLINKAT, sys::AT_FDCWD);
        sqe.addr = path.as_ptr() as u64;
        sqe.op_flags = flags;
        sqe
    });
    op.await.0.result().map(|_| ())
}

/// Create a directory at `path`, in one that exists.
#[cfg(target_os = "linux")]
pub async fn create_dir(path: impl AsRef<Path>) -> io::Result<()> {
    let path = path.as_ref();
    let op = Op::submit(CPath::new(path)?, |path, _| {
        let mut sqe = io_uring_sqe::new(IORING_OP_MKDIRAT, sys::AT_FDCWD);
        sqe.addr = path.as_ptr() as u64;
        sqe.len = 0o777;
        sqe
    });
    match op.await.0.result() {
        // Before Linux 5.15 io_uring does not know this operation.
        Err(e) if e.raw_os_error() == Some(sys::EINVAL) => {
            let path = path.to_owned();
            crate::spawn_blocking(move || std::fs::create_dir(path)).await
        }
        result => result.map(|_| ()),
    }
}

/// A path that a call on the blocking pool borrows and gives back, so that
/// its memory is used again.
#[cfg(all(unix, not(target_os = "linux")))]
type Lent = CPath;
#[cfg(not(unix))]
type Lent = std::path::PathBuf;

#[cfg(all(unix, not(target_os = "linux")))]
fn lend(path: &Path) -> io::Result<Lent> {
    CPath::new(path)
}

#[cfg(not(unix))]
fn lend(path: &Path) -> io::Result<Lent> {
    Ok(path.to_owned())
}

#[cfg(not(target_os = "linux"))]
async fn on_pool(path: &Path, call: fn(&Path) -> io::Result<()>) -> io::Result<()> {
    let path = lend(path)?;
    let (result, _path) = crate::spawn_blocking(move || (call(path.as_path()), path)).await;
    result
}

/// Rename `from` to `to`, replacing what is at `to`. Both must be on the
/// same file system.
#[cfg(not(target_os = "linux"))]
pub async fn rename(from: impl AsRef<Path>, to: impl AsRef<Path>) -> io::Result<()> {
    let (from, to) = (lend(from.as_ref())?, lend(to.as_ref())?);
    let (result, _from, _to) = crate::spawn_blocking(move || {
        let result = std::fs::rename(from.as_path(), to.as_path());
        (result, from, to)
    })
    .await;
    result
}

/// Remove the file at `path`.
#[cfg(not(target_os = "linux"))]
pub async fn remove_file(path: impl AsRef<Path>) -> io::Result<()> {
    on_pool(path.as_ref(), |path| std::fs::remove_file(path)).await
}

/// Remove the empty directory at `path`.
#[cfg(not(target_os = "linux"))]
pub async fn remove_dir(path: impl AsRef<Path>) -> io::Result<()> {
    on_pool(path.as_ref(), |path| std::fs::remove_dir(path)).await
}

/// Create a directory at `path`, in one that exists.
#[cfg(not(target_os = "linux"))]
pub async fn create_dir(path: impl AsRef<Path>) -> io::Result<()> {
    on_pool(path.as_ref(), |path| std::fs::create_dir(path)).await
}

/// Flush the directory at `path` to the device, so that files created,
/// renamed or removed in it stay so after a power loss.
///
/// Windows has no such call, and this does nothing there: NTFS keeps names
/// in its journal.
pub async fn sync_dir(path: impl AsRef<Path>) -> io::Result<()> {
    if cfg!(windows) {
        return Ok(());
    }
    File::open(path).await?.sync_all().await
}
