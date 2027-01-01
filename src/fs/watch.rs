//! Learning that files changed, without looking at them again and again.

use std::ffi::OsStr;
use std::fmt;
use std::io;
use std::ops::{BitOr, BitOrAssign};
use std::path::Path;

/// Kinds of change: which ones to watch for, and what a [`Change`] was.
///
/// Join several with `|`:
///
/// ```
/// use kinetio::fs::Changes;
///
/// let what = Changes::MODIFIED | Changes::MOVED;
/// assert!(what.has(Changes::MODIFIED));
/// assert!(!what.has(Changes::CREATED));
/// ```
#[derive(Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct Changes(u32);

impl Changes {
    /// A file was written to or truncated.
    pub const MODIFIED: Changes = Changes(0x2);
    /// Metadata changed: permissions, owner, times, or the number of links,
    /// so also when a file that is still open is removed.
    pub const ATTRIBUTES: Changes = Changes(0x4);
    /// A file that was open for writing was closed.
    pub const WRITTEN: Changes = Changes(0x8);
    /// Something was moved out of the watched directory.
    pub const MOVED_OUT: Changes = Changes(0x40);
    /// Something was moved into the watched directory, or renamed in it:
    /// this is its new name.
    pub const MOVED_IN: Changes = Changes(0x80);
    /// Something was created in the watched directory.
    pub const CREATED: Changes = Changes(0x100);
    /// Something was removed from the watched directory.
    pub const REMOVED: Changes = Changes(0x200);
    /// The watched file or directory was itself removed, and nobody has it
    /// open any more.
    pub const GONE: Changes = Changes(0x400);
    /// The watched file or directory was itself moved. The watch goes with
    /// it.
    pub const MOVED: Changes = Changes(0x800);
    /// Only in a [`Change`]: more happened than the system kept, so some
    /// changes were not reported. Look at everything that is watched. The
    /// change has no [`id`](Change::id).
    pub const MISSED: Changes = Changes(0x4000);
    /// Only in a [`Change`]: the watch is over, because it was removed, or
    /// what it watched was, or the file system was unmounted.
    pub const ENDED: Changes = Changes(0x8000);
    /// Only in a [`Change`]: what changed is a directory.
    pub const DIRECTORY: Changes = Changes(0x4000_0000);

    /// Whether any of `other` is among these.
    pub const fn has(self, other: Changes) -> bool {
        self.0 & other.0 != 0
    }

    /// These and `other`.
    #[must_use]
    pub const fn with(self, other: Changes) -> Changes {
        Changes(self.0 | other.0)
    }

    /// Those that can be asked for.
    #[cfg(target_os = "linux")]
    const ASKED: u32 = 0xfce;
}

impl BitOr for Changes {
    type Output = Changes;

    fn bitor(self, other: Changes) -> Changes {
        self.with(other)
    }
}

impl BitOrAssign for Changes {
    fn bitor_assign(&mut self, other: Changes) {
        *self = self.with(other);
    }
}

impl fmt::Debug for Changes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        const NAMES: [(Changes, &str); 12] = [
            (Changes::MODIFIED, "MODIFIED"),
            (Changes::ATTRIBUTES, "ATTRIBUTES"),
            (Changes::WRITTEN, "WRITTEN"),
            (Changes::MOVED_OUT, "MOVED_OUT"),
            (Changes::MOVED_IN, "MOVED_IN"),
            (Changes::CREATED, "CREATED"),
            (Changes::REMOVED, "REMOVED"),
            (Changes::GONE, "GONE"),
            (Changes::MOVED, "MOVED"),
            (Changes::MISSED, "MISSED"),
            (Changes::ENDED, "ENDED"),
            (Changes::DIRECTORY, "DIRECTORY"),
        ];
        let mut set = f.debug_set();
        for (_, name) in NAMES.iter().filter(|(c, _)| self.has(*c)) {
            set.entry(&format_args!("{name}"));
        }
        set.finish()
    }
}

/// Names one watch of a [`Watcher`]. A watcher does not use an id again.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct WatchId(i32);

/// Something that happened to a watched file or in a watched directory.
/// Made by [`Watcher::next`].
#[derive(Clone, Copy, Debug)]
pub struct Change<'a> {
    id: Option<WatchId>,
    what: Changes,
    name: Option<&'a OsStr>,
}

impl<'a> Change<'a> {
    /// The watch it belongs to, as [`Watcher::add`] returned it. `None` with
    /// [`Changes::MISSED`], which is about all of them.
    pub fn id(&self) -> Option<WatchId> {
        self.id
    }

    /// What happened.
    pub fn what(&self) -> Changes {
        self.what
    }

    /// In a watched directory: the name in it that changed. `None` if the
    /// change is to what is watched itself.
    pub fn name(&self) -> Option<&'a OsStr> {
        self.name
    }
}

/// Watches files and directories for changes (Linux).
///
/// ```no_run
/// use kinetio::fs::{Changes, Watcher};
///
/// # async fn follow() -> std::io::Result<()> {
/// let mut watcher = Watcher::new()?;
/// let log = watcher.add("/var/log/app.log", Changes::MODIFIED)?;
/// let folder = watcher.add("/var/log", Changes::CREATED | Changes::MOVED_IN)?;
/// loop {
///     let change = watcher.next().await?;
///     if change.id() == Some(log) {
///         println!("there is more to read");
///     } else if change.id() == Some(folder) {
///         println!("{:?} is new", change.name());
///     }
/// }
/// # }
/// ```
///
/// Waiting costs nothing: the core sleeps until something changes, and no
/// thread or timer runs meanwhile. After [`new`](Self::new) receiving
/// changes does not allocate.
///
/// Changes are hints. Several of the same kind to one file may be reported
/// as one, a burst larger than the system's queue
/// (`fs.inotify.max_queued_events`) loses the rest and reports
/// [`Changes::MISSED`], and on a network file system nothing is reported of
/// what other machines do. So look at the file to learn what it holds now,
/// and look now and then at what must not be missed.
///
/// This is `inotify` through the core's own driver. Elsewhere `new` fails
/// with [`Unsupported`](io::ErrorKind::Unsupported); look at the files from
/// time to time there. Create it on the core that will wait; like a socket
/// it stays there.
pub struct Watcher(imp::Watcher);

impl fmt::Debug for Watcher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Watcher").finish_non_exhaustive()
    }
}

impl Watcher {
    /// A watcher that watches nothing yet.
    ///
    /// # Errors
    /// `Unsupported` where there is no `inotify`, and if the user has as
    /// many watchers as the system allows (`fs.inotify.max_user_instances`,
    /// often 128).
    pub fn new() -> io::Result<Watcher> {
        imp::Watcher::new().map(Watcher)
    }

    /// Watch the file or directory at `path` for the changes in `what`. In a
    /// directory, that is also for changes to what is directly in it.
    ///
    /// The watch is on what is at `path` now, following symbolic links, not
    /// on the name: it goes with a file that is moved, and does not see
    /// another one put in its place. Watch the directory for that. Watching
    /// the same file again, by any of its names, gives the same id, and
    /// `what` takes the place of what was asked for before.
    ///
    /// Like [`metadata`](super::metadata) this looks up the path on the
    /// calling core.
    ///
    /// # Errors
    /// If nothing is at `path` or it may not be read, if `what` names no
    /// change that can be asked for, and if the user has as many watches as
    /// the system allows (`fs.inotify.max_user_watches`).
    pub fn add(&mut self, path: impl AsRef<Path>, what: Changes) -> io::Result<WatchId> {
        self.0.add(path.as_ref(), what)
    }

    /// Stop the watch `id`. Changes from before may still come, and then one
    /// that says [`Changes::ENDED`].
    ///
    /// # Errors
    /// If it is over already.
    pub fn remove(&mut self, id: WatchId) -> io::Result<()> {
        self.0.remove(id)
    }

    /// The next change. Those that come while nobody waits are kept, and a
    /// call whose future is dropped loses none.
    ///
    /// # Errors
    /// If the system fails to report changes, which it does not do in normal
    /// use.
    pub async fn next(&mut self) -> io::Result<Change<'_>> {
        self.0.next().await
    }
}

#[cfg(target_os = "linux")]
mod imp {
    use std::ffi::OsStr;
    use std::io;
    use std::os::unix::ffi::OsStrExt;
    use std::path::Path;
    use std::pin::Pin;

    use super::super::CPath;
    use super::{Change, Changes, WatchId};
    use crate::driver::Op;
    use crate::sys::{self, uring::*};

    /// Room for at least 15 changes with the longest names (255 bytes), and
    /// for 256 without a name. The kernel wants room for one.
    const BUFFER: usize = 4096;
    /// `struct inotify_event` without its name: the watch, the mask, a
    /// cookie and the length of the name, 4 bytes each.
    const HEAD: usize = 16;

    pub(super) struct Watcher {
        fd: i32,
        wait: Option<Op<()>>,
        buf: Box<[u8]>,
        /// Changes not handed out yet are `buf[next..end]`.
        next: usize,
        end: usize,
    }

    impl Watcher {
        pub(super) fn new() -> io::Result<Watcher> {
            Ok(Watcher {
                fd: sys::inotify()?,
                wait: None,
                buf: vec![0; BUFFER].into_boxed_slice(),
                next: 0,
                end: 0,
            })
        }

        pub(super) fn add(&mut self, path: &Path, what: Changes) -> io::Result<WatchId> {
            let path = CPath::new(path)?;
            // SAFETY: `path` is a live, NUL-terminated string.
            unsafe { sys::inotify_add(self.fd, path.as_ptr(), what.0 & Changes::ASKED) }
                .map(WatchId)
        }

        pub(super) fn remove(&mut self, id: WatchId) -> io::Result<()> {
            sys::inotify_remove(self.fd, id.0)
        }

        pub(super) async fn next(&mut self) -> io::Result<Change<'_>> {
            while self.next >= self.end {
                self.fill().await?;
            }
            let rest = self.buf.get(self.next..self.end).unwrap_or_default();
            let Some((change, len)) = parse(rest) else {
                // The kernel writes whole changes only.
                self.next = self.end;
                return Err(io::ErrorKind::InvalidData.into());
            };
            self.next += len;
            Ok(change)
        }

        /// Read what there is, or wait until there is something.
        async fn fill(&mut self) -> io::Result<()> {
            if let Some(n) = sys::inotify_take(self.fd, &mut self.buf)? {
                crate::runtime::count_bytes(n);
                (self.next, self.end) = (0, n);
            } else {
                let fd = self.fd;
                let op = self.wait.get_or_insert_with(|| {
                    Op::submit((), |_, _| {
                        let mut sqe = io_uring_sqe::new(IORING_OP_POLL_ADD, fd);
                        sqe.op_flags = POLLIN;
                        sqe
                    })
                });
                let (c, ()) =
                    std::future::poll_fn(|cx| std::future::Future::poll(Pin::new(&mut *op), cx))
                        .await;
                self.wait = None;
                c.result()?;
            }
            // Let other tasks run after each batch: files that never stop
            // changing cannot keep the core to this one.
            crate::yield_now().await;
            Ok(())
        }
    }

    impl Drop for Watcher {
        fn drop(&mut self) {
            // Cancel a pending wait before the descriptor goes.
            self.wait = None;
            crate::driver::close_fd(self.fd);
        }
    }

    /// The first change in `buf`, and how many bytes it takes.
    fn parse(buf: &[u8]) -> Option<(Change<'_>, usize)> {
        let word = |at: usize| {
            let b = buf.get(at..at + 4)?;
            b.try_into().ok().map(u32::from_ne_bytes)
        };
        let (watch, mask, len) = (word(0)? as i32, word(4)?, word(12)? as usize);
        let name = buf.get(HEAD..HEAD.checked_add(len)?)?;
        // Padded with NULs so that the next change is aligned.
        let name = name.split(|b| *b == 0).next().unwrap_or_default();
        let change = Change {
            // -1 when the queue was full.
            id: (watch >= 0).then_some(WatchId(watch)),
            what: Changes(mask),
            name: (!name.is_empty()).then(|| OsStr::from_bytes(name)),
        };
        Some((change, HEAD + len))
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        fn change(watch: i32, mask: u32, name: &[u8]) -> Vec<u8> {
            let mut b = Vec::new();
            b.extend(watch.to_ne_bytes());
            b.extend(mask.to_ne_bytes());
            b.extend(7u32.to_ne_bytes());
            b.extend((name.len() as u32).to_ne_bytes());
            b.extend(name);
            b
        }

        #[test]
        fn changes_are_read_as_the_kernel_writes_them() {
            let b = change(3, 0x100, b"app.log\0\0\0\0\0\0\0\0\0");
            let (c, len) = parse(&b).unwrap();
            assert_eq!((c.id(), len), (Some(WatchId(3)), 32));
            assert!(c.what().has(Changes::CREATED));
            assert_eq!(c.name(), Some(OsStr::new("app.log")));
            let b = change(-1, 0x4000, b"");
            let (c, len) = parse(&b).unwrap();
            assert_eq!((c.id(), c.name(), len), (None, None, 16));
            assert_eq!(c.what(), Changes::MISSED);
        }

        #[test]
        fn a_change_cut_short_is_no_change() {
            let whole = change(1, 2, b"name\0\0\0\0");
            for n in 0..whole.len() {
                assert!(parse(&whole[..n]).is_none(), "{n} bytes");
            }
            // A length that would wrap around.
            let mut b = change(1, 2, b"");
            b[12..16].fill(0xff);
            assert!(parse(&b).is_none());
        }
    }
}

#[cfg(not(target_os = "linux"))]
mod imp {
    use std::io;
    use std::path::Path;

    use super::{Change, Changes, WatchId};

    /// Never made here.
    pub(super) enum Watcher {}

    impl Watcher {
        pub(super) fn new() -> io::Result<Watcher> {
            Err(io::ErrorKind::Unsupported.into())
        }

        pub(super) fn add(&mut self, _: &Path, _: Changes) -> io::Result<WatchId> {
            match *self {}
        }

        pub(super) fn remove(&mut self, _: WatchId) -> io::Result<()> {
            match *self {}
        }

        pub(super) async fn next(&mut self) -> io::Result<Change<'_>> {
            match *self {}
        }
    }
}
