//! Listing directories.
//!
//! The kernel has no asynchronous form of this, so every batch of entries is
//! read on the blocking pool. On Linux a batch is one `getdents64` call into
//! a buffer that is kept for the whole listing, and an entry's name is
//! borrowed from it: listing a large directory costs one buffer, not an
//! allocation or two for each entry.

use std::ffi::OsStr;
use std::io;
use std::path::Path;

use super::FileType;

/// An entry of a directory. Made by [`ReadDir::next_entry`].
#[derive(Clone, Copy, Debug)]
pub struct DirEntry<'a> {
    name: &'a OsStr,
    kind: Option<FileType>,
}

impl<'a> DirEntry<'a> {
    /// The file's name, without the directory's path.
    pub fn file_name(&self) -> &'a OsStr {
        self.name
    }

    /// The file's kind, without following a symbolic link. `None` if the
    /// file system does not say, which some only do through
    /// [`symlink_metadata`](super::symlink_metadata).
    pub fn file_type(&self) -> Option<FileType> {
        self.kind
    }
}

/// A directory being listed. Made by [`read_dir`].
#[derive(Debug)]
pub struct ReadDir {
    /// On the blocking pool while a batch is being read. If the future that
    /// waits for it is dropped, it stays gone and the listing is over.
    batch: Option<imp::Batch>,
}

/// List the directory at `path`, in no particular order.
///
/// ```no_run
/// # async fn list() -> std::io::Result<()> {
/// let mut dir = kinetio::fs::read_dir("/var/log").await?;
/// while let Some(entry) = dir.next_entry().await? {
///     println!("{}", entry.file_name().display());
/// }
/// # Ok(())
/// # }
/// ```
///
/// Files that appear or go away meanwhile may be listed or not; all others
/// are listed once.
pub async fn read_dir(path: impl AsRef<Path>) -> io::Result<ReadDir> {
    let batch = imp::Batch::open(path.as_ref()).await?;
    Ok(ReadDir { batch: Some(batch) })
}

impl ReadDir {
    /// The next entry, or `None` after the last. `.` and `..` are left out.
    ///
    /// # Errors
    /// If the directory cannot be read, and after a call whose future was
    /// dropped before it finished. Do not take the listing for complete then.
    pub async fn next_entry(&mut self) -> io::Result<Option<DirEntry<'_>>> {
        loop {
            let Some(batch) = &mut self.batch else {
                return Err(io::Error::other("an earlier read of the directory failed"));
            };
            if batch.advance()? {
                break;
            }
            if let Some(mut batch) = self.batch.take() {
                let (more, batch) = crate::spawn_blocking(move || (batch.fill(), batch)).await;
                let more = more?;
                self.batch = Some(batch);
                if !more {
                    return Ok(None);
                }
            }
        }
        Ok(self.batch.as_ref().and_then(imp::Batch::entry))
    }
}

#[cfg(target_os = "linux")]
mod imp {
    use std::ffi::OsStr;
    use std::io;
    use std::os::fd::{AsRawFd, FromRawFd, IntoRawFd, OwnedFd};
    use std::os::unix::ffi::OsStrExt;
    use std::path::Path;

    use super::{DirEntry, FileType};
    use crate::sys;

    /// Room for about a thousand names of 32 bytes.
    const BUFFER: usize = 64 * 1024;
    /// Where the name starts in a `struct linux_dirent64`, after the inode
    /// (8 bytes), the offset (8), the record's length (2) and the type (1).
    const NAME: usize = 19;

    #[derive(Debug)]
    pub(super) struct Batch {
        fd: OwnedFd,
        /// `struct linux_dirent64` records. The kernel fills it from the
        /// front; `next` is the first record not looked at yet.
        buf: Vec<u8>,
        next: usize,
        /// The current entry's name, in `buf`, and its type.
        name: (usize, usize),
        kind: u8,
    }

    impl Batch {
        pub(super) async fn open(path: &Path) -> io::Result<Batch> {
            let fd = super::super::File::open(path).await?.into_raw_fd();
            // SAFETY: `into_raw_fd` gave up the descriptor, so it has no other owner.
            let fd = unsafe { OwnedFd::from_raw_fd(fd) };
            Ok(Batch {
                fd,
                buf: Vec::new(),
                next: 0,
                name: (0, 0),
                kind: 0,
            })
        }

        /// Read the next records. Returns false at the end.
        pub(super) fn fill(&mut self) -> io::Result<bool> {
            self.buf.clear();
            self.next = 0;
            self.buf.reserve_exact(BUFFER);
            loop {
                // SAFETY: the buffer has room for `BUFFER` bytes and the kernel writes no more.
                let n = unsafe {
                    sys::raw_getdents64(self.fd.as_raw_fd(), self.buf.as_mut_ptr(), BUFFER)
                };
                if n >= 0 {
                    // SAFETY: the kernel wrote the first `n` bytes, `n` being at most `BUFFER`.
                    unsafe { self.buf.set_len(n as usize) };
                    return Ok(n > 0);
                }
                if n != -(sys::EINTR as isize) {
                    return Err(io::Error::from_raw_os_error(-n as i32));
                }
            }
        }

        /// Move to the next record in the buffer. Returns false if there is
        /// none left.
        pub(super) fn advance(&mut self) -> io::Result<bool> {
            while self.next < self.buf.len() {
                let record = self.buf.get(self.next..).unwrap_or(&[]);
                let len = match record.get(16..18) {
                    Some(&[a, b]) => usize::from(u16::from_ne_bytes([a, b])),
                    _ => 0,
                };
                // The kernel does not write such records.
                let Some(record) = record.get(..len).filter(|r| r.len() > NAME) else {
                    return Err(io::ErrorKind::InvalidData.into());
                };
                let name = record.get(NAME..).unwrap_or(&[]);
                let name_len = name.iter().position(|b| *b == 0).unwrap_or(name.len());
                let dots = matches!(name.get(..name_len), Some(b"." | b".."));
                self.kind = record.get(18).copied().unwrap_or(0);
                let start = self.next + NAME;
                self.name = (start, start + name_len);
                self.next += len;
                if !dots {
                    return Ok(true);
                }
            }
            Ok(false)
        }

        /// The current record's entry.
        pub(super) fn entry(&self) -> Option<DirEntry<'_>> {
            let name = self.buf.get(self.name.0..self.name.1)?;
            // The type is the file mode's top four bits.
            let kind = match self.kind {
                0 => None,
                1 => Some(FileType::Fifo),
                2 => Some(FileType::CharDevice),
                4 => Some(FileType::Dir),
                6 => Some(FileType::BlockDevice),
                8 => Some(FileType::File),
                10 => Some(FileType::Symlink),
                12 => Some(FileType::Socket),
                _ => Some(FileType::Unknown),
            };
            Some(DirEntry {
                name: OsStr::from_bytes(name),
                kind,
            })
        }
    }
}

#[cfg(not(target_os = "linux"))]
mod imp {
    use std::ffi::OsString;
    use std::io;
    use std::path::Path;

    use super::{DirEntry, FileType};

    /// Entries read at a time.
    const BATCH: usize = 512;

    #[derive(Debug)]
    pub(super) struct Batch {
        dir: std::fs::ReadDir,
        entries: Vec<(OsString, Option<FileType>)>,
        /// The entry after the current one.
        next: usize,
    }

    impl Batch {
        pub(super) async fn open(path: &Path) -> io::Result<Batch> {
            let path = path.to_owned();
            let dir = crate::spawn_blocking(move || std::fs::read_dir(path)).await?;
            Ok(Batch {
                dir,
                entries: Vec::new(),
                next: 0,
            })
        }

        pub(super) fn fill(&mut self) -> io::Result<bool> {
            self.entries.clear();
            self.next = 0;
            for entry in self.dir.by_ref().take(BATCH) {
                let entry = entry?;
                let kind = entry.file_type().ok().map(|t| {
                    if t.is_file() {
                        FileType::File
                    } else if t.is_dir() {
                        FileType::Dir
                    } else if t.is_symlink() {
                        FileType::Symlink
                    } else {
                        FileType::Unknown
                    }
                });
                self.entries.push((entry.file_name(), kind));
            }
            Ok(!self.entries.is_empty())
        }

        pub(super) fn advance(&mut self) -> io::Result<bool> {
            let more = self.next < self.entries.len();
            self.next += usize::from(more);
            Ok(more)
        }

        pub(super) fn entry(&self) -> Option<DirEntry<'_>> {
            let (name, kind) = self.entries.get(self.next.checked_sub(1)?)?;
            Some(DirEntry { name, kind: *kind })
        }
    }
}
