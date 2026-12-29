//! Files through io_uring.
//!
//! Reads and writes are positioned (`read_at`, `write_at`), so one `File`
//! can serve many concurrent operations without a shared cursor. On the
//! epoll backend, file operations run directly on the core (regular files
//! are always "ready"); a page-cache hit costs the same as a syscall, but
//! a read from a cold disk blocks the core for its duration. The same holds
//! for kqueue on macOS.
//!
//! On Windows, files opened here are overlapped and their reads and writes
//! complete through the core's I/O completion port, as sockets do. A file
//! that was opened elsewhere for synchronous I/O (a `std::fs::File`
//! converted with `From`) is read and written directly on the core. Flushes
//! (`sync_all`, `sync_data`) and `metadata` run on the core everywhere
//! except on io_uring.
//!
//! To replace a file so that a crash leaves the old one or the new one, never
//! a part: write a temporary file on the same file system, `sync_data` it,
//! [`rename`] it into place, then [`sync_dir`] the directory.
//!
//! To learn that a file changed, wait on a [`Watcher`] instead of looking at
//! it from time to time.

#[cfg(unix)]
mod cpath;
mod dir;
mod path;
mod watch;

#[cfg(target_os = "linux")]
use std::ffi::CString;
use std::io;
#[cfg(unix)]
use std::os::fd::{AsRawFd, FromRawFd, IntoRawFd, RawFd};
#[cfg(target_os = "linux")]
use std::os::unix::ffi::OsStrExt;
#[cfg(windows)]
use std::os::windows::io::{AsRawHandle, FromRawHandle, IntoRawHandle, RawHandle};
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::buf::{IoBuf, IoBufMut};
use crate::driver::{close_fd, Op};
use crate::sys::{self, uring::*};
use crate::BufResult;
#[cfg(unix)]
use cpath::CPath;
pub use dir::{read_dir, DirEntry, ReadDir};
pub use path::{create_dir, remove_dir, remove_file, rename, sync_dir};
pub use watch::{Change, Changes, WatchId, Watcher};

/// An open file. Closed through the ring when dropped.
#[derive(Debug)]
pub struct File {
    fd: i32,
    /// Opened in append mode: every write goes to the end, whatever
    /// position it names (as Linux does for `O_APPEND`; macOS would honour
    /// the position).
    append: bool,
}

impl Drop for File {
    fn drop(&mut self) {
        if self.fd >= 0 {
            close_fd(self.fd);
        }
    }
}

/// How to open a file, as in `std::fs::OpenOptions`.
#[derive(Clone, Debug)]
pub struct OpenOptions {
    read: bool,
    write: bool,
    append: bool,
    truncate: bool,
    create: bool,
    create_new: bool,
    #[cfg(unix)]
    mode: u32,
}

impl Default for OpenOptions {
    fn default() -> Self {
        Self::new()
    }
}

impl OpenOptions {
    /// Options with every flag off and mode `0o666`.
    pub fn new() -> Self {
        OpenOptions {
            read: false,
            write: false,
            append: false,
            truncate: false,
            create: false,
            create_new: false,
            #[cfg(unix)]
            mode: 0o666,
        }
    }

    /// Open for reading.
    pub fn read(&mut self, on: bool) -> &mut Self {
        self.read = on;
        self
    }

    /// Open for writing.
    pub fn write(&mut self, on: bool) -> &mut Self {
        self.write = on;
        self
    }

    /// Append writes to the end of the file.
    pub fn append(&mut self, on: bool) -> &mut Self {
        self.append = on;
        self
    }

    /// Truncate the file to length 0 when opening it.
    pub fn truncate(&mut self, on: bool) -> &mut Self {
        self.truncate = on;
        self
    }

    /// Create the file if it does not exist.
    pub fn create(&mut self, on: bool) -> &mut Self {
        self.create = on;
        self
    }

    /// Create the file, failing if it already exists.
    pub fn create_new(&mut self, on: bool) -> &mut Self {
        self.create_new = on;
        self
    }

    /// Permission bits for a newly created file (before the umask).
    #[cfg(unix)]
    pub fn mode(&mut self, mode: u32) -> &mut Self {
        self.mode = mode;
        self
    }

    #[cfg(unix)]
    fn flags(&self) -> io::Result<u32> {
        let access = match (self.read, self.write || self.append) {
            (true, false) => sys::O_RDONLY,
            (false, true) => sys::O_WRONLY,
            (true, true) => sys::O_RDWR,
            (false, false) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "open a file for reading, writing or both",
                ))
            }
        };
        let mut f = access | sys::O_CLOEXEC;
        if self.append {
            f |= sys::O_APPEND;
        }
        if self.truncate {
            f |= sys::O_TRUNC;
        }
        if self.create_new {
            f |= sys::O_CREAT | sys::O_EXCL;
        } else if self.create {
            f |= sys::O_CREAT;
        }
        Ok(f)
    }

    /// Open `path` with these options.
    #[cfg(unix)]
    pub async fn open(&self, path: impl AsRef<Path>) -> io::Result<File> {
        let flags = self.flags()?;
        let mode = self.mode;
        let op = Op::submit(CPath::new(path.as_ref())?, |path, slot| {
            slot.result_is_fd = true;
            let mut sqe = io_uring_sqe::new(IORING_OP_OPENAT, sys::AT_FDCWD);
            sqe.addr = path.as_ptr() as u64;
            sqe.op_flags = flags;
            sqe.len = mode;
            sqe
        });
        let (c, _) = op.await;
        Ok(File {
            fd: c.result()? as i32,
            append: self.append,
        })
    }

    /// Open the file at `path` with these options.
    ///
    /// On Windows the file is opened directly on the core (`CreateFileW`
    /// has no asynchronous form), for overlapped I/O through the core's
    /// completion port.
    #[cfg(windows)]
    pub async fn open(&self, path: impl AsRef<Path>) -> io::Result<File> {
        use std::os::windows::fs::OpenOptionsExt;
        if !self.read && !self.write && !self.append {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "open a file for reading, writing or both",
            ));
        }
        let file = std::fs::OpenOptions::new()
            .read(self.read)
            .write(self.write)
            .append(self.append)
            .truncate(self.truncate)
            .create(self.create)
            .create_new(self.create_new)
            .custom_flags(sys::FILE_FLAG_OVERLAPPED)
            .open(path)?;
        let fd = file.into_raw_handle() as isize as i32;
        // Known to be a file, so closing it skips `closesocket`.
        sys::handles::set(fd, sys::handles::FILE);
        Ok(File {
            fd,
            append: self.append,
        })
    }
}

impl File {
    /// Open `path` for reading.
    pub async fn open(path: impl AsRef<Path>) -> io::Result<File> {
        OpenOptions::new().read(true).open(path).await
    }

    /// Create (or truncate) `path` for writing.
    pub async fn create(path: impl AsRef<Path>) -> io::Result<File> {
        OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)
            .await
    }

    /// Read into the uninitialised tail of `buf` from offset `pos`. Returns
    /// the bytes read; 0 means `pos` is at or past the end.
    pub async fn read_at<B: IoBufMut>(&self, buf: B, pos: u64) -> BufResult<usize, B> {
        let fd = self.fd;
        let op = Op::submit(buf, |buf, _| {
            let init = buf.bytes_init();
            // SAFETY: `init <= bytes_total`, so the pointer stays within (or one past) the
            // buffer.
            let ptr = unsafe { buf.stable_mut_ptr().add(init) };
            let len = (buf.bytes_total() - init).min(u32::MAX as usize) as u32;
            let mut sqe = match buf.fixed_index() {
                Some(index) => {
                    let mut sqe = io_uring_sqe::new(IORING_OP_READ_FIXED, fd);
                    sqe.buf_index = index;
                    sqe
                }
                None => io_uring_sqe::new(IORING_OP_READ, fd),
            };
            sqe.addr = ptr as u64;
            sqe.len = len;
            sqe.off = pos;
            sqe
        });
        let (c, mut buf) = op.await;
        match c.result() {
            Ok(n) => {
                let init = buf.bytes_init();
                // SAFETY: the kernel wrote `n` bytes right after the initialised part, and `n`
                // is at most the room we offered.
                unsafe { buf.set_init(init + n as usize) };
                (Ok(n as usize), buf)
            }
            Err(e) => (Err(e), buf),
        }
    }

    /// Write the initialised part of `buf` at offset `pos`, once. Returns
    /// the bytes written.
    pub async fn write_at<B: IoBuf>(&self, buf: B, pos: u64) -> BufResult<usize, B> {
        self.write_from(buf, 0, pos).await
    }

    async fn write_from<B: IoBuf>(&self, buf: B, from: usize, pos: u64) -> BufResult<usize, B> {
        let fd = self.fd;
        // -1: at the current position, which append mode keeps at the end.
        let pos = if self.append { u64::MAX } else { pos };
        let op = Op::submit(buf, |buf, _| {
            // SAFETY: callers pass `from <= bytes_init`, so the pointer stays within (or one
            // past) the buffer.
            let ptr = unsafe { buf.stable_ptr().add(from) };
            let len = (buf.bytes_init() - from).min(u32::MAX as usize) as u32;
            let mut sqe = match buf.fixed_index() {
                Some(index) => {
                    let mut sqe = io_uring_sqe::new(IORING_OP_WRITE_FIXED, fd);
                    sqe.buf_index = index;
                    sqe
                }
                None => io_uring_sqe::new(IORING_OP_WRITE, fd),
            };
            sqe.addr = ptr as u64;
            sqe.len = len;
            sqe.off = pos;
            sqe
        });
        let (c, buf) = op.await;
        (c.result().map(|n| n as usize), buf)
    }

    /// Write all of the initialised part of `buf` starting at `pos`.
    pub async fn write_all_at<B: IoBuf>(&self, mut buf: B, pos: u64) -> BufResult<(), B> {
        let total = buf.bytes_init();
        let mut done = 0;
        while done < total {
            let (r, b) = self.write_from(buf, done, pos + done as u64).await;
            buf = b;
            match r {
                Ok(0) => return (Err(io::ErrorKind::WriteZero.into()), buf),
                Ok(n) => done += n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return (Err(e), buf),
            }
        }
        (Ok(()), buf)
    }

    /// Metadata for this open file.
    #[cfg(target_os = "linux")]
    pub async fn metadata(&self) -> io::Result<Metadata> {
        statx(self.fd, b"", sys::AT_EMPTY_PATH).await
    }

    /// Metadata for this open file.
    #[cfg(not(target_os = "linux"))]
    pub async fn metadata(&self) -> io::Result<Metadata> {
        // SAFETY: `self.fd` is an open file that this `File` owns, and the
        // borrowed `std::fs::File` is never dropped, so it does not close it.
        #[cfg(unix)]
        let file = std::mem::ManuallyDrop::new(unsafe { std::fs::File::from_raw_fd(self.fd) });
        // SAFETY: as above, for the handle.
        #[cfg(windows)]
        let file = std::mem::ManuallyDrop::new(unsafe {
            std::fs::File::from_raw_handle(self.fd as isize as RawHandle)
        });
        file.metadata().map(|m| Metadata::from_std(&m))
    }

    /// Flush data and metadata to the device.
    pub async fn sync_all(&self) -> io::Result<()> {
        self.fsync(0).await
    }

    /// Flush data (and only the metadata needed to read it back).
    pub async fn sync_data(&self) -> io::Result<()> {
        self.fsync(IORING_FSYNC_DATASYNC).await
    }

    /// Have the file system set aside the space for the `len` bytes at `pos`,
    /// so that writing them later cannot fail for lack of it, and so that
    /// they are likely to be in one place on the disk. The file's length
    /// stays what it is.
    ///
    /// # Errors
    /// [`StorageFull`](io::ErrorKind::StorageFull) if the space is not there.
    /// [`Unsupported`](io::ErrorKind::Unsupported) if the file system cannot
    /// do this, and on systems other than Linux: writing works all the same.
    pub async fn allocate(&self, pos: u64, len: u64) -> io::Result<()> {
        #[cfg(target_os = "linux")]
        {
            let fd = self.fd;
            let op = Op::submit((), |_, _| {
                let mut sqe = io_uring_sqe::new(IORING_OP_FALLOCATE, fd);
                sqe.off = pos;
                sqe.addr = len;
                sqe.len = sys::FALLOC_FL_KEEP_SIZE;
                sqe
            });
            op.await.0.result().map(|_| ())
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = (pos, len);
            Err(io::ErrorKind::Unsupported.into())
        }
    }

    /// Have the system start to write the `len` bytes at `pos` to the disk,
    /// and do not wait for that. A large file that is written like this as it
    /// grows leaves little to do for the [`sync_data`](Self::sync_data) in the
    /// end, which is still needed: only that makes the data safe.
    ///
    /// This is advice. It does nothing on systems other than Linux.
    pub async fn start_sync(&self, pos: u64, len: u32) -> io::Result<()> {
        #[cfg(target_os = "linux")]
        {
            // To the system, zero is everything up to the end.
            if len == 0 {
                return Ok(());
            }
            let fd = self.fd;
            let op = Op::submit((), |_, _| {
                let mut sqe = io_uring_sqe::new(IORING_OP_SYNC_FILE_RANGE, fd);
                sqe.off = pos;
                sqe.len = len;
                sqe.op_flags = sys::SYNC_FILE_RANGE_WRITE;
                sqe
            });
            op.await.0.result().map(|_| ())
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = (pos, len);
            Ok(())
        }
    }

    async fn fsync(&self, flags: u32) -> io::Result<()> {
        let fd = self.fd;
        let op = Op::submit((), |_, _| {
            let mut sqe = io_uring_sqe::new(IORING_OP_FSYNC, fd);
            sqe.op_flags = flags;
            sqe
        });
        let (c, ()) = op.await;
        c.result().map(|_| ())
    }
}

#[cfg(unix)]
impl AsRawFd for File {
    fn as_raw_fd(&self) -> RawFd {
        self.fd
    }
}

#[cfg(unix)]
impl FromRawFd for File {
    unsafe fn from_raw_fd(fd: RawFd) -> Self {
        File { fd, append: false }
    }
}

#[cfg(unix)]
impl IntoRawFd for File {
    fn into_raw_fd(mut self) -> RawFd {
        std::mem::replace(&mut self.fd, -1)
    }
}

#[cfg(unix)]
impl From<std::fs::File> for File {
    fn from(f: std::fs::File) -> Self {
        File {
            fd: f.into_raw_fd(),
            append: false,
        }
    }
}

/// For use outside the runtime. Not on Windows, where kinetio opens files
/// overlapped and `std` cannot use such a file.
#[cfg(unix)]
impl From<File> for std::fs::File {
    fn from(f: File) -> Self {
        // SAFETY: `into_raw_fd` gives up the descriptor, which is open, so the new file is its
        // only owner.
        unsafe { std::fs::File::from_raw_fd(f.into_raw_fd()) }
    }
}

// Windows handles fit in 32 bits (64-bit Windows keeps them so for
// interoperability with 32-bit processes), so a file is kept as an `i32`
// like a Unix fd, and sign-extended back into a handle.
#[cfg(windows)]
impl AsRawHandle for File {
    fn as_raw_handle(&self) -> RawHandle {
        self.fd as isize as RawHandle
    }
}

#[cfg(windows)]
impl FromRawHandle for File {
    unsafe fn from_raw_handle(handle: RawHandle) -> Self {
        File {
            fd: handle as isize as i32,
            append: false,
        }
    }
}

#[cfg(windows)]
impl IntoRawHandle for File {
    fn into_raw_handle(mut self) -> RawHandle {
        let fd = std::mem::replace(&mut self.fd, -1);
        sys::handles::forget(fd);
        fd as isize as RawHandle
    }
}

/// A file opened by `std` is not overlapped: kinetio reads and writes it
/// directly on the core.
#[cfg(windows)]
impl From<std::fs::File> for File {
    fn from(f: std::fs::File) -> Self {
        let fd = f.into_raw_handle() as isize as i32;
        sys::handles::set(fd, sys::handles::FILE);
        File { fd, append: false }
    }
}

/// Read a whole file.
pub async fn read(path: impl AsRef<Path>) -> io::Result<Vec<u8>> {
    let file = File::open(path).await?;
    let mut buf = Vec::with_capacity(16 * 1024);
    loop {
        if buf.len() == buf.capacity() {
            buf.reserve(buf.capacity());
        }
        let pos = buf.len() as u64;
        let (r, b) = file.read_at(buf, pos).await;
        buf = b;
        if r? == 0 {
            return Ok(buf);
        }
    }
}

/// Write `data` to `path`, creating or truncating it.
pub async fn write(path: impl AsRef<Path>, data: impl IoBuf) -> io::Result<()> {
    let file = File::create(path).await?;
    let (r, _) = file.write_all_at(data, 0).await;
    r
}

/// `struct statx`, as the kernel fills it.
#[cfg(target_os = "linux")]
#[repr(C, align(8))]
struct Statx([u8; 256]);

/// Paths up to this long are NUL-terminated on the stack; longer ones
/// allocate.
#[cfg(target_os = "linux")]
const STACK_PATH: usize = 512;

/// `statx(2)`, run right here on the calling core.
///
/// io_uring cannot run `statx` without blocking, so it always hands it to a
/// kernel worker thread: two context switches that cost about 5x the call
/// itself when the inode is cached (measured: 1.7 µs against 0.35 µs).
/// Running it inline is the same trade nginx makes for `stat`: a lookup
/// that misses the cache blocks this core until the disk answers. For
/// paths on slow or network filesystems, use
/// [`spawn_blocking`](crate::spawn_blocking).
#[cfg(target_os = "linux")]
async fn statx(dirfd: i32, path: &[u8], flags: u32) -> io::Result<Metadata> {
    if path.contains(&0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "path contains a NUL",
        ));
    }
    let mut out = Statx([0; 256]);
    let mut stack = [0u8; STACK_PATH];
    let heap;
    let cpath: *const u8 = if path.len() < STACK_PATH {
        stack[..path.len()].copy_from_slice(path);
        stack.as_ptr()
    } else {
        heap = CString::new(path)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "path contains a NUL"))?;
        heap.as_ptr().cast::<u8>()
    };
    let mask = sys::STATX_BASIC_STATS | sys::STATX_BTIME;
    loop {
        // SAFETY: `cpath` is NUL-terminated and lives across the call, and
        // `out` has the 256 bytes the kernel writes.
        let r = unsafe { sys::raw_statx(dirfd, cpath, flags, mask, out.0.as_mut_ptr()) };
        if r >= 0 {
            return Ok(Metadata::from_statx(&out));
        }
        if r != -(sys::EINTR as isize) {
            return Err(io::Error::from_raw_os_error(-r as i32));
        }
    }
}

/// The kind of a file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FileType {
    /// A regular file.
    File,
    /// A directory.
    Dir,
    /// A symbolic link (only from [`symlink_metadata`]).
    Symlink,
    /// A block device.
    BlockDevice,
    /// A character device.
    CharDevice,
    /// A FIFO (named pipe).
    Fifo,
    /// A Unix socket.
    Socket,
    /// Anything else.
    Unknown,
}

/// Metadata about a file, from `statx(2)` on Linux and from the system's
/// `stat` (through `std`) elsewhere.
///
/// On Windows the file's mode is made up from its type and its read-only
/// attribute, as `std` does, and the Unix-only fields do not exist.
#[derive(Clone, Copy, Debug)]
#[cfg_attr(windows, allow(dead_code))]
pub struct Metadata {
    mode: u16,
    nlink: u32,
    uid: u32,
    gid: u32,
    ino: u64,
    size: u64,
    blocks: u64,
    blksize: u32,
    dev: (u32, u32),
    rdev: (u32, u32),
    atime: (i64, u32),
    mtime: (i64, u32),
    ctime: (i64, u32),
    btime: Option<(i64, u32)>,
}

impl Metadata {
    #[cfg(target_os = "linux")]
    fn from_statx(s: &Statx) -> Metadata {
        let b = &s.0;
        // Fixed offsets inside the 256-byte `struct statx`; a field out of
        // range (never, for these offsets) reads as zero.
        let field = |o: usize| -> [u8; 8] {
            let mut out = [0u8; 8];
            if let Some(src) = b.get(o..o + 8) {
                out.copy_from_slice(src);
            } else if let Some(src) = b.get(o..o + 4) {
                out[..4].copy_from_slice(src);
            }
            out
        };
        let u16_at = |o: usize| {
            let f = field(o);
            u16::from_ne_bytes([f[0], f[1]])
        };
        let u32_at = |o: usize| {
            let f = field(o);
            u32::from_ne_bytes([f[0], f[1], f[2], f[3]])
        };
        let u64_at = |o: usize| u64::from_ne_bytes(field(o));
        let ts = |o: usize| (u64_at(o) as i64, u32_at(o + 8));
        let mask = u32_at(0);
        Metadata {
            mode: u16_at(28),
            nlink: u32_at(16),
            uid: u32_at(20),
            gid: u32_at(24),
            ino: u64_at(32),
            size: u64_at(40),
            blocks: u64_at(48),
            blksize: u32_at(4),
            atime: ts(64),
            btime: (mask & sys::STATX_BTIME != 0).then(|| ts(80)),
            ctime: ts(96),
            mtime: ts(112),
            rdev: (u32_at(128), u32_at(132)),
            dev: (u32_at(136), u32_at(140)),
        }
    }

    #[cfg(all(unix, not(target_os = "linux")))]
    fn from_std(m: &std::fs::Metadata) -> Metadata {
        use std::os::unix::fs::MetadataExt;
        // macOS packs a device number as 8 bits of major, 24 of minor.
        let dev = |d: u64| (((d >> 24) & 0xff) as u32, (d & 0xff_ffff) as u32);
        Metadata {
            mode: m.mode() as u16,
            nlink: m.nlink() as u32,
            uid: m.uid(),
            gid: m.gid(),
            ino: m.ino(),
            size: m.size(),
            blocks: m.blocks(),
            blksize: m.blksize() as u32,
            dev: dev(m.dev()),
            rdev: dev(m.rdev()),
            atime: (m.atime(), m.atime_nsec() as u32),
            mtime: (m.mtime(), m.mtime_nsec() as u32),
            ctime: (m.ctime(), m.ctime_nsec() as u32),
            btime: m.created().ok().map(from_time),
        }
    }

    #[cfg(windows)]
    fn from_std(m: &std::fs::Metadata) -> Metadata {
        let ft = m.file_type();
        let kind = if ft.is_symlink() {
            0o120000
        } else if ft.is_dir() {
            0o040000
        } else {
            0o100000
        };
        let perm = if m.permissions().readonly() {
            0o444
        } else {
            0o666
        };
        let time = |t: io::Result<SystemTime>| t.ok().map(from_time).unwrap_or((0, 0));
        Metadata {
            mode: kind | perm,
            nlink: 1,
            uid: 0,
            gid: 0,
            ino: 0,
            size: m.len(),
            blocks: 0,
            blksize: 0,
            dev: (0, 0),
            rdev: (0, 0),
            atime: time(m.accessed()),
            mtime: time(m.modified()),
            ctime: time(m.modified()),
            btime: m.created().ok().map(from_time),
        }
    }

    /// The file's kind.
    pub fn file_type(&self) -> FileType {
        match self.mode as u32 & 0o170000 {
            0o100000 => FileType::File,
            0o040000 => FileType::Dir,
            0o120000 => FileType::Symlink,
            0o060000 => FileType::BlockDevice,
            0o020000 => FileType::CharDevice,
            0o010000 => FileType::Fifo,
            0o140000 => FileType::Socket,
            _ => FileType::Unknown,
        }
    }

    /// Whether this is a regular file.
    pub fn is_file(&self) -> bool {
        self.file_type() == FileType::File
    }

    /// Whether this is a directory.
    pub fn is_dir(&self) -> bool {
        self.file_type() == FileType::Dir
    }

    /// Whether this is a symbolic link.
    pub fn is_symlink(&self) -> bool {
        self.file_type() == FileType::Symlink
    }

    /// Size in bytes.
    #[allow(clippy::len_without_is_empty)]
    pub fn len(&self) -> u64 {
        self.size
    }

    /// The full `st_mode`: file type and permission bits.
    #[cfg(unix)]
    pub fn mode(&self) -> u32 {
        self.mode as u32
    }

    /// Permission bits (`mode() & 0o7777`).
    #[cfg(unix)]
    pub fn permissions(&self) -> u32 {
        self.mode as u32 & 0o7777
    }

    /// Whether no write permission bit is set.
    pub fn readonly(&self) -> bool {
        self.mode & 0o222 == 0
    }

    /// Number of hard links.
    #[cfg(unix)]
    pub fn nlink(&self) -> u64 {
        self.nlink as u64
    }

    /// Owner user id.
    #[cfg(unix)]
    pub fn uid(&self) -> u32 {
        self.uid
    }

    /// Owner group id.
    #[cfg(unix)]
    pub fn gid(&self) -> u32 {
        self.gid
    }

    /// Inode number.
    #[cfg(unix)]
    pub fn ino(&self) -> u64 {
        self.ino
    }

    /// The device holding the file, as `(major, minor)`.
    #[cfg(unix)]
    pub fn dev(&self) -> (u32, u32) {
        self.dev
    }

    /// For a device file, the device it stands for, as `(major, minor)`.
    #[cfg(unix)]
    pub fn rdev(&self) -> (u32, u32) {
        self.rdev
    }

    /// Allocated 512-byte blocks.
    #[cfg(unix)]
    pub fn blocks(&self) -> u64 {
        self.blocks
    }

    /// Preferred I/O block size.
    #[cfg(unix)]
    pub fn blksize(&self) -> u64 {
        self.blksize as u64
    }

    /// Last modification time.
    pub fn modified(&self) -> io::Result<SystemTime> {
        Ok(to_time(self.mtime))
    }

    /// Last access time.
    pub fn accessed(&self) -> io::Result<SystemTime> {
        Ok(to_time(self.atime))
    }

    /// Last status change time.
    pub fn changed(&self) -> io::Result<SystemTime> {
        if cfg!(windows) {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "the status change time is not available on Windows",
            ));
        }
        Ok(to_time(self.ctime))
    }

    /// Creation time, where the filesystem records it.
    pub fn created(&self) -> io::Result<SystemTime> {
        self.btime.map(to_time).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::Unsupported,
                "creation time is not available on this filesystem",
            )
        })
    }
}

#[cfg(not(target_os = "linux"))]
fn from_time(t: SystemTime) -> (i64, u32) {
    match t.duration_since(UNIX_EPOCH) {
        Ok(d) => (d.as_secs() as i64, d.subsec_nanos()),
        Err(e) => {
            // Before 1970: whole seconds down, nanoseconds up, as `stat` has it.
            let d = e.duration();
            let (sec, nsec) = (d.as_secs() as i64, d.subsec_nanos());
            if nsec == 0 {
                (-sec, 0)
            } else {
                (-sec - 1, 1_000_000_000 - nsec)
            }
        }
    }
}

fn to_time((sec, nsec): (i64, u32)) -> SystemTime {
    if sec >= 0 {
        UNIX_EPOCH + Duration::new(sec as u64, nsec)
    } else {
        UNIX_EPOCH - Duration::new(sec.unsigned_abs(), 0) + Duration::new(0, nsec)
    }
}

/// Metadata for `path`, following symlinks.
#[cfg(target_os = "linux")]
pub async fn metadata(path: impl AsRef<Path>) -> io::Result<Metadata> {
    statx(sys::AT_FDCWD, path.as_ref().as_os_str().as_bytes(), 0).await
}

/// Metadata for `path` itself, without following a final symlink.
#[cfg(target_os = "linux")]
pub async fn symlink_metadata(path: impl AsRef<Path>) -> io::Result<Metadata> {
    statx(
        sys::AT_FDCWD,
        path.as_ref().as_os_str().as_bytes(),
        sys::AT_SYMLINK_NOFOLLOW,
    )
    .await
}

/// Metadata for `path`, following symlinks. Runs on the calling core, as
/// on Linux.
#[cfg(not(target_os = "linux"))]
pub async fn metadata(path: impl AsRef<Path>) -> io::Result<Metadata> {
    std::fs::metadata(path).map(|m| Metadata::from_std(&m))
}

/// Metadata for `path` itself, without following a final symlink.
#[cfg(not(target_os = "linux"))]
pub async fn symlink_metadata(path: impl AsRef<Path>) -> io::Result<Metadata> {
    std::fs::symlink_metadata(path).map(|m| Metadata::from_std(&m))
}
