//! Files through io_uring.
//!
//! Reads and writes are positioned (`read_at`, `write_at`), so one `File`
//! can serve many concurrent operations without a shared cursor. On the
//! epoll backend, file operations run directly on the core (regular files
//! are always "ready"); a page-cache hit costs the same as a syscall, but
//! a read from a cold disk blocks the core for its duration.

use std::ffi::CString;
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, IntoRawFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::path::Path;

use crate::buf::{IoBuf, IoBufMut};
use crate::driver::{close_fd, Op};
use crate::sys::{self, uring::*};
use crate::BufResult;

/// An open file. Closed through the ring when dropped.
#[derive(Debug)]
pub struct File {
    fd: i32,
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
    pub fn mode(&mut self, mode: u32) -> &mut Self {
        self.mode = mode;
        self
    }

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
    pub async fn open(&self, path: impl AsRef<Path>) -> io::Result<File> {
        let flags = self.flags()?;
        let mode = self.mode;
        let path = CString::new(path.as_ref().as_os_str().as_bytes())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "path contains a NUL"))?;
        let op = Op::submit(path, |path, slot| {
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

    /// Flush data and metadata to the device.
    pub async fn sync_all(&self) -> io::Result<()> {
        self.fsync(0).await
    }

    /// Flush data (and only the metadata needed to read it back).
    pub async fn sync_data(&self) -> io::Result<()> {
        self.fsync(IORING_FSYNC_DATASYNC).await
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

impl AsRawFd for File {
    fn as_raw_fd(&self) -> RawFd {
        self.fd
    }
}

impl FromRawFd for File {
    unsafe fn from_raw_fd(fd: RawFd) -> Self {
        File { fd }
    }
}

impl IntoRawFd for File {
    fn into_raw_fd(mut self) -> RawFd {
        std::mem::replace(&mut self.fd, -1)
    }
}

impl From<std::fs::File> for File {
    fn from(f: std::fs::File) -> Self {
        File {
            fd: f.into_raw_fd(),
        }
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
