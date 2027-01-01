//! Read and write on connected stream sockets (TCP and Unix).

use std::cell::Cell;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::buf::{IoBuf, IoBufMut};
use crate::driver::Op;
use crate::sys::{self, uring::*};
use crate::BufResult;

/// Read into the uninitialised tail of `buf` (for a `Vec`, from `len()` up
/// to `capacity()`). Returns the bytes read; 0 means end of stream.
pub(crate) async fn read<B: IoBufMut>(
    fd: i32,
    drained: &Cell<bool>,
    buf: B,
) -> BufResult<usize, B> {
    let poll_first = if drained.get() {
        IORING_RECVSEND_POLL_FIRST
    } else {
        0
    };
    let mut want = 0usize;
    let op = Op::submit(buf, |buf, _| {
        let init = buf.bytes_init();
        // SAFETY: `init <= bytes_total`, so the pointer stays within (or one past) the buffer.
        let ptr = unsafe { buf.stable_mut_ptr().add(init) };
        let len = (buf.bytes_total() - init).min(u32::MAX as usize) as u32;
        want = len as usize;
        match buf.fixed_index() {
            Some(index) => {
                let mut sqe = io_uring_sqe::new(IORING_OP_READ_FIXED, fd);
                sqe.addr = ptr as u64;
                sqe.len = len;
                sqe.buf_index = index;
                sqe
            }
            None => {
                let mut sqe = io_uring_sqe::new(IORING_OP_RECV, fd);
                sqe.addr = ptr as u64;
                sqe.len = len;
                sqe.ioprio = poll_first;
                sqe
            }
        }
    });
    let (c, mut buf) = op.await;
    match c.result() {
        Ok(n) => {
            crate::runtime::count_bytes(n as usize);
            // A short read means the socket is (very likely) empty now.
            drained.set((n as usize) < want);
            let init = buf.bytes_init();
            // SAFETY: the kernel wrote `n` bytes right after the initialised part, and `n` is
            // at most the room we offered.
            unsafe { buf.set_init(init + n as usize) };
            (Ok(n as usize), buf)
        }
        Err(e) => (Err(e), buf),
    }
}

/// Write the initialised part of `buf` from `offset` once.
pub(crate) async fn write_at<B: IoBuf>(fd: i32, buf: B, offset: usize) -> BufResult<usize, B> {
    let op = Op::submit(buf, |buf, _| {
        // SAFETY: callers pass `offset <= bytes_init`, so the pointer stays within (or one
        // past) the buffer.
        let ptr = unsafe { buf.stable_ptr().add(offset) };
        let len = (buf.bytes_init() - offset).min(u32::MAX as usize) as u32;
        match buf.fixed_index() {
            Some(index) => {
                let mut sqe = io_uring_sqe::new(IORING_OP_WRITE_FIXED, fd);
                sqe.addr = ptr as u64;
                sqe.len = len;
                sqe.buf_index = index;
                sqe
            }
            None => {
                let mut sqe = io_uring_sqe::new(IORING_OP_SEND, fd);
                sqe.addr = ptr as u64;
                sqe.len = len;
                sqe.op_flags = sys::MSG_NOSIGNAL;
                sqe
            }
        }
    });
    let (c, buf) = op.await;
    (c.result().map(sent), buf)
}

/// `n` bytes were sent.
fn sent(n: u32) -> usize {
    crate::runtime::count_bytes(n as usize);
    n as usize
}

/// Set once the kernel turns down zero-copy send (too old, or a socket type
/// that does not support it); later calls go straight to a plain send.
static ZC_UNSUPPORTED: AtomicBool = AtomicBool::new(false);

/// Write the initialised part of `buf` from `offset` once, without copying it
/// into the kernel. Completes only after the kernel has let go of the buffer,
/// so `buf` is safe to reuse when it comes back. Falls back to a copying send
/// where zero-copy is unavailable.
pub(crate) async fn write_zc_at<B: IoBuf>(fd: i32, buf: B, offset: usize) -> BufResult<usize, B> {
    if ZC_UNSUPPORTED.load(Ordering::Relaxed) {
        return write_at(fd, buf, offset).await;
    }
    let op = Op::submit(buf, |buf, _| {
        // SAFETY: `offset` never exceeds `bytes_init()` (callers stay within
        // what is written), so the pointer stays inside the buffer.
        let ptr = unsafe { buf.stable_ptr().add(offset) };
        let len = (buf.bytes_init() - offset).min(u32::MAX as usize) as u32;
        let mut sqe = io_uring_sqe::new(IORING_OP_SEND_ZC, fd);
        sqe.addr = ptr as u64;
        sqe.len = len;
        sqe.op_flags = sys::MSG_NOSIGNAL;
        if let Some(index) = buf.fixed_index() {
            sqe.ioprio = IORING_RECVSEND_FIXED_BUF;
            sqe.buf_index = index;
        }
        sqe
    });
    let (c, buf) = op.await;
    match c.result() {
        Err(e) if matches!(e.raw_os_error(), Some(sys::EINVAL) | Some(sys::EOPNOTSUPP)) => {
            ZC_UNSUPPORTED.store(true, Ordering::Relaxed);
            write_at(fd, buf, offset).await
        }
        r => (r.map(sent), buf),
    }
}

/// Write all of the initialised part of `buf` with zero-copy sends.
pub(crate) async fn write_all_zc<B: IoBuf>(fd: i32, mut buf: B) -> BufResult<(), B> {
    let total = buf.bytes_init();
    let mut done = 0;
    while done < total {
        let (r, b) = write_zc_at(fd, buf, done).await;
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

/// Write all of the initialised part of `buf`.
pub(crate) async fn write_all<B: IoBuf>(fd: i32, mut buf: B) -> BufResult<(), B> {
    let total = buf.bytes_init();
    let mut done = 0;
    while done < total {
        let (r, b) = write_at(fd, buf, done).await;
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

pub(crate) fn shutdown(fd: i32, how: std::net::Shutdown) -> io::Result<()> {
    let how = match how {
        std::net::Shutdown::Read => sys::SHUT_RD,
        std::net::Shutdown::Write => sys::SHUT_WR,
        std::net::Shutdown::Both => sys::SHUT_RDWR,
    };
    sys::shutdown(fd, how)
}
