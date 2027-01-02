//! Read and write on connected stream sockets (TCP and Unix).

use std::cell::Cell;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};

use super::tries::Tries;
use crate::buf::{IoBuf, IoBufMut};
use crate::driver::Op;
use crate::runtime;
use crate::sys::{self, uring::*};
use crate::BufResult;

/// What a stream socket knows about its reads.
#[derive(Debug, Default)]
pub(super) struct Reads {
    /// The last one left the socket empty, so the next one may have to wait.
    drained: Cell<bool>,
    /// Whether the next one is worth a try nevertheless.
    tries: Tries,
}

#[cfg(test)]
thread_local! {
    /// How many reads asked io_uring to wait for data before they try.
    static WAITED_FIRST: Cell<usize> = const { Cell::new(0) };
}

/// Read into the uninitialised tail of `buf` (for a `Vec`, from `len()` up
/// to `capacity()`). Returns the bytes read; 0 means end of stream.
pub(crate) async fn read<B: IoBufMut>(fd: i32, reads: &Reads, buf: B) -> BufResult<usize, B> {
    // If the socket was empty after the last read, have io_uring wait for data
    // before it tries, unless the last reads found some again at once.
    let tried = reads.drained.get() && reads.tries.wanted();
    let poll_first = if reads.drained.get() && !tried {
        #[cfg(test)]
        WAITED_FIRST.with(|n| n.set(n.get() + 1));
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
    if tried {
        // In vain, unless it turns out otherwise. So a read that is given up
        // counts as well.
        reads.tries.note(false);
    }
    let (c, mut buf) = op.await;
    if tried && c.at_once() {
        reads.tries.note(true);
    }
    match c.result() {
        Ok(n) => {
            runtime::count_bytes(n as usize);
            // A short read means the socket is (very likely) empty now.
            reads.drained.set((n as usize) < want);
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
///
/// On io_uring this goes through the ring, because a busy core has other
/// requests that share the call into the kernel, and finds more of them when it
/// comes back. A core with nothing else to do would make that call for this one,
/// pick up the result, and make another one to wait. So it sends with a system
/// call. What follows a write that found no room has to wait, and does so in the
/// ring.
pub(crate) async fn write_at<B: IoBuf>(fd: i32, buf: B, offset: usize) -> BufResult<usize, B> {
    let now = offset == 0 && runtime::nothing_else();
    let (op, _) = Op::submit_tried(buf, now, |buf, _| {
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
    runtime::count_bytes(n as usize);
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

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use crate::net::UnixStream;
    use crate::{spawn, Builder, DriverKind};
    use std::rc::Rc;
    use std::time::Duration;

    /// Read 1,000 messages, one by one, on a core that is never idle. Each is
    /// there `before` the read starts, or comes while it waits. Returns how
    /// many reads waited before they tried. `None` without io_uring.
    fn waited_first(before: bool) -> Option<usize> {
        let rt = Builder::new().driver(DriverKind::IoUring).build().ok()?;
        rt.block_on(async {
            let busy = spawn(async {
                loop {
                    crate::yield_now().await;
                }
            });
            let (a, b) = UnixStream::pair().unwrap();
            let a = Rc::new(a);
            let mut buf = Vec::with_capacity(100);
            let start = WAITED_FIRST.with(Cell::get);
            for _ in 0..1000 {
                buf.clear();
                let other = a.clone();
                let write = async move { other.write_all(b"hello".to_vec()).await.0.unwrap() };
                if before {
                    write.await;
                } else {
                    spawn(async {
                        // A few passes of the scheduler, each of up to 64 turns.
                        for _ in 0..200 {
                            crate::yield_now().await;
                        }
                        write.await;
                    });
                }
                let (n, filled) = b.read(buf).await;
                assert_eq!(n.unwrap(), 5);
                buf = filled;
            }
            busy.abort();
            Some(WAITED_FIRST.with(Cell::get) - start)
        })
    }

    /// Whoever finds data each time does without the detour. Whoever has to
    /// wait each time does not try in vain.
    #[test]
    fn reads_go_by_what_earlier_ones_found() {
        let Some(waited) = waited_first(true) else {
            return;
        };
        assert!(waited < 10, "{waited} of 1000 with the data there");
        let waited = waited_first(false).unwrap();
        assert!(waited > 950, "{waited} of 1000 with the data to come");
    }

    /// A read that is given up has found nothing either.
    #[test]
    fn reads_that_are_given_up_count() {
        let Ok(rt) = Builder::new().driver(DriverKind::IoUring).build() else {
            return;
        };
        rt.block_on(async {
            let (a, b) = UnixStream::pair().unwrap();
            a.write_all(b"hello".to_vec()).await.0.unwrap();
            let (n, _) = b.read(Vec::with_capacity(100)).await;
            assert_eq!(n.unwrap(), 5);
            let start = WAITED_FIRST.with(Cell::get);
            for _ in 0..1000 {
                let read = b.read(Vec::with_capacity(100));
                assert!(crate::time::timeout(Duration::ZERO, read).await.is_err());
            }
            let waited = WAITED_FIRST.with(Cell::get) - start;
            assert!(waited > 950, "{waited} of 1000");
        });
    }
}
