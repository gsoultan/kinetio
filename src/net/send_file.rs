//! `TcpStream::send_file`.

use std::cell::Cell;

use super::Fd;
use crate::fs::File;
use crate::BufResult;

/// How much is read at a time where the kernel does not do it all.
const PIECE: u64 = 64 << 10;

#[cfg(target_os = "linux")]
pub(super) async fn send_file(socket: &Fd, file: File, pos: u64, len: u64) -> BufResult<u64, File> {
    use std::io::ErrorKind::{Interrupted, TimedOut, WouldBlock};
    use std::os::fd::AsRawFd;

    use crate::driver::Op;
    use crate::sys::{self, uring::*};

    /// How long a pool thread waits for a receiver to make room before it
    /// gives up its thread. The kernel rounds this up to a clock tick.
    const PATIENCE: i64 = 1000;

    if len == 0 {
        return (Ok(0), file);
    }
    let fd = socket.0;
    let mut file = file;
    // Wait for room here and not on a pool thread, of which slow receivers
    // could otherwise take up any number. The epoll backend knows about room
    // only once a send has failed for the lack of it.
    let mut wait = crate::runtime::try_with_driver(|d| d.level_poll()).unwrap_or(false);
    loop {
        if std::mem::replace(&mut wait, true) {
            let room = Op::submit((), |_, _| {
                let mut sqe = io_uring_sqe::new(IORING_OP_POLL_ADD, fd);
                sqe.op_flags = POLLOUT;
                sqe
            });
            if let Err(e) = room.await.0.result() {
                return (Err(e), file);
            }
        }
        // The pool thread gets its own descriptor: if this future is
        // dropped, the caller's may be closed and its number used again.
        let own = match sys::dup(fd) {
            Ok(own) => Fd(own),
            Err(e) => return (Err(e), file),
        };
        let (sent, back) = crate::spawn_blocking(move || {
            // Has no effect where sockets do not block.
            let sent = sys::set_send_timeout(own.0, PATIENCE).and_then(|()| {
                let sent = sys::sendfile(own.0, file.as_raw_fd(), pos, len.min(1 << 30) as usize);
                let _ = sys::set_send_timeout(own.0, 0);
                sent
            });
            (sent, file)
        })
        .await;
        file = back;
        match sent {
            Ok(n) => {
                // The wait used up what the epoll backend knew.
                crate::runtime::try_with_driver(|d| d.set_writable(fd));
                return (Ok(n as u64), file);
            }
            Err(e) if matches!(e.kind(), Interrupted | WouldBlock | TimedOut) => {}
            Err(e) if matches!(e.raw_os_error(), Some(sys::EINVAL | sys::ENOSYS)) => {
                return copy(socket, file, pos, len).await;
            }
            Err(e) => return (Err(e), file),
        }
    }
}

#[cfg(not(target_os = "linux"))]
pub(super) async fn send_file(socket: &Fd, file: File, pos: u64, len: u64) -> BufResult<u64, File> {
    copy(socket, file, pos, len).await
}

thread_local! {
    /// The buffer of the last [`copy`], for the next one.
    static SPARE: Cell<Vec<u8>> = const { Cell::new(Vec::new()) };
}

/// The same with a buffer.
async fn copy(socket: &Fd, file: File, pos: u64, len: u64) -> BufResult<u64, File> {
    let len = len.min(PIECE) as usize;
    let mut buf = SPARE.try_with(Cell::take).unwrap_or_default();
    buf.clear();
    buf.reserve_exact(PIECE as usize);
    let (read, mut buf) = file.read_at(buf, pos).await;
    if let Err(e) = read {
        return (Err(e), file);
    }
    buf.truncate(len);
    let sent = buf.len() as u64;
    let (result, buf) = super::stream::write_all(socket.0, buf).await;
    let _ = SPARE.try_with(|spare| spare.set(buf));
    (result.map(|()| sent), file)
}
