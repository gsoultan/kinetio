//! What UDP and Unix datagram sockets have in common.

use super::tries::Tries;
use crate::buf::IoBufMut;
use crate::driver::Op;
use crate::runtime::count_messages;
use crate::sys::uring::*;
use crate::BufResult;

/// Receive one datagram from the connected peer of `fd`.
pub(super) async fn recv<B: IoBufMut>(fd: i32, tries: &Tries, buf: B) -> BufResult<usize, B> {
    let op = tries.receive(|tried| {
        Op::submit_tried(buf, tried, |buf, _| {
            let init = buf.bytes_init();
            let mut sqe = io_uring_sqe::new(IORING_OP_RECV, fd);
            // SAFETY: `init <= bytes_total`, so the pointer stays within (or one past) the
            // buffer.
            sqe.addr = unsafe { buf.stable_mut_ptr().add(init) } as u64;
            sqe.len = (buf.bytes_total() - init).min(u32::MAX as usize) as u32;
            sqe
        })
    });
    let (c, mut buf) = op.await;
    match c.result() {
        Ok(n) => {
            count_messages(1);
            let init = buf.bytes_init();
            // SAFETY: the kernel wrote `n` bytes right after the initialised part, and `n`
            // is at most the room we offered.
            unsafe { buf.set_init(init + n as usize) };
            (Ok(n as usize), buf)
        }
        Err(e) => (Err(e), buf),
    }
}
