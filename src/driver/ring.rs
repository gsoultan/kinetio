//! A minimal io_uring instance: setup, mmap, submission and completion rings.

use std::io;
use std::ptr;
use std::sync::atomic::{AtomicU32, Ordering::*};
use std::time::Duration;

use crate::sys::{self, uring::*};

pub(crate) struct Ring {
    fd: i32,
    /// What to pass to `io_uring_enter`: the ring fd, or its registered index.
    enter_fd: i32,
    enter_flags: u32,
    setup_flags: u32,

    // Submission queue.
    sq_khead: *const AtomicU32,
    sq_ktail: *const AtomicU32,
    sq_kflags: *const AtomicU32,
    sq_mask: u32,
    sq_entries: u32,
    sqes: *mut io_uring_sqe,
    /// Tail we have filled up to; published to the kernel before each enter.
    sq_tail: u32,

    // Completion queue.
    cq_khead: *const AtomicU32,
    cq_ktail: *const AtomicU32,
    cq_mask: u32,
    cqes: *const io_uring_cqe,

    maps: [(*mut u8, usize); 3],

    /// Pretend every `io_uring_enter` fails with this error.
    #[cfg(test)]
    pub(super) fail_with: Option<i32>,
}

impl Ring {
    /// Create a ring tuned for a single thread: one issuer, deferred task
    /// work and cooperative task running, which avoid inter-processor
    /// interrupts and keep completion work on this core. Falls back to plainer
    /// setups on older kernels.
    pub(crate) fn new(entries: u32) -> io::Result<Ring> {
        let attempts = [
            IORING_SETUP_SINGLE_ISSUER | IORING_SETUP_DEFER_TASKRUN | IORING_SETUP_TASKRUN_FLAG,
            IORING_SETUP_COOP_TASKRUN | IORING_SETUP_TASKRUN_FLAG,
            0,
        ];
        let mut last = io::Error::from_raw_os_error(sys::EINVAL);
        for flags in attempts {
            let mut p = io_uring_params {
                flags: flags | IORING_SETUP_CLAMP | IORING_SETUP_SUBMIT_ALL,
                ..Default::default()
            };
            match setup(entries, &mut p) {
                // SAFETY: `fd` is a ring the kernel just set up, and `p` is the parameter block
                // it filled in for it.
                Ok(fd) => return unsafe { Self::map(fd, p) },
                Err(e) if e.raw_os_error() == Some(sys::EINVAL) => last = e,
                Err(e) => return Err(e),
            }
        }
        Err(last)
    }

    /// Map the rings of a freshly set-up io_uring instance.
    ///
    /// # Safety
    /// `fd` must be an io_uring fd and `p` the parameters `io_uring_setup`
    /// returned for it; the ring takes ownership of `fd`.
    unsafe fn map(fd: i32, p: io_uring_params) -> io::Result<Ring> {
        // SAFETY: the caller upholds this function's safety contract.
        unsafe {
            let fail = |e| {
                sys::close(fd);
                e
            };
            if p.features & IORING_FEAT_EXT_ARG == 0 {
                sys::close(fd);
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "kinetio needs io_uring with IORING_FEAT_EXT_ARG (Linux 5.11 or newer)",
                ));
            }
            let sq_len = p.sq_off.array as usize + p.sq_entries as usize * 4;
            let cq_len = p.cq_off.cqes as usize
                + p.cq_entries as usize * std::mem::size_of::<io_uring_cqe>();
            let single = p.features & IORING_FEAT_SINGLE_MMAP != 0;
            let (sq_len, cq_len) = if single {
                (sq_len.max(cq_len), sq_len.max(cq_len))
            } else {
                (sq_len, cq_len)
            };
            let rw = sys::PROT_READ | sys::PROT_WRITE;
            let flags = sys::MAP_SHARED | sys::MAP_POPULATE;

            let sq_ptr = sys::mmap(sq_len, rw, flags, fd, IORING_OFF_SQ_RING).map_err(fail)?;
            let cq_ptr = if single {
                sq_ptr
            } else {
                match sys::mmap(cq_len, rw, flags, fd, IORING_OFF_CQ_RING) {
                    Ok(p) => p,
                    Err(e) => {
                        sys::munmap(sq_ptr, sq_len);
                        return Err(fail(e));
                    }
                }
            };
            let sqe_len = p.sq_entries as usize * std::mem::size_of::<io_uring_sqe>();
            let sqes = match sys::mmap(sqe_len, rw, flags, fd, IORING_OFF_SQES) {
                Ok(p) => p,
                Err(e) => {
                    sys::munmap(sq_ptr, sq_len);
                    if !single {
                        sys::munmap(cq_ptr, cq_len);
                    }
                    return Err(fail(e));
                }
            };

            let at = |base: *mut u8, off: u32| base.add(off as usize);
            let sq_mask = *(at(sq_ptr, p.sq_off.ring_mask) as *const u32);
            let cq_mask = *(at(cq_ptr, p.cq_off.ring_mask) as *const u32);

            // Identity-map the indirection array once; we always fill SQEs in order.
            let array = at(sq_ptr, p.sq_off.array) as *mut u32;
            for i in 0..p.sq_entries {
                *array.add(i as usize) = i;
            }

            let sq_ktail = at(sq_ptr, p.sq_off.tail) as *const AtomicU32;
            let mut ring = Ring {
                fd,
                enter_fd: fd,
                enter_flags: 0,
                setup_flags: p.flags,
                sq_khead: at(sq_ptr, p.sq_off.head) as *const AtomicU32,
                sq_ktail,
                sq_kflags: at(sq_ptr, p.sq_off.flags) as *const AtomicU32,
                sq_mask,
                sq_entries: p.sq_entries,
                sqes: sqes as *mut io_uring_sqe,
                sq_tail: (*sq_ktail).load(Relaxed),
                cq_khead: at(cq_ptr, p.cq_off.head) as *const AtomicU32,
                cq_ktail: at(cq_ptr, p.cq_off.tail) as *const AtomicU32,
                cq_mask,
                cqes: at(cq_ptr, p.cq_off.cqes) as *const io_uring_cqe,
                maps: [
                    (sq_ptr, sq_len),
                    (if single { ptr::null_mut() } else { cq_ptr }, cq_len),
                    (sqes, sqe_len),
                ],
                #[cfg(test)]
                fail_with: None,
            };
            ring.register_ring_fd();
            Ok(ring)
        }
    }

    /// Register the ring fd with itself so each `io_uring_enter` skips the
    /// file-table lookup (Linux 5.18+). Optional.
    fn register_ring_fd(&mut self) {
        let upd = io_uring_rsrc_update {
            offset: u32::MAX,
            resv: 0,
            data: self.fd as u64,
        };
        // SAFETY: `upd` is a live local `io_uring_rsrc_update`, and we pass a count of 1.
        let r = unsafe {
            register(
                self.fd,
                IORING_REGISTER_RING_FDS,
                &upd as *const _ as *const u8,
                1,
            )
        };
        if matches!(r, Ok(1)) {
            self.enter_fd = upd.offset as i32;
            self.enter_flags = IORING_ENTER_REGISTERED_RING;
        }
    }

    /// Give the thread's place for a registered ring back. The kernel has 16
    /// per thread, and keeps a ring alive in its place after the ring's fd is
    /// closed.
    fn unregister_ring_fd(&mut self) {
        if self.enter_flags & IORING_ENTER_REGISTERED_RING == 0 {
            return;
        }
        let upd = io_uring_rsrc_update {
            offset: self.enter_fd as u32,
            resv: 0,
            data: 0,
        };
        // SAFETY: `upd` is a live local `io_uring_rsrc_update`, and we pass a count of 1.
        let _ = unsafe {
            register(
                self.fd,
                IORING_UNREGISTER_RING_FDS,
                &upd as *const _ as *const u8,
                1,
            )
        };
        self.enter_fd = self.fd;
        self.enter_flags = 0;
    }

    pub(crate) fn fd(&self) -> i32 {
        self.fd
    }

    pub(crate) fn uses_defer_taskrun(&self) -> bool {
        self.setup_flags & IORING_SETUP_DEFER_TASKRUN != 0
    }

    /// Entries filled but not yet seen by the kernel.
    #[inline]
    pub(crate) fn pending(&self) -> u32 {
        self.sq_tail
            // SAFETY: `sq_khead` points into the SQ ring mapping, which lives as long as
            // `self`.
            .wrapping_sub(unsafe { (*self.sq_khead).load(Acquire) })
    }

    /// Queue one SQE. Returns false when the submission ring is full.
    #[inline]
    pub(crate) fn push(&mut self, sqe: &io_uring_sqe) -> bool {
        // SAFETY: as above.
        let head = unsafe { (*self.sq_khead).load(Acquire) };
        if self.sq_tail.wrapping_sub(head) >= self.sq_entries {
            return false;
        }
        // SAFETY: the slot index is masked into `0..sq_entries`, the SQE array is mapped for
        // that many entries, and the check above shows the kernel has consumed that slot.
        unsafe {
            ptr::write(self.sqes.add((self.sq_tail & self.sq_mask) as usize), *sqe);
        }
        self.sq_tail = self.sq_tail.wrapping_add(1);
        true
    }

    #[inline]
    fn kflags(&self) -> u32 {
        // SAFETY: `sq_kflags` points into the SQ ring mapping, which lives as long as `self`.
        unsafe { (*self.sq_kflags).load(Acquire) }
    }

    /// Whether the kernel holds completions or task work that only an
    /// `io_uring_enter` with GETEVENTS will flush.
    #[inline]
    fn needs_getevents(&self) -> bool {
        self.kflags() & (IORING_SQ_TASKRUN | IORING_SQ_CQ_OVERFLOW) != 0
    }

    /// Submit queued entries without waiting. Makes no syscall when there is
    /// nothing to submit and no kernel-side work pending.
    #[inline]
    pub(crate) fn submit(&mut self) -> io::Result<()> {
        let to_submit = self.publish();
        let getevents = self.needs_getevents();
        if to_submit == 0 && !getevents {
            return Ok(());
        }
        // Always pass GETEVENTS: it costs nothing extra in the same syscall,
        // and it makes the kernel run pending task work now. Without it a
        // cancelled request's completion can sit unprocessed and hold up
        // later requests on the same socket (seen with accept on 6.x).
        self.enter(to_submit, 0, IORING_ENTER_GETEVENTS, None)
    }

    /// Submit queued entries and sleep until at least one completion arrives
    /// or `timeout` passes.
    pub(crate) fn submit_and_wait(&mut self, timeout: Option<Duration>) -> io::Result<()> {
        let to_submit = self.publish();
        self.enter(to_submit, 1, IORING_ENTER_GETEVENTS, timeout)
    }

    #[inline]
    fn publish(&mut self) -> u32 {
        // SAFETY: `sq_ktail` points into the SQ ring mapping, which lives as long as `self`;
        // only this thread writes it (`SINGLE_ISSUER`, and `Ring` is `!Send`).
        unsafe { (*self.sq_ktail).store(self.sq_tail, Release) };
        self.pending()
    }

    fn enter(
        &mut self,
        to_submit: u32,
        min_complete: u32,
        flags: u32,
        timeout: Option<Duration>,
    ) -> io::Result<()> {
        let ts;
        let arg;
        let (argp, argsz, extra) = match timeout {
            Some(d) => {
                ts = kernel_timespec {
                    tv_sec: d.as_secs() as i64,
                    tv_nsec: d.subsec_nanos() as i64,
                };
                arg = io_uring_getevents_arg {
                    sigmask: 0,
                    sigmask_sz: 0,
                    min_wait_usec: 0,
                    ts: &ts as *const _ as u64,
                };
                (
                    &arg as *const _ as *const u8,
                    std::mem::size_of::<io_uring_getevents_arg>(),
                    IORING_ENTER_EXT_ARG,
                )
            }
            None => (ptr::null(), 0, 0),
        };
        #[cfg(test)]
        let to_submit = if self.fail_with.is_some() {
            0
        } else {
            to_submit
        };
        // SAFETY: `argp` is null or points to `arg`, whose `ts` points to `ts`; both live until
        // the call returns. `argsz` is `arg`'s size.
        let r = unsafe {
            enter(
                self.enter_fd,
                to_submit,
                min_complete,
                flags | extra | self.enter_flags,
                argp,
                argsz,
            )
        };
        #[cfg(test)]
        let r = match self.fail_with {
            Some(errno) => Err(io::Error::from_raw_os_error(errno)),
            None => r,
        };
        match r {
            Ok(_) => Ok(()),
            Err(e) => match e.raw_os_error() {
                // Timeout, signal, or a full completion queue: all mean "go
                // reap completions and come back".
                Some(sys::ETIME) | Some(sys::EINTR) | Some(sys::EBUSY) | Some(sys::EAGAIN) => {
                    Ok(())
                }
                _ => Err(e),
            },
        }
    }

    /// Visit every available completion, then release them to the kernel.
    #[inline]
    pub(crate) fn reap(&mut self, mut f: impl FnMut(&io_uring_cqe)) -> usize {
        // SAFETY: `cq_khead` and `cq_ktail` point into the CQ ring mapping, which lives as long
        // as `self`.
        let mut head = unsafe { (*self.cq_khead).load(Relaxed) };
        // SAFETY: as above.
        let tail = unsafe { (*self.cq_ktail).load(Acquire) };
        let n = tail.wrapping_sub(head) as usize;
        while head != tail {
            // SAFETY: `head != tail`, so this entry was published by the kernel (Acquire on
            // `tail` above), and the masked index is within the mapped CQE array.
            let cqe = unsafe { &*self.cqes.add((head & self.cq_mask) as usize) };
            f(cqe);
            head = head.wrapping_add(1);
        }
        if n > 0 {
            // SAFETY: as above; storing `head` hands the visited entries back to the kernel.
            unsafe { (*self.cq_khead).store(head, Release) };
        }
        n
    }

    pub(crate) fn has_completions(&self) -> bool {
        // SAFETY: `cq_khead` and `cq_ktail` point into the CQ ring mapping, which lives as long
        // as `self`.
        unsafe { (*self.cq_khead).load(Relaxed) != (*self.cq_ktail).load(Acquire) }
    }

    /// Register fixed buffers (`IORING_REGISTER_BUFFERS`).
    ///
    /// # Safety
    /// The memory each iovec describes must stay valid until the ring closes.
    pub(crate) unsafe fn register_buffers(&self, iovecs: &[iovec]) -> io::Result<()> {
        // SAFETY: the caller upholds this function's safety contract.
        unsafe {
            register(
                self.fd,
                IORING_REGISTER_BUFFERS,
                iovecs.as_ptr() as *const u8,
                iovecs.len() as u32,
            )
            .map(|_| ())
        }
    }

    /// Register a provided-buffer ring (Linux 5.19+).
    ///
    /// # Safety
    /// `addr` must point to `entries` page-aligned, zeroed `io_uring_buf`
    /// entries that stay valid until the ring closes.
    pub(crate) unsafe fn register_buf_ring(
        &self,
        addr: *mut u8,
        entries: u32,
        bgid: u16,
        flags: u16,
    ) -> io::Result<()> {
        // SAFETY: the caller upholds this function's safety contract.
        unsafe {
            let reg = io_uring_buf_reg {
                ring_addr: addr as u64,
                ring_entries: entries,
                bgid,
                flags,
                resv: [0; 3],
            };
            register(
                self.fd,
                IORING_REGISTER_PBUF_RING,
                &reg as *const _ as *const u8,
                1,
            )
            .map(|_| ())
        }
    }
}

impl Drop for Ring {
    fn drop(&mut self) {
        self.unregister_ring_fd();
        // SAFETY: these are the mappings `map` made, each with its own length, unmapped once.
        unsafe {
            for (p, len) in self.maps {
                if !p.is_null() {
                    sys::munmap(p, len);
                }
            }
        }
        sys::close(self.fd);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(cancel_reap_first: bool) -> Option<Vec<(u64, i32)>> {
        // Without io_uring (an old kernel, seccomp, or qemu user mode) there
        // is nothing to test.
        let mut ring = match Ring::new(64) {
            Ok(r) => r,
            Err(e)
                if e.raw_os_error() == Some(sys::ENOSYS)
                    || e.raw_os_error() == Some(sys::EPERM) =>
            {
                return None
            }
            Err(e) => panic!("{e}"),
        };
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = l.local_addr().unwrap();
        use std::os::fd::AsRawFd;
        let lfd = l.as_raw_fd();
        let mut sqe = io_uring_sqe::new(IORING_OP_ACCEPT, lfd);
        sqe.user_data = 1;
        assert!(ring.push(&sqe));
        ring.submit().unwrap();
        std::thread::sleep(Duration::from_millis(10));
        let mut c = io_uring_sqe::new(IORING_OP_ASYNC_CANCEL, -1);
        c.addr = 1;
        c.user_data = 99;
        assert!(ring.push(&c));
        ring.submit().unwrap();
        let mut seen = Vec::new();
        if cancel_reap_first {
            ring.submit_and_wait(Some(Duration::from_millis(50)))
                .unwrap();
            ring.reap(|q| seen.push((q.user_data, q.res)));
        }
        let mut sqe = io_uring_sqe::new(IORING_OP_ACCEPT, lfd);
        sqe.user_data = 2;
        assert!(ring.push(&sqe));
        let cfd = crate::sys::socket(crate::sys::AF_INET, crate::sys::SOCK_STREAM).unwrap();
        let (abuf, alen) = crate::sys::SockAddrBuf::from_std(&addr);
        let mut c = io_uring_sqe::new(IORING_OP_CONNECT, cfd);
        c.addr = abuf.bytes.as_ptr() as u64;
        c.off = alen as u64;
        c.user_data = 3;
        assert!(ring.push(&c));
        ring.submit().unwrap();
        let deadline = std::time::Instant::now() + Duration::from_millis(300);
        while std::time::Instant::now() < deadline && !seen.iter().any(|s| s.0 == 2) {
            ring.submit_and_wait(Some(Duration::from_millis(20)))
                .unwrap();
            ring.reap(|q| seen.push((q.user_data, q.res)));
        }
        Some(seen)
    }

    /// A cancelled accept must not hold up the next accept on the same
    /// listener, whether or not its completion was reaped first.
    #[test]
    fn accept_after_cancel() {
        for reap_first in [true, false] {
            let Some(seen) = run(reap_first) else { return };
            assert!(
                seen.iter().any(|&(ud, res)| ud == 2 && res >= 0),
                "reap_first={reap_first}: {seen:?}"
            );
        }
    }

    /// A thread can register 16 ring fds with the kernel, which keeps each
    /// ring alive until it is unregistered. A runtime that ended must not
    /// keep its place.
    #[test]
    fn closed_rings_make_room_for_new_ones() {
        for i in 0..40 {
            let Ok(ring) = Ring::new(8) else { return };
            if i == 0 && ring.enter_flags == 0 {
                return; // before Linux 5.18
            }
            assert_ne!(ring.enter_flags, 0, "no room to register ring {i}");
        }
    }
}
