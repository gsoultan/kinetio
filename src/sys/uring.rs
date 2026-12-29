//! io_uring ABI (include/uapi/linux/io_uring.h).
//!
//! Every backend describes operations as io_uring submission entries, so
//! these definitions are compiled on every platform: on Linux they are what
//! the kernel reads, elsewhere they are kinetio's own description of an
//! operation, which the kqueue and IOCP backends carry out.

#![allow(
    dead_code,
    non_camel_case_types,
    missing_docs,
    missing_debug_implementations
)]

#[cfg(target_os = "linux")]
pub use super::linux::uring_sys::*;

pub const IORING_SETUP_CLAMP: u32 = 1 << 4;
pub const IORING_SETUP_SUBMIT_ALL: u32 = 1 << 7;
pub const IORING_SETUP_COOP_TASKRUN: u32 = 1 << 8;
pub const IORING_SETUP_TASKRUN_FLAG: u32 = 1 << 9;
pub const IORING_SETUP_SINGLE_ISSUER: u32 = 1 << 12;
pub const IORING_SETUP_DEFER_TASKRUN: u32 = 1 << 13;

pub const IORING_FEAT_SINGLE_MMAP: u32 = 1 << 0;
pub const IORING_FEAT_NODROP: u32 = 1 << 1;
pub const IORING_FEAT_EXT_ARG: u32 = 1 << 8;

pub const IORING_ENTER_GETEVENTS: u32 = 1 << 0;
pub const IORING_ENTER_EXT_ARG: u32 = 1 << 3;
pub const IORING_ENTER_REGISTERED_RING: u32 = 1 << 4;

pub const IORING_SQ_NEED_WAKEUP: u32 = 1 << 0;
pub const IORING_SQ_CQ_OVERFLOW: u32 = 1 << 1;
pub const IORING_SQ_TASKRUN: u32 = 1 << 2;

pub const IORING_OFF_SQ_RING: u64 = 0;
pub const IORING_OFF_CQ_RING: u64 = 0x8000000;
pub const IORING_OFF_SQES: u64 = 0x10000000;

pub const IORING_REGISTER_BUFFERS: u32 = 0;
pub const IORING_REGISTER_RING_FDS: u32 = 20;
pub const IORING_UNREGISTER_RING_FDS: u32 = 21;
pub const IORING_REGISTER_PBUF_RING: u32 = 22;
pub const IORING_UNREGISTER_PBUF_RING: u32 = 23;

pub const IOSQE_ASYNC: u8 = 1 << 4;
pub const IOSQE_BUFFER_SELECT: u8 = 1 << 5;
pub const IOSQE_CQE_SKIP_SUCCESS: u8 = 1 << 6;

/// `sqe.ioprio` for send/recv: arm the poll before trying (5.19+).
/// `sqe.ioprio` for `IORING_OP_SEND_ZC`: `buf_index` names a registered buffer.
pub const IORING_RECVSEND_FIXED_BUF: u16 = 1 << 2;
pub const IORING_RECVSEND_POLL_FIRST: u16 = 1 << 0;

/// `sqe.ioprio` for `IORING_OP_ACCEPT`: keep accepting (5.19+).
pub const IORING_ACCEPT_MULTISHOT: u16 = 1 << 0;
/// `sqe.ioprio` for `IORING_OP_RECV`: keep receiving (6.0+).
pub const IORING_RECV_MULTISHOT: u16 = 1 << 1;

/// The CQE carries a provided-buffer id in its upper 16 flag bits.
pub const IORING_CQE_F_BUFFER: u32 = 1 << 0;
/// More CQEs will follow for this request.
pub const IORING_CQE_F_MORE: u32 = 1 << 1;
pub const IORING_CQE_BUFFER_SHIFT: u32 = 16;
/// A zero-copy notification: the kernel no longer reads the buffer.
pub const IORING_CQE_F_NOTIF: u32 = 1 << 3;
/// Zero-copy send (6.0+). Posts the result, then a notification.
pub const IORING_OP_SEND_ZC: u8 = 47;
/// `statx` (5.6+).
pub const IORING_OP_STATX: u8 = 21;
/// The provided buffer is only partly used; more data will follow in it.
pub const IORING_CQE_F_BUF_MORE: u32 = 1 << 4;
/// Buffer ring flag: consume buffers incrementally (6.12+).
pub const IOU_PBUF_RING_INC: u16 = 2;

pub const IORING_OP_NOP: u8 = 0;
pub const IORING_OP_FSYNC: u8 = 3;
pub const IORING_OP_POLL_ADD: u8 = 6;
pub const POLLIN: u32 = 0x001;
pub const POLLOUT: u32 = 0x004;
pub const IORING_OP_SENDMSG: u8 = 9;
pub const IORING_OP_RECVMSG: u8 = 10;
pub const IORING_OP_OPENAT: u8 = 18;
/// `sync_file_range` (5.2+).
pub const IORING_OP_SYNC_FILE_RANGE: u8 = 8;
/// `fallocate` (5.6+).
pub const IORING_OP_FALLOCATE: u8 = 17;
/// `renameat2` and `unlinkat` (5.11+).
pub const IORING_OP_RENAMEAT: u8 = 35;
pub const IORING_OP_UNLINKAT: u8 = 36;
/// `mkdirat` (5.15+).
pub const IORING_OP_MKDIRAT: u8 = 37;
/// `fsync` flag: data only (`fdatasync`).
pub const IORING_FSYNC_DATASYNC: u32 = 1;
pub const IORING_OP_READ_FIXED: u8 = 4;
pub const IORING_OP_WRITE_FIXED: u8 = 5;
pub const IORING_OP_TIMEOUT: u8 = 11;
pub const IORING_OP_ACCEPT: u8 = 13;
pub const IORING_OP_ASYNC_CANCEL: u8 = 14;
pub const IORING_OP_CONNECT: u8 = 16;
pub const IORING_OP_CLOSE: u8 = 19;
pub const IORING_OP_READ: u8 = 22;
pub const IORING_OP_WRITE: u8 = 23;
pub const IORING_OP_SEND: u8 = 26;
pub const IORING_OP_RECV: u8 = 27;

#[repr(C)]
#[derive(Default, Clone, Copy)]
pub struct io_sqring_offsets {
    pub head: u32,
    pub tail: u32,
    pub ring_mask: u32,
    pub ring_entries: u32,
    pub flags: u32,
    pub dropped: u32,
    pub array: u32,
    pub resv1: u32,
    pub user_addr: u64,
}

#[repr(C)]
#[derive(Default, Clone, Copy)]
pub struct io_cqring_offsets {
    pub head: u32,
    pub tail: u32,
    pub ring_mask: u32,
    pub ring_entries: u32,
    pub overflow: u32,
    pub cqes: u32,
    pub flags: u32,
    pub resv1: u32,
    pub user_addr: u64,
}

#[repr(C)]
#[derive(Default, Clone, Copy)]
pub struct io_uring_params {
    pub sq_entries: u32,
    pub cq_entries: u32,
    pub flags: u32,
    pub sq_thread_cpu: u32,
    pub sq_thread_idle: u32,
    pub features: u32,
    pub wq_fd: u32,
    pub resv: [u32; 3],
    pub sq_off: io_sqring_offsets,
    pub cq_off: io_cqring_offsets,
}

/// Submission queue entry, 64 bytes.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct io_uring_sqe {
    pub opcode: u8,
    pub flags: u8,
    pub ioprio: u16,
    pub fd: i32,
    pub off: u64,
    pub addr: u64,
    pub len: u32,
    pub op_flags: u32,
    pub user_data: u64,
    pub buf_index: u16,
    pub personality: u16,
    pub file_index: u32,
    pub addr3: u64,
    pub pad2: u64,
}

impl io_uring_sqe {
    #[inline(always)]
    pub const fn new(opcode: u8, fd: i32) -> Self {
        io_uring_sqe {
            opcode,
            flags: 0,
            ioprio: 0,
            fd,
            off: 0,
            addr: 0,
            len: 0,
            op_flags: 0,
            user_data: 0,
            buf_index: 0,
            personality: 0,
            file_index: 0,
            addr3: 0,
            pad2: 0,
        }
    }
}

/// Completion queue entry, 16 bytes.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct io_uring_cqe {
    pub user_data: u64,
    pub res: i32,
    pub flags: u32,
}

#[repr(C)]
pub struct kernel_timespec {
    pub tv_sec: i64,
    pub tv_nsec: i64,
}

#[repr(C)]
pub struct io_uring_getevents_arg {
    pub sigmask: u64,
    pub sigmask_sz: u32,
    pub min_wait_usec: u32,
    pub ts: u64,
}

#[repr(C)]
pub struct io_uring_rsrc_update {
    pub offset: u32,
    pub resv: u32,
    pub data: u64,
}

#[repr(C)]
pub struct iovec {
    pub iov_base: *mut u8,
    pub iov_len: usize,
}

/// One entry of a provided-buffer ring. The ring's tail lives in the
/// `resv` field of entry 0.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct io_uring_buf {
    pub addr: u64,
    pub len: u32,
    pub bid: u16,
    pub resv: u16,
}

#[repr(C)]
pub struct io_uring_buf_reg {
    pub ring_addr: u64,
    pub ring_entries: u32,
    pub bgid: u16,
    pub flags: u16,
    pub resv: [u64; 3],
}

const _: () = assert!(std::mem::size_of::<io_uring_buf>() == 16);
const _: () = assert!(std::mem::size_of::<io_uring_buf_reg>() == 40);
const _: () = assert!(std::mem::size_of::<io_uring_sqe>() == 64);
const _: () = assert!(std::mem::size_of::<io_uring_cqe>() == 16);
const _: () = assert!(std::mem::size_of::<io_uring_params>() == 120);
