//! Windows system interface: Winsock, I/O completion ports, and the few
//! `ntdll` calls needed for socket readiness, declared by hand.
//!
//! The declarations use `raw-dylib` linking, so no import libraries are
//! needed to build, and nothing outside the system DLLs is used.
//!
//! The functions keep the shapes of their Unix counterparts, so the code
//! above `sys` is shared:
//!
//! * A socket or file handle is kept as an `i32`, like a Unix fd. 64-bit
//!   Windows keeps handle values within 32 bits (for interoperability with
//!   32-bit processes) and they sign-extend back; see [`handle`].
//! * Errors are negative Windows error codes where Unix uses `-errno`, and
//!   the "errno" constants below are the matching Winsock or Win32 codes,
//!   so `io::Error::from_raw_os_error` describes them correctly.
//! * Every socket made here is overlapped (for the completion port) and
//!   non-blocking (for the direct `recv`/`send` that `io::PollStream`
//!   makes), so `MSG_DONTWAIT` is not needed and is zero.

// Handles are opaque values the kernel checks, never memory this code
// reads, so passing one to a safe function is not a pointer dereference.
#![allow(clippy::not_unsafe_ptr_arg_deref)]
#![allow(
    dead_code,
    non_camel_case_types,
    non_snake_case,
    missing_docs,
    missing_debug_implementations,
    clippy::missing_safety_doc,
    clippy::upper_case_acronyms
)]

use std::ffi::c_void;
use std::io;
use std::sync::Once;

pub type HANDLE = *mut c_void;
pub type SOCKET = usize;
pub type BOOL = i32;
pub type NTSTATUS = i32;

pub const INVALID_SOCKET: SOCKET = !0;
pub const INVALID_HANDLE_VALUE: HANDLE = -1isize as HANDLE;

/// The handle a kinetio fd stands for.
#[inline(always)]
pub fn handle(fd: i32) -> HANDLE {
    fd as isize as HANDLE
}

/// The socket a kinetio fd stands for.
#[inline(always)]
pub fn sock(fd: i32) -> SOCKET {
    fd as isize as SOCKET
}

/// The kinetio fd for a socket or handle value.
#[inline(always)]
pub fn fd_of(h: usize) -> i32 {
    h as isize as i32
}

#[repr(C)]
pub struct OVERLAPPED {
    pub Internal: usize,
    pub InternalHigh: usize,
    pub Offset: u32,
    pub OffsetHigh: u32,
    pub hEvent: HANDLE,
}

impl OVERLAPPED {
    pub const fn zeroed() -> OVERLAPPED {
        OVERLAPPED {
            Internal: 0,
            InternalHigh: 0,
            Offset: 0,
            OffsetHigh: 0,
            hEvent: std::ptr::null_mut(),
        }
    }
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct OVERLAPPED_ENTRY {
    pub lpCompletionKey: usize,
    pub lpOverlapped: *mut OVERLAPPED,
    pub Internal: usize,
    pub dwNumberOfBytesTransferred: u32,
}

impl OVERLAPPED_ENTRY {
    pub const fn zeroed() -> OVERLAPPED_ENTRY {
        OVERLAPPED_ENTRY {
            lpCompletionKey: 0,
            lpOverlapped: std::ptr::null_mut(),
            Internal: 0,
            dwNumberOfBytesTransferred: 0,
        }
    }
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct WSABUF {
    pub len: u32,
    pub buf: *mut u8,
}

#[repr(C)]
pub struct IO_STATUS_BLOCK {
    pub Status: usize,
    pub Information: usize,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct AFD_POLL_HANDLE_INFO {
    pub Handle: HANDLE,
    pub Events: u32,
    pub Status: NTSTATUS,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct AFD_POLL_INFO {
    pub Timeout: i64,
    pub NumberOfHandles: u32,
    pub Exclusive: u32,
    pub Handles: [AFD_POLL_HANDLE_INFO; 1],
}

impl AFD_POLL_INFO {
    pub const fn zeroed() -> AFD_POLL_INFO {
        AFD_POLL_INFO {
            Timeout: 0,
            NumberOfHandles: 0,
            Exclusive: 0,
            Handles: [AFD_POLL_HANDLE_INFO {
                Handle: std::ptr::null_mut(),
                Events: 0,
                Status: 0,
            }],
        }
    }
}

#[repr(C)]
struct UNICODE_STRING {
    Length: u16,
    MaximumLength: u16,
    Buffer: *const u16,
}

#[repr(C)]
struct OBJECT_ATTRIBUTES {
    Length: u32,
    RootDirectory: HANDLE,
    ObjectName: *const UNICODE_STRING,
    Attributes: u32,
    SecurityDescriptor: *mut c_void,
    SecurityQualityOfService: *mut c_void,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct FILETIME {
    lo: u32,
    hi: u32,
}

#[repr(C)]
struct GUID {
    data1: u32,
    data2: u16,
    data3: u16,
    data4: [u8; 8],
}

const _: () = assert!(std::mem::size_of::<OVERLAPPED>() == 32);
const _: () = assert!(std::mem::size_of::<OVERLAPPED_ENTRY>() == 32);
const _: () = assert!(std::mem::size_of::<AFD_POLL_INFO>() == 32);
const _: () = assert!(std::mem::size_of::<WSABUF>() == 16);

type LPWSAOVERLAPPED_COMPLETION_ROUTINE = *const c_void;

#[link(name = "kernel32", kind = "raw-dylib")]
extern "system" {
    fn CloseHandle(h: HANDLE) -> BOOL;
    fn GetLastError() -> u32;
    pub fn CreateIoCompletionPort(
        file: HANDLE,
        existing: HANDLE,
        key: usize,
        threads: u32,
    ) -> HANDLE;
    pub fn GetQueuedCompletionStatusEx(
        port: HANDLE,
        entries: *mut OVERLAPPED_ENTRY,
        count: u32,
        removed: *mut u32,
        ms: u32,
        alertable: BOOL,
    ) -> BOOL;
    pub fn PostQueuedCompletionStatus(
        port: HANDLE,
        bytes: u32,
        key: usize,
        ov: *mut OVERLAPPED,
    ) -> BOOL;
    pub fn CancelIoEx(h: HANDLE, ov: *mut OVERLAPPED) -> BOOL;
    pub fn SetFileCompletionNotificationModes(h: HANDLE, flags: u8) -> BOOL;
    pub fn ReadFile(h: HANDLE, buf: *mut u8, len: u32, read: *mut u32, ov: *mut OVERLAPPED)
        -> BOOL;
    pub fn WriteFile(
        h: HANDLE,
        buf: *const u8,
        len: u32,
        written: *mut u32,
        ov: *mut OVERLAPPED,
    ) -> BOOL;
    fn FlushFileBuffers(h: HANDLE) -> BOOL;
    fn GetCurrentThread() -> HANDLE;
    fn GetCurrentProcess() -> HANDLE;
    fn SetThreadAffinityMask(thread: HANDLE, mask: usize) -> usize;
    fn GetProcessAffinityMask(
        process: HANDLE,
        process_mask: *mut usize,
        system: *mut usize,
    ) -> BOOL;
    fn GetCurrentProcessorNumber() -> u32;
    fn CreateWaitableTimerExW(
        attrs: *const c_void,
        name: *const u16,
        flags: u32,
        access: u32,
    ) -> HANDLE;
    fn SetWaitableTimer(
        timer: HANDLE,
        due: *const i64,
        period: i32,
        routine: *const c_void,
        arg: *const c_void,
        resume: BOOL,
    ) -> BOOL;
    fn GetNumaProcessorNode(processor: u8, node: *mut u8) -> BOOL;
    fn GetThreadTimes(
        thread: HANDLE,
        creation: *mut FILETIME,
        exit: *mut FILETIME,
        kernel: *mut FILETIME,
        user: *mut FILETIME,
    ) -> BOOL;
    fn QueryThreadCycleTime(thread: HANDLE, cycles: *mut u64) -> BOOL;
    fn GetProcessTimes(
        process: HANDLE,
        creation: *mut FILETIME,
        exit: *mut FILETIME,
        kernel: *mut FILETIME,
        user: *mut FILETIME,
    ) -> BOOL;
}

#[link(name = "ws2_32", kind = "raw-dylib")]
extern "system" {
    fn WSAStartup(version: u16, data: *mut u8) -> i32;
    fn WSAGetLastError() -> i32;
    fn WSASocketW(
        af: i32,
        ty: i32,
        protocol: i32,
        info: *mut c_void,
        group: u32,
        flags: u32,
    ) -> SOCKET;
    fn closesocket(s: SOCKET) -> i32;
    #[link_name = "bind"]
    fn ws_bind(s: SOCKET, name: *const u8, len: i32) -> i32;
    #[link_name = "listen"]
    fn ws_listen(s: SOCKET, backlog: i32) -> i32;
    fn connect(s: SOCKET, name: *const u8, len: i32) -> i32;
    #[link_name = "getsockname"]
    fn ws_getsockname(s: SOCKET, name: *mut u8, len: *mut i32) -> i32;
    #[link_name = "getpeername"]
    fn ws_getpeername(s: SOCKET, name: *mut u8, len: *mut i32) -> i32;
    fn setsockopt(s: SOCKET, level: i32, name: i32, value: *const u8, len: i32) -> i32;
    fn getsockopt(s: SOCKET, level: i32, name: i32, value: *mut u8, len: *mut i32) -> i32;
    fn ioctlsocket(s: SOCKET, cmd: i32, arg: *mut u32) -> i32;
    fn recv(s: SOCKET, buf: *mut u8, len: i32, flags: i32) -> i32;
    fn send(s: SOCKET, buf: *const u8, len: i32, flags: i32) -> i32;
    #[link_name = "shutdown"]
    fn ws_shutdown(s: SOCKET, how: i32) -> i32;
    pub fn WSARecv(
        s: SOCKET,
        bufs: *const WSABUF,
        count: u32,
        received: *mut u32,
        flags: *mut u32,
        ov: *mut OVERLAPPED,
        routine: LPWSAOVERLAPPED_COMPLETION_ROUTINE,
    ) -> i32;
    pub fn WSASend(
        s: SOCKET,
        bufs: *const WSABUF,
        count: u32,
        sent: *mut u32,
        flags: u32,
        ov: *mut OVERLAPPED,
        routine: LPWSAOVERLAPPED_COMPLETION_ROUTINE,
    ) -> i32;
    pub fn WSARecvFrom(
        s: SOCKET,
        bufs: *const WSABUF,
        count: u32,
        received: *mut u32,
        flags: *mut u32,
        from: *mut u8,
        fromlen: *mut i32,
        ov: *mut OVERLAPPED,
        routine: LPWSAOVERLAPPED_COMPLETION_ROUTINE,
    ) -> i32;
    pub fn WSASendTo(
        s: SOCKET,
        bufs: *const WSABUF,
        count: u32,
        sent: *mut u32,
        flags: u32,
        to: *const u8,
        tolen: i32,
        ov: *mut OVERLAPPED,
        routine: LPWSAOVERLAPPED_COMPLETION_ROUTINE,
    ) -> i32;
    fn WSAIoctl(
        s: SOCKET,
        code: u32,
        inbuf: *const c_void,
        inlen: u32,
        outbuf: *mut c_void,
        outlen: u32,
        returned: *mut u32,
        ov: *mut OVERLAPPED,
        routine: LPWSAOVERLAPPED_COMPLETION_ROUTINE,
    ) -> i32;
    pub fn WSAGetOverlappedResult(
        s: SOCKET,
        ov: *const OVERLAPPED,
        transferred: *mut u32,
        wait: BOOL,
        flags: *mut u32,
    ) -> BOOL;
}

#[link(name = "mswsock", kind = "raw-dylib")]
extern "system" {
    pub fn AcceptEx(
        listen: SOCKET,
        accept: SOCKET,
        out: *mut u8,
        receive_len: u32,
        local_len: u32,
        remote_len: u32,
        received: *mut u32,
        ov: *mut OVERLAPPED,
    ) -> BOOL;
}

#[link(name = "ntdll", kind = "raw-dylib")]
extern "system" {
    fn NtCreateFile(
        handle: *mut HANDLE,
        access: u32,
        attrs: *const OBJECT_ATTRIBUTES,
        iosb: *mut IO_STATUS_BLOCK,
        alloc_size: *const i64,
        file_attrs: u32,
        share: u32,
        disposition: u32,
        options: u32,
        ea: *mut c_void,
        ea_len: u32,
    ) -> NTSTATUS;
    pub fn NtDeviceIoControlFile(
        handle: HANDLE,
        event: HANDLE,
        apc: *mut c_void,
        apc_context: *mut c_void,
        iosb: *mut IO_STATUS_BLOCK,
        code: u32,
        inbuf: *mut c_void,
        inlen: u32,
        outbuf: *mut c_void,
        outlen: u32,
    ) -> NTSTATUS;
    pub fn NtCancelIoFileEx(
        handle: HANDLE,
        request: *mut IO_STATUS_BLOCK,
        iosb: *mut IO_STATUS_BLOCK,
    ) -> NTSTATUS;
    fn RtlNtStatusToDosError(status: NTSTATUS) -> u32;
    fn NtCreateWaitCompletionPacket(
        handle: *mut HANDLE,
        access: u32,
        attrs: *const OBJECT_ATTRIBUTES,
    ) -> NTSTATUS;
    fn NtAssociateWaitCompletionPacket(
        packet: HANDLE,
        port: HANDLE,
        target: HANDLE,
        key: *mut c_void,
        apc_context: *mut c_void,
        status: NTSTATUS,
        information: usize,
        already_signaled: *mut u8,
    ) -> NTSTATUS;
    fn NtCancelWaitCompletionPacket(packet: HANDLE, remove_signaled: u8) -> NTSTATUS;
    fn NtQueryInformationFile(
        handle: HANDLE,
        iosb: *mut IO_STATUS_BLOCK,
        info: *mut c_void,
        len: u32,
        class: u32,
    ) -> NTSTATUS;
}

// ---------------------------------------------------------------------------
// Error codes used by the runtime, under their Unix names
// ---------------------------------------------------------------------------

pub const EPERM: i32 = 5; // ERROR_ACCESS_DENIED
pub const ENOENT: i32 = 2; // ERROR_FILE_NOT_FOUND
pub const ENOMEM: i32 = 8; // ERROR_NOT_ENOUGH_MEMORY
pub const EEXIST: i32 = 80; // ERROR_FILE_EXISTS
pub const ENOSYS: i32 = 50; // ERROR_NOT_SUPPORTED
pub const ECANCELED: i32 = 995; // ERROR_OPERATION_ABORTED
pub const EINTR: i32 = 10004; // WSAEINTR
pub const EBADF: i32 = 10009; // WSAEBADF
pub const EINVAL: i32 = 10022; // WSAEINVAL
pub const EAGAIN: i32 = 10035; // WSAEWOULDBLOCK
pub const EINPROGRESS: i32 = 10036; // WSAEINPROGRESS
pub const EALREADY: i32 = 10037; // WSAEALREADY
pub const ENOTSOCK: i32 = 10038; // WSAENOTSOCK
pub const EMSGSIZE: i32 = 10040; // WSAEMSGSIZE
pub const EOPNOTSUPP: i32 = 10045; // WSAEOPNOTSUPP
pub const ENOBUFS: i32 = 10055; // WSAENOBUFS
pub const ENOTCONN: i32 = 10057; // WSAENOTCONN
/// No Windows equivalent is ever returned; never matches.
pub const ESPIPE: i32 = i32::MIN;
pub const ETIME: i32 = 1460; // ERROR_TIMEOUT
pub const EBUSY: i32 = 170; // ERROR_BUSY

pub const ERROR_HANDLE_EOF: i32 = 38;
pub const ERROR_INVALID_PARAMETER: i32 = 87;
pub const ERROR_IO_PENDING: i32 = 997;
pub const ERROR_NOT_FOUND: i32 = 1168;
pub const WSA_IO_PENDING: i32 = 997;

pub const STATUS_SUCCESS: NTSTATUS = 0;
pub const STATUS_PENDING: NTSTATUS = 0x103;
pub const STATUS_CANCELLED: NTSTATUS = 0xC000_0120_u32 as i32;
pub const STATUS_END_OF_FILE: NTSTATUS = 0xC000_0011_u32 as i32;

/// The Win32 error code for an `NTSTATUS` taken from a completed
/// `OVERLAPPED`.
pub fn status_to_error(status: NTSTATUS) -> i32 {
    // SAFETY: a pure conversion.
    unsafe { RtlNtStatusToDosError(status) as i32 }
}

#[inline]
pub fn last_error() -> i32 {
    // SAFETY: reads the calling thread's last-error value.
    unsafe { GetLastError() as i32 }
}

#[inline]
pub fn wsa_error() -> i32 {
    // SAFETY: reads the calling thread's last Winsock error.
    unsafe { WSAGetLastError() }
}

/// `Ok(ret)`, or the Winsock error when `ret` is `SOCKET_ERROR` (-1).
#[inline]
fn wsa_check(ret: i32) -> io::Result<i32> {
    if ret == -1 {
        Err(io::Error::from_raw_os_error(wsa_error()))
    } else {
        Ok(ret)
    }
}

// ---------------------------------------------------------------------------
// Handles, files and the completion port
// ---------------------------------------------------------------------------

pub const FILE_SKIP_COMPLETION_PORT_ON_SUCCESS: u8 = 1;
pub const FILE_SKIP_SET_EVENT_ON_HANDLE: u8 = 2;
/// `CreateFileW` flag for overlapped I/O; used through
/// `std::os::windows::fs::OpenOptionsExt::custom_flags`.
pub const FILE_FLAG_OVERLAPPED: u32 = 0x4000_0000;

/// Close a socket or any other handle. A handle known to be a file is
/// closed with `CloseHandle`. Anything else goes to `closesocket` first
/// (sockets must), which refuses a non-socket with `WSAENOTSOCK`, and is
/// then closed as a handle.
pub fn close(fd: i32) {
    if handles::forget(fd) & handles::FILE != 0 {
        close_handle(handle(fd));
        return;
    }
    // `closesocket` crashes rather than fail if Winsock was never started
    // (a program that only opened files).
    wsa_init();
    // SAFETY: `fd` is a handle the caller owns; a non-socket is refused
    // without being touched and then closed with `CloseHandle`.
    unsafe {
        if closesocket(sock(fd)) != 0 && wsa_error() == ENOTSOCK {
            CloseHandle(handle(fd));
        }
    }
}

pub fn close_handle(h: HANDLE) {
    // SAFETY: the caller owns `h`.
    unsafe {
        CloseHandle(h);
    }
}

/// Completion key of the packets that wake a core.
pub const WAKE_KEY: usize = usize::MAX;

/// The handle other threads use to wake a sleeping core: the core's I/O
/// completion port, which its driver waits on. A wakeup posts one packet.
pub fn notifier() -> io::Result<i32> {
    // SAFETY: creating a new port takes no pointers of ours.
    let port = unsafe { CreateIoCompletionPort(INVALID_HANDLE_VALUE, std::ptr::null_mut(), 0, 1) };
    if port.is_null() {
        return Err(io::Error::last_os_error());
    }
    Ok(fd_of(port as usize))
}

/// Wake the core that sleeps on `notifier`.
#[inline]
pub fn notify(notifier: i32) {
    // SAFETY: `notifier` is a live completion port; a packet without an
    // `OVERLAPPED` carries no pointer.
    unsafe {
        PostQueuedCompletionStatus(handle(notifier), 0, WAKE_KEY, std::ptr::null_mut());
    }
}

pub fn close_notifier(notifier: i32) {
    close_handle(handle(notifier));
}

/// Flush a file's buffers to the device.
pub fn flush_file(fd: i32) -> Result<(), i32> {
    // SAFETY: `fd` is a file handle the caller owns.
    if unsafe { FlushFileBuffers(handle(fd)) } != 0 {
        Ok(())
    } else {
        Err(last_error())
    }
}

/// How each handle the runtime has used takes part in I/O, shared by all
/// cores of the process.
///
/// A handle can be tied to one completion port only, for good, so the
/// first core to use a handle ties it to its own port, and completions of
/// operations that other cores start on it arrive there and are passed on
/// (see the IOCP backend). The table remembers that a handle is tied, and
/// whether its successful operations skip the port, so no core asks again.
/// It is indexed by handle value (a multiple of 4) and grows in chunks that
/// are never freed; `close` forgets an entry before the value can be
/// reused.
pub mod handles {
    use std::sync::atomic::{AtomicPtr, AtomicU8, Ordering::*};

    /// Not used yet (or closed since).
    pub const UNKNOWN: u8 = 0;
    /// Tied to a port; operations that succeed at once post nothing.
    pub const ASYNC_SKIP: u8 = 1;
    /// Tied to a port; every operation posts a completion.
    pub const ASYNC: u8 = 2;
    /// A file opened for synchronous I/O: operations run on the caller.
    pub const SYNC: u8 = 3;
    /// Flag beside the mode: the handle is a file, not a socket.
    pub const FILE: u8 = 0x10;

    const CHUNK: usize = 4096;
    const CHUNKS: usize = 1024;

    static TABLE: [AtomicPtr<AtomicU8>; CHUNKS] =
        [const { AtomicPtr::new(std::ptr::null_mut()) }; CHUNKS];

    /// The entry for `fd`, or `None` for handle values past the table
    /// (beyond 16 million), which are looked up afresh each time.
    fn entry(fd: i32, create: bool) -> Option<&'static AtomicU8> {
        let i = (fd as u32 as usize) >> 2;
        let (c, o) = (i / CHUNK, i % CHUNK);
        if c >= CHUNKS {
            return None;
        }
        let mut p = TABLE[c].load(Acquire);
        if p.is_null() {
            if !create {
                return None;
            }
            let fresh: Box<[AtomicU8]> = (0..CHUNK).map(|_| AtomicU8::new(UNKNOWN)).collect();
            let fresh = Box::into_raw(fresh) as *mut AtomicU8;
            match TABLE[c].compare_exchange(std::ptr::null_mut(), fresh, AcqRel, Acquire) {
                Ok(_) => p = fresh,
                Err(won) => {
                    // SAFETY: `fresh` came from `Box::into_raw` just above and was never shared.
                    drop(unsafe {
                        Box::from_raw(std::ptr::slice_from_raw_parts_mut(fresh, CHUNK))
                    });
                    p = won;
                }
            }
        }
        // SAFETY: chunks hold `CHUNK` entries, are never freed, and `o < CHUNK`.
        Some(unsafe { &*p.add(o) })
    }

    /// The handle's mode, without the [`FILE`] flag.
    pub fn get(fd: i32) -> u8 {
        entry(fd, false).map_or(UNKNOWN, |e| e.load(Relaxed)) & !FILE
    }

    pub fn set(fd: i32, mode: u8) {
        if let Some(e) = entry(fd, true) {
            e.store(mode, Relaxed);
        }
    }

    /// Clear the entry (the handle is closed or given away) and return
    /// what it held, flag included.
    pub fn forget(fd: i32) -> u8 {
        entry(fd, false).map_or(UNKNOWN, |e| e.swap(UNKNOWN, Relaxed))
    }
}

/// Tie `fd` to the completion port `port` unless it is already tied
/// (to this port or another one), and return how it takes part in I/O
/// (see [`handles`]).
pub fn attach(fd: i32, port: HANDLE, socket: bool) -> u8 {
    let mode = handles::get(fd);
    if mode != handles::UNKNOWN {
        return mode;
    }
    let h = handle(fd);
    if !socket && is_synchronous(h) {
        handles::set(fd, handles::SYNC | handles::FILE);
        return handles::SYNC;
    }
    if socket {
        // `PollStream` calls `recv`/`send` directly on it.
        let _ = set_nonblocking(fd);
    }
    // SAFETY: `h` is a live handle the caller uses; tying it to `port` only
    // fails (harmlessly) when it is tied already.
    unsafe {
        CreateIoCompletionPort(h, port, 0, 0);
    }
    let skip = FILE_SKIP_COMPLETION_PORT_ON_SUCCESS | FILE_SKIP_SET_EVENT_ON_HANDLE;
    // SAFETY: as above.
    let mode = if unsafe { SetFileCompletionNotificationModes(h, skip) } != 0 {
        handles::ASYNC_SKIP
    } else {
        handles::ASYNC
    };
    handles::set(fd, if socket { mode } else { mode | handles::FILE });
    mode
}

const FILE_MODE_INFORMATION: u32 = 16;
const FILE_SYNCHRONOUS_IO_ALERT: u32 = 0x10;
const FILE_SYNCHRONOUS_IO_NONALERT: u32 = 0x20;

/// Whether `h` was opened for synchronous I/O (without
/// `FILE_FLAG_OVERLAPPED`), in which case its reads and writes block and
/// never post to a completion port.
pub fn is_synchronous(h: HANDLE) -> bool {
    let mut mode: u32 = 0;
    let mut iosb = IO_STATUS_BLOCK {
        Status: 0,
        Information: 0,
    };
    // SAFETY: `mode` and `iosb` are live locals of the sizes passed.
    let status = unsafe {
        NtQueryInformationFile(
            h,
            &mut iosb,
            &mut mode as *mut u32 as *mut c_void,
            4,
            FILE_MODE_INFORMATION,
        )
    };
    status >= 0 && mode & (FILE_SYNCHRONOUS_IO_ALERT | FILE_SYNCHRONOUS_IO_NONALERT) != 0
}

// ---------------------------------------------------------------------------
// AFD: readiness for sockets, the way the Winsock `select` implementation
// itself gets it
// ---------------------------------------------------------------------------

pub const IOCTL_AFD_POLL: u32 = 0x0001_2024;
pub const AFD_POLL_RECEIVE: u32 = 0x0001;
pub const AFD_POLL_RECEIVE_EXPEDITED: u32 = 0x0002;
pub const AFD_POLL_SEND: u32 = 0x0004;
pub const AFD_POLL_DISCONNECT: u32 = 0x0008;
pub const AFD_POLL_ABORT: u32 = 0x0010;
pub const AFD_POLL_LOCAL_CLOSE: u32 = 0x0020;
pub const AFD_POLL_ACCEPT: u32 = 0x0080;
pub const AFD_POLL_CONNECT_FAIL: u32 = 0x0100;

/// Open a handle to the AFD driver, on which socket polls are issued.
pub fn afd_open() -> io::Result<HANDLE> {
    // "\Device\Afd\Kinetio": the part after `Afd` is a free-form name.
    const NAME: &[u16] = &[
        b'\\' as u16,
        b'D' as u16,
        b'e' as u16,
        b'v' as u16,
        b'i' as u16,
        b'c' as u16,
        b'e' as u16,
        b'\\' as u16,
        b'A' as u16,
        b'f' as u16,
        b'd' as u16,
        b'\\' as u16,
        b'K' as u16,
        b'i' as u16,
        b'n' as u16,
        b'e' as u16,
        b't' as u16,
        b'i' as u16,
        b'o' as u16,
    ];
    let name = UNICODE_STRING {
        Length: (NAME.len() * 2) as u16,
        MaximumLength: (NAME.len() * 2) as u16,
        Buffer: NAME.as_ptr(),
    };
    let attrs = OBJECT_ATTRIBUTES {
        Length: std::mem::size_of::<OBJECT_ATTRIBUTES>() as u32,
        RootDirectory: std::ptr::null_mut(),
        ObjectName: &name,
        Attributes: 0,
        SecurityDescriptor: std::ptr::null_mut(),
        SecurityQualityOfService: std::ptr::null_mut(),
    };
    let mut iosb = IO_STATUS_BLOCK {
        Status: 0,
        Information: 0,
    };
    let mut h: HANDLE = std::ptr::null_mut();
    const SYNCHRONIZE: u32 = 0x0010_0000;
    const FILE_SHARE_READ_WRITE: u32 = 3;
    const FILE_OPEN: u32 = 1;
    // SAFETY: every pointer refers to a live local; `NAME` is static.
    let status = unsafe {
        NtCreateFile(
            &mut h,
            SYNCHRONIZE,
            &attrs,
            &mut iosb,
            std::ptr::null(),
            0,
            FILE_SHARE_READ_WRITE,
            FILE_OPEN,
            0,
            std::ptr::null_mut(),
            0,
        )
    };
    if status < 0 {
        return Err(io::Error::from_raw_os_error(status_to_error(status)));
    }
    Ok(h)
}

const SIO_BASE_HANDLE: u32 = 0x4800_0022;

/// The base provider socket under `s`, which AFD polls must name. It is
/// `s` itself unless a layered service provider sits on top.
pub fn base_socket(s: SOCKET) -> SOCKET {
    let mut base: SOCKET = INVALID_SOCKET;
    let mut n = 0u32;
    // SAFETY: `base` and `n` are live locals of the sizes passed.
    let r = unsafe {
        WSAIoctl(
            s,
            SIO_BASE_HANDLE,
            std::ptr::null(),
            0,
            &mut base as *mut SOCKET as *mut c_void,
            std::mem::size_of::<SOCKET>() as u32,
            &mut n,
            std::ptr::null_mut(),
            std::ptr::null(),
        )
    };
    if r == 0 && base != INVALID_SOCKET {
        base
    } else {
        s
    }
}

// ---------------------------------------------------------------------------
// CPUs and CPU time
// ---------------------------------------------------------------------------

/// Let the calling thread run on these CPUs only (of the first 64, in the
/// thread's processor group).
pub fn run_on(cpus: &[usize]) -> io::Result<()> {
    let mut mask = 0usize;
    for &cpu in cpus {
        if cpu >= usize::BITS as usize {
            return Err(io::Error::from_raw_os_error(ERROR_INVALID_PARAMETER));
        }
        mask |= 1 << cpu;
    }
    // SAFETY: no pointers; the pseudo-handle names the calling thread.
    let old = unsafe { SetThreadAffinityMask(GetCurrentThread(), mask) };
    if old == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// The CPU and NUMA node the calling thread is running on right now.
pub fn getcpu() -> io::Result<(usize, usize)> {
    // SAFETY: no arguments.
    let cpu = unsafe { GetCurrentProcessorNumber() };
    let mut node = 0u8;
    // SAFETY: `node` is a live local.
    if unsafe { GetNumaProcessorNode(cpu as u8, &mut node) } == 0 {
        node = 0;
    }
    Ok((cpu as usize, node as usize))
}

/// The CPUs this process may run on (its affinity mask).
pub fn allowed_cpus() -> Vec<usize> {
    let (mut mine, mut system) = (0usize, 0usize);
    // SAFETY: both pointers refer to live locals.
    let ok = unsafe { GetProcessAffinityMask(GetCurrentProcess(), &mut mine, &mut system) };
    if ok == 0 || mine == 0 {
        let n = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1);
        return (0..n).collect();
    }
    (0..usize::BITS as usize)
        .filter(|b| mine & (1 << b) != 0)
        .collect()
}

pub const RUSAGE_SELF: i32 = 0;
pub const RUSAGE_THREAD: i32 = 1;

/// CPU time (user + system) consumed by the process or the calling thread.
pub fn cpu_time(who: i32) -> std::time::Duration {
    let (mut c, mut e, mut k, mut u) = Default::default();
    // SAFETY: every pointer refers to a live local `FILETIME`; the
    // pseudo-handles name the calling thread and process.
    unsafe {
        if who == RUSAGE_THREAD {
            GetThreadTimes(GetCurrentThread(), &mut c, &mut e, &mut k, &mut u);
        } else {
            GetProcessTimes(GetCurrentProcess(), &mut c, &mut e, &mut k, &mut u);
        }
    }
    let t = |f: FILETIME| ((f.hi as u64) << 32) | f.lo as u64;
    std::time::Duration::from_nanos((t(k) + t(u)) * 100)
}

/// CPU time that the calling thread has used so far, to compare with an
/// earlier value; what it counts differs from system to system. Here these
/// are clock cycles: [`cpu_time`] only moves in steps of 16 ms.
pub(crate) fn thread_cpu() -> u64 {
    let mut cycles = 0;
    // SAFETY: `cycles` is a live local, and the pseudo-handle names the calling thread.
    unsafe { QueryThreadCycleTime(GetCurrentThread(), &mut cycles) };
    cycles
}

// ---------------------------------------------------------------------------
// Sockets
// ---------------------------------------------------------------------------

pub const AF_UNIX: u16 = 1;
pub const AF_INET: u16 = 2;
pub const AF_INET6: u16 = 23;
pub const SOCK_STREAM: usize = 1;
pub const SOCK_DGRAM: usize = 2;
/// Sockets made here are never inherited by child processes anyway.
pub const SOCK_CLOEXEC: usize = 0;
/// Sockets made here are always non-blocking anyway.
pub const SOCK_NONBLOCK: usize = 0;
pub const SOL_SOCKET: usize = 0xffff;
pub const SO_REUSEADDR: usize = 0x4;
pub const SO_BROADCAST: usize = 0x20;
pub const SO_ERROR: usize = 0x1007;
pub const SO_UPDATE_ACCEPT_CONTEXT: usize = 0x700b;
pub const SO_UPDATE_CONNECT_CONTEXT: usize = 0x7010;
pub const IPPROTO_TCP: usize = 6;
pub const IPPROTO_IPV6: usize = 41;
pub const TCP_NODELAY: usize = 1;
pub const IPV6_V6ONLY: usize = 27;
pub const MSG_NOSIGNAL: u32 = 0;
/// Only io_uring acts on it for sends (it keeps sending until all is
/// taken); a partial send is resent by the caller anyway, so it is not set.
pub const MSG_WAITALL: u32 = 0;
pub const MSG_DONTWAIT: u32 = 0;
pub const SHUT_RD: usize = 0;
pub const SHUT_WR: usize = 1;
pub const SHUT_RDWR: usize = 2;

const WSA_FLAG_OVERLAPPED: u32 = 0x01;
const WSA_FLAG_NO_HANDLE_INHERIT: u32 = 0x80;
const FIONBIO: i32 = 0x8004_667e_u32 as i32;

static WSA_INIT: Once = Once::new();

/// Start Winsock once per process. (Rust's `std::net` does the same before
/// its first socket; the calls are reference-counted, so both may.)
fn wsa_init() {
    WSA_INIT.call_once(|| {
        let mut data = [0u8; 512];
        // SAFETY: `data` is larger than `WSADATA` (408 bytes on 64-bit).
        unsafe { WSAStartup(0x0202, data.as_mut_ptr()) };
    });
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct sockaddr_in {
    pub sin_family: u16,
    pub sin_port: u16,
    pub sin_addr: [u8; 4],
    pub sin_zero: [u8; 8],
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct sockaddr_in6 {
    pub sin6_family: u16,
    pub sin6_port: u16,
    pub sin6_flowinfo: u32,
    pub sin6_addr: [u8; 16],
    pub sin6_scope_id: u32,
}

/// Storage large enough for any socket address kinetio uses, and for the
/// two addresses `AcceptEx` writes (2 x (28 + 16) bytes).
#[repr(C, align(8))]
#[derive(Clone, Copy)]
pub struct SockAddrBuf {
    pub bytes: [u8; 128],
}

impl SockAddrBuf {
    pub fn zeroed() -> Self {
        SockAddrBuf { bytes: [0; 128] }
    }

    /// Encode a `SocketAddr`, returning the buffer and the address length.
    pub fn from_std(addr: &std::net::SocketAddr) -> (Self, u32) {
        let mut buf = Self::zeroed();
        let len = match addr {
            std::net::SocketAddr::V4(a) => {
                let sa = sockaddr_in {
                    sin_family: AF_INET,
                    sin_port: a.port().to_be(),
                    sin_addr: a.ip().octets(),
                    sin_zero: [0; 8],
                };
                // SAFETY: `bytes` is 128 bytes and 8-aligned, enough for a `sockaddr_in`.
                unsafe { std::ptr::write(buf.bytes.as_mut_ptr() as *mut sockaddr_in, sa) };
                std::mem::size_of::<sockaddr_in>()
            }
            std::net::SocketAddr::V6(a) => {
                let sa = sockaddr_in6 {
                    sin6_family: AF_INET6,
                    sin6_port: a.port().to_be(),
                    sin6_flowinfo: a.flowinfo(),
                    sin6_addr: a.ip().octets(),
                    sin6_scope_id: a.scope_id(),
                };
                // SAFETY: `bytes` is 128 bytes and 8-aligned, enough for a `sockaddr_in6`.
                unsafe { std::ptr::write(buf.bytes.as_mut_ptr() as *mut sockaddr_in6, sa) };
                std::mem::size_of::<sockaddr_in6>()
            }
        };
        (buf, len as u32)
    }

    /// Decode into a `SocketAddr`.
    pub fn to_std(&self) -> io::Result<std::net::SocketAddr> {
        let family = u16::from_ne_bytes([self.bytes[0], self.bytes[1]]);
        match family {
            AF_INET => {
                // SAFETY: `bytes` is 128 bytes and 8-aligned, and `sockaddr_in` is plain old
                // data, so any bit pattern is a valid value.
                let sa = unsafe { std::ptr::read(self.bytes.as_ptr() as *const sockaddr_in) };
                Ok(std::net::SocketAddr::V4(std::net::SocketAddrV4::new(
                    sa.sin_addr.into(),
                    u16::from_be(sa.sin_port),
                )))
            }
            AF_INET6 => {
                // SAFETY: as above, for `sockaddr_in6`.
                let sa = unsafe { std::ptr::read(self.bytes.as_ptr() as *const sockaddr_in6) };
                Ok(std::net::SocketAddr::V6(std::net::SocketAddrV6::new(
                    sa.sin6_addr.into(),
                    u16::from_be(sa.sin6_port),
                    sa.sin6_flowinfo,
                    sa.sin6_scope_id,
                )))
            }
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "unsupported address family",
            )),
        }
    }
}

/// An I/O vector with the layout of `WSABUF`: a 32-bit length, padding,
/// then the pointer. The length is declared as `usize` so code shared with
/// Unix can fill it in as it does there; Windows reads only its low 32
/// bits, which on a little-endian machine are the first four bytes.
/// `std::io::IoSlice` has the same layout on Windows.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct iovec {
    pub iov_len: usize,
    pub iov_base: *mut u8,
}

/// kinetio's own message header (Windows has no `msghdr`): what a
/// `sendmsg` or `recvmsg` operation needs, read by the IOCP backend and
/// [`raw_sendmsg`].
#[repr(C)]
#[derive(Clone, Copy)]
pub struct msghdr {
    pub msg_name: *mut u8,
    pub msg_namelen: u32,
    pub msg_iov: *mut iovec,
    pub msg_iovlen: usize,
    pub msg_control: *mut u8,
    pub msg_controllen: usize,
    pub msg_flags: i32,
}

impl msghdr {
    pub const fn zeroed() -> Self {
        msghdr {
            msg_name: std::ptr::null_mut(),
            msg_namelen: 0,
            msg_iov: std::ptr::null_mut(),
            msg_iovlen: 0,
            msg_control: std::ptr::null_mut(),
            msg_controllen: 0,
            msg_flags: 0,
        }
    }
}

/// A new overlapped, non-blocking socket.
pub fn socket(family: u16, ty: usize) -> io::Result<i32> {
    wsa_init();
    let flags = WSA_FLAG_OVERLAPPED | WSA_FLAG_NO_HANDLE_INHERIT;
    // SAFETY: no pointers of ours are passed.
    let s = unsafe { WSASocketW(family as i32, ty as i32, 0, std::ptr::null_mut(), 0, flags) };
    if s == INVALID_SOCKET {
        return Err(io::Error::from_raw_os_error(wsa_error()));
    }
    let fd = fd_of(s);
    if let Err(e) = set_nonblocking(fd) {
        close(fd);
        return Err(e);
    }
    Ok(fd)
}

pub fn set_nonblocking(fd: i32) -> io::Result<()> {
    let mut on: u32 = 1;
    // SAFETY: `on` is a live local `u_long`.
    wsa_check(unsafe { ioctlsocket(sock(fd), FIONBIO, &mut on) }).map(|_| ())
}

pub fn setsockopt_int(fd: i32, level: usize, name: usize, value: i32) -> io::Result<()> {
    // SAFETY: `value` is a live `i32` and its size (4) is passed with it.
    wsa_check(unsafe {
        setsockopt(
            sock(fd),
            level as i32,
            name as i32,
            &value as *const i32 as *const u8,
            4,
        )
    })
    .map(|_| ())
}

/// `setsockopt` with a pointer-sized value (a `SOCKET`, for
/// `SO_UPDATE_ACCEPT_CONTEXT`), or with no value when `value` is `None`.
pub fn setsockopt_socket(fd: i32, name: usize, value: Option<SOCKET>) -> io::Result<()> {
    let (ptr, len) = match &value {
        Some(v) => (
            v as *const SOCKET as *const u8,
            std::mem::size_of::<SOCKET>(),
        ),
        None => (std::ptr::null(), 0),
    };
    // SAFETY: `ptr` is null or points to `value`, which lives until the call returns.
    wsa_check(unsafe { setsockopt(sock(fd), SOL_SOCKET as i32, name as i32, ptr, len as i32) })
        .map(|_| ())
}

pub fn getsockopt_int(fd: i32, level: usize, name: usize) -> io::Result<i32> {
    let mut value: i32 = 0;
    let mut len: i32 = 4;
    // SAFETY: `value` and `len` are live locals; `len` holds `value`'s size.
    wsa_check(unsafe {
        getsockopt(
            sock(fd),
            level as i32,
            name as i32,
            &mut value as *mut i32 as *mut u8,
            &mut len,
        )
    })?;
    Ok(value)
}

pub fn bind_raw(fd: i32, addr: &SockAddrBuf, len: u32) -> io::Result<()> {
    // SAFETY: `addr` is a live 128-byte buffer and `len` is at most its size.
    wsa_check(unsafe { ws_bind(sock(fd), addr.bytes.as_ptr(), len as i32) }).map(|_| ())
}

pub fn bind(fd: i32, addr: &std::net::SocketAddr) -> io::Result<()> {
    let (buf, len) = SockAddrBuf::from_std(addr);
    bind_raw(fd, &buf, len)
}

pub fn listen(fd: i32, backlog: i32) -> io::Result<()> {
    // SAFETY: no pointer arguments.
    wsa_check(unsafe { ws_listen(sock(fd), backlog) }).map(|_| ())
}

/// The raw local or peer address of a socket and its length.
pub fn sockname_raw(peer: bool, fd: i32) -> io::Result<(SockAddrBuf, u32)> {
    let mut buf = SockAddrBuf::zeroed();
    let mut len: i32 = buf.bytes.len() as i32;
    // SAFETY: `buf` and `len` are live locals; `len` starts at the buffer's size.
    let r = unsafe {
        if peer {
            ws_getpeername(sock(fd), buf.bytes.as_mut_ptr(), &mut len)
        } else {
            ws_getsockname(sock(fd), buf.bytes.as_mut_ptr(), &mut len)
        }
    };
    wsa_check(r)?;
    Ok((buf, len as u32))
}

pub fn getsockname(fd: i32) -> io::Result<std::net::SocketAddr> {
    sockname_raw(false, fd)?.0.to_std()
}

pub fn getpeername(fd: i32) -> io::Result<std::net::SocketAddr> {
    sockname_raw(true, fd)?.0.to_std()
}

pub fn shutdown(fd: i32, how: usize) -> io::Result<()> {
    // SAFETY: no pointer arguments.
    wsa_check(unsafe { ws_shutdown(sock(fd), how as i32) }).map(|_| ())
}

/// A raw result: the value, or the negated Winsock error.
#[inline(always)]
fn raw_wsa(ret: i32) -> isize {
    if ret == -1 {
        -(wsa_error() as isize)
    } else {
        ret as isize
    }
}

/// `recv` on a non-blocking socket: the byte count or `-error`.
#[inline(always)]
pub unsafe fn raw_recv(fd: i32, buf: *mut u8, len: usize, flags: u32) -> isize {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        raw_wsa(recv(
            sock(fd),
            buf,
            len.min(i32::MAX as usize) as i32,
            flags as i32,
        ))
    }
}

#[inline(always)]
pub unsafe fn raw_send(fd: i32, buf: *const u8, len: usize, flags: u32) -> isize {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        raw_wsa(send(
            sock(fd),
            buf,
            len.min(i32::MAX as usize) as i32,
            flags as i32,
        ))
    }
}

/// Send the vectors of `msg` on a connected socket, without waiting.
#[inline(always)]
pub unsafe fn raw_sendmsg(fd: i32, msg: *const msghdr, flags: u32) -> isize {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        let m = &*msg;
        let mut sent = 0u32;
        let r = WSASend(
            sock(fd),
            m.msg_iov as *const WSABUF,
            m.msg_iovlen as u32,
            &mut sent,
            flags,
            std::ptr::null_mut(),
            std::ptr::null(),
        );
        if r == 0 {
            sent as isize
        } else {
            -(wsa_error() as isize)
        }
    }
}

#[inline(always)]
pub unsafe fn raw_connect(fd: i32, addr: *const u8, len: u32) -> isize {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe { raw_wsa(connect(sock(fd), addr, len as i32)) }
}

// ---------------------------------------------------------------------------
// Extension functions
// ---------------------------------------------------------------------------

const SIO_GET_EXTENSION_FUNCTION_POINTER: u32 = 0xc800_0006;
const WSAID_CONNECTEX: GUID = GUID {
    data1: 0x25a2_07b9,
    data2: 0xddf3,
    data3: 0x4660,
    data4: [0x8e, 0xe9, 0x76, 0xe5, 0x8c, 0x74, 0x06, 0x3e],
};

pub type ConnectExFn = unsafe extern "system" fn(
    s: SOCKET,
    name: *const u8,
    namelen: i32,
    send: *const u8,
    send_len: u32,
    sent: *mut u32,
    ov: *mut OVERLAPPED,
) -> BOOL;

static CONNECT_EX: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// `ConnectEx`, which Winsock hands out only through `WSAIoctl`. The
/// pointer is the same for every socket of the default providers, so it is
/// looked up once.
pub fn connect_ex(fd: i32) -> io::Result<ConnectExFn> {
    use std::sync::atomic::Ordering::Relaxed;
    let mut f = CONNECT_EX.load(Relaxed);
    if f == 0 {
        let mut n = 0u32;
        // SAFETY: the GUID and `f` are live, of the sizes passed.
        let r = unsafe {
            WSAIoctl(
                sock(fd),
                SIO_GET_EXTENSION_FUNCTION_POINTER,
                &WSAID_CONNECTEX as *const GUID as *const c_void,
                std::mem::size_of::<GUID>() as u32,
                &mut f as *mut usize as *mut c_void,
                std::mem::size_of::<usize>() as u32,
                &mut n,
                std::ptr::null_mut(),
                std::ptr::null(),
            )
        };
        wsa_check(r)?;
        CONNECT_EX.store(f, Relaxed);
    }
    // SAFETY: `f` is the non-null `ConnectEx` pointer Winsock returned.
    Ok(unsafe { std::mem::transmute::<usize, ConnectExFn>(f) })
}

// ---------------------------------------------------------------------------
// High-resolution park timeouts
// ---------------------------------------------------------------------------

const CREATE_WAITABLE_TIMER_HIGH_RESOLUTION: u32 = 0x2;
const TIMER_ALL_ACCESS: u32 = 0x001F_0003;
const GENERIC_ALL: u32 = 0x1000_0000;

/// A timeout for `GetQueuedCompletionStatusEx` finer than the system timer
/// tick (15.6 ms by default): a high-resolution waitable timer whose
/// expiry is delivered to the completion port as a wakeup packet (key
/// [`WAKE_KEY`], no `OVERLAPPED`), so the port can be waited on with no
/// timeout of its own. Needs Windows 10 1803 or later; `new` returns `None`
/// before that and the caller falls back to the port's own timeout.
pub struct HiResTimer {
    timer: HANDLE,
    packet: HANDLE,
}

impl HiResTimer {
    pub fn new() -> Option<HiResTimer> {
        // SAFETY: plain object creation with no attributes or names.
        unsafe {
            let timer = CreateWaitableTimerExW(
                std::ptr::null(),
                std::ptr::null(),
                CREATE_WAITABLE_TIMER_HIGH_RESOLUTION,
                TIMER_ALL_ACCESS,
            );
            if timer.is_null() {
                return None;
            }
            let mut packet: HANDLE = std::ptr::null_mut();
            if NtCreateWaitCompletionPacket(&mut packet, GENERIC_ALL, std::ptr::null()) < 0 {
                CloseHandle(timer);
                return None;
            }
            Some(HiResTimer { timer, packet })
        }
    }

    /// Post a wakeup to `port` after `after`. Returns false if that could
    /// not be arranged.
    pub fn arm(&self, port: HANDLE, after: std::time::Duration) -> bool {
        // Negative: relative, in 100 ns units. At least one unit.
        let due = -((after.as_nanos() / 100).clamp(1, i64::MAX as u128) as i64);
        // SAFETY: both handles are ours and live; `due` is a live local.
        unsafe {
            if SetWaitableTimer(self.timer, &due, 0, std::ptr::null(), std::ptr::null(), 0) == 0 {
                return false;
            }
            let mut signaled = 0u8;
            NtAssociateWaitCompletionPacket(
                self.packet,
                port,
                self.timer,
                WAKE_KEY as *mut c_void,
                std::ptr::null_mut(),
                0,
                0,
                &mut signaled,
            ) >= 0
        }
    }

    /// Withdraw the wakeup, whether it is still waiting or already queued
    /// on the port, so the next `arm` starts clean.
    pub fn disarm(&self) {
        // SAFETY: the packet handle is ours and live.
        unsafe {
            NtCancelWaitCompletionPacket(self.packet, 1);
        }
    }
}

impl Drop for HiResTimer {
    fn drop(&mut self) {
        self.disarm();
        // SAFETY: both handles are ours and closed once.
        unsafe {
            CloseHandle(self.packet);
            CloseHandle(self.timer);
        }
    }
}
