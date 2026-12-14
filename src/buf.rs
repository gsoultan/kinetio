//! Buffers that can be handed to the kernel.
//!
//! io_uring reads and writes complete later, so the kernel must own the buffer
//! until then. kinetio's I/O methods therefore take buffers by value and hand
//! them back with the result (`(io::Result<usize>, B)`), the same model as
//! other completion-based runtimes. A buffer moved into an operation keeps its
//! heap address, which is all the kernel needs.
//!
//! [`FixedBuf`] goes further: its memory is registered with the ring once, so
//! the kernel skips pinning and mapping pages on every operation.

use std::cell::{Cell, RefCell};
use std::io;
use std::ops::{Deref, DerefMut};
use std::rc::Rc;

/// A buffer the kernel can read from.
///
/// # Safety
/// `stable_ptr` must stay valid for `bytes_total` bytes, at the same address,
/// for as long as the value lives, even if the value itself is moved.
pub unsafe trait IoBuf: 'static {
    fn stable_ptr(&self) -> *const u8;
    /// Bytes holding data (written by a write operation).
    fn bytes_init(&self) -> usize;
    /// Total capacity.
    fn bytes_total(&self) -> usize;
    /// Index of the registered buffer this memory belongs to, if any.
    fn fixed_index(&self) -> Option<u16> {
        None
    }
}

/// A buffer the kernel can write into.
///
/// # Safety
/// As for [`IoBuf`], and `set_init` must only grow the initialised region to
/// at most `bytes_total`.
pub unsafe trait IoBufMut: IoBuf {
    fn stable_mut_ptr(&mut self) -> *mut u8;
    /// # Safety
    /// The first `pos` bytes must be initialised.
    unsafe fn set_init(&mut self, pos: usize);
}

unsafe impl IoBuf for Vec<u8> {
    fn stable_ptr(&self) -> *const u8 {
        self.as_ptr()
    }
    fn bytes_init(&self) -> usize {
        self.len()
    }
    fn bytes_total(&self) -> usize {
        self.capacity()
    }
}

unsafe impl IoBufMut for Vec<u8> {
    fn stable_mut_ptr(&mut self) -> *mut u8 {
        self.as_mut_ptr()
    }
    unsafe fn set_init(&mut self, pos: usize) {
        if pos > self.len() {
            self.set_len(pos);
        }
    }
}

unsafe impl IoBuf for Box<[u8]> {
    fn stable_ptr(&self) -> *const u8 {
        self.as_ptr()
    }
    fn bytes_init(&self) -> usize {
        self.len()
    }
    fn bytes_total(&self) -> usize {
        self.len()
    }
}

unsafe impl IoBufMut for Box<[u8]> {
    fn stable_mut_ptr(&mut self) -> *mut u8 {
        self.as_mut_ptr()
    }
    unsafe fn set_init(&mut self, _pos: usize) {}
}

unsafe impl IoBuf for &'static [u8] {
    fn stable_ptr(&self) -> *const u8 {
        self.as_ptr()
    }
    fn bytes_init(&self) -> usize {
        self.len()
    }
    fn bytes_total(&self) -> usize {
        self.len()
    }
}

unsafe impl IoBuf for &'static str {
    fn stable_ptr(&self) -> *const u8 {
        self.as_ptr()
    }
    fn bytes_init(&self) -> usize {
        self.len()
    }
    fn bytes_total(&self) -> usize {
        self.len()
    }
}

unsafe impl IoBuf for String {
    fn stable_ptr(&self) -> *const u8 {
        self.as_ptr()
    }
    fn bytes_init(&self) -> usize {
        self.len()
    }
    fn bytes_total(&self) -> usize {
        self.capacity()
    }
}

// ---------------------------------------------------------------------------
// Registered (fixed) buffers
// ---------------------------------------------------------------------------

pub(crate) struct FixedPool {
    memory: *mut u8,
    layout: std::alloc::Layout,
    buf_size: usize,
    free: RefCell<Vec<u16>>,
    registered: Cell<bool>,
}

impl FixedPool {
    /// Allocate `count` buffers of `size` bytes and register them with the ring.
    pub(crate) fn new(
        count: usize,
        size: usize,
        register: impl FnOnce(&[crate::sys::uring::iovec]) -> io::Result<()>,
    ) -> io::Result<Rc<FixedPool>> {
        assert!(
            count > 0 && count <= u16::MAX as usize,
            "fixed buffer count must be 1..=65535"
        );
        assert!(size > 0, "fixed buffer size must be non-zero");
        let layout = std::alloc::Layout::from_size_align(count * size, 4096).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "fixed buffer pool too large")
        })?;
        let memory = unsafe { std::alloc::alloc_zeroed(layout) };
        if memory.is_null() {
            std::alloc::handle_alloc_error(layout);
        }
        let iovecs: Vec<_> = (0..count)
            .map(|i| crate::sys::uring::iovec {
                iov_base: unsafe { memory.add(i * size) },
                iov_len: size,
            })
            .collect();
        let pool = FixedPool {
            memory,
            layout,
            buf_size: size,
            free: RefCell::new((0..count as u16).rev().collect()),
            registered: Cell::new(false),
        };
        register(&iovecs)?;
        pool.registered.set(true);
        Ok(Rc::new(pool))
    }
}

impl Drop for FixedPool {
    fn drop(&mut self) {
        unsafe { std::alloc::dealloc(self.memory, self.layout) };
    }
}

/// A buffer from the current core's registered pool.
///
/// Reads and writes on a `FixedBuf` use `READ_FIXED` / `WRITE_FIXED`, so the
/// kernel does not pin and unpin its pages on every operation. Dropping it
/// returns it to the pool. Enable the pool with
/// [`Builder::fixed_buffers`](crate::Builder::fixed_buffers).
pub struct FixedBuf {
    pool: Rc<FixedPool>,
    index: u16,
    len: usize,
}

impl FixedBuf {
    /// Take a free buffer from the current core's pool. Returns `None` when
    /// the pool is exhausted or was not configured.
    pub fn get() -> Option<FixedBuf> {
        let pool = crate::runtime::fixed_pool()?;
        let index = pool.free.borrow_mut().pop()?;
        Some(FixedBuf {
            pool,
            index,
            len: 0,
        })
    }

    pub fn capacity(&self) -> usize {
        self.pool.buf_size
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn clear(&mut self) {
        self.len = 0;
    }

    /// Set the number of initialised bytes.
    pub fn set_len(&mut self, len: usize) {
        assert!(len <= self.capacity());
        self.len = len;
    }

    /// Copy `data` into the buffer, replacing its contents.
    pub fn copy_from(&mut self, data: &[u8]) {
        assert!(
            data.len() <= self.capacity(),
            "data larger than fixed buffer"
        );
        unsafe { std::ptr::copy_nonoverlapping(data.as_ptr(), self.ptr(), data.len()) };
        self.len = data.len();
    }

    fn ptr(&self) -> *mut u8 {
        unsafe {
            self.pool
                .memory
                .add(self.index as usize * self.pool.buf_size)
        }
    }
}

impl Deref for FixedBuf {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.ptr(), self.len) }
    }
}

impl DerefMut for FixedBuf {
    fn deref_mut(&mut self) -> &mut [u8] {
        unsafe { std::slice::from_raw_parts_mut(self.ptr(), self.len) }
    }
}

impl Drop for FixedBuf {
    fn drop(&mut self) {
        // `free` was created with capacity for every index, so this never allocates.
        self.pool.free.borrow_mut().push(self.index);
    }
}

unsafe impl IoBuf for FixedBuf {
    fn stable_ptr(&self) -> *const u8 {
        self.ptr()
    }
    fn bytes_init(&self) -> usize {
        self.len
    }
    fn bytes_total(&self) -> usize {
        self.pool.buf_size
    }
    fn fixed_index(&self) -> Option<u16> {
        if self.pool.registered.get() {
            Some(self.index)
        } else {
            None
        }
    }
}

unsafe impl IoBufMut for FixedBuf {
    fn stable_mut_ptr(&mut self) -> *mut u8 {
        self.ptr()
    }
    unsafe fn set_init(&mut self, pos: usize) {
        if pos > self.len {
            self.len = pos;
        }
    }
}
