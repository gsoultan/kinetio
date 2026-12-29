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
    /// Start of the memory. Must not change while the value lives.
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
    /// Start of the memory, for writing. The same address as
    /// [`stable_ptr`](IoBuf::stable_ptr).
    fn stable_mut_ptr(&mut self) -> *mut u8;
    /// Mark the first `pos` bytes as initialised (only ever grows the
    /// initialised region).
    ///
    /// # Safety
    /// The first `pos` bytes must be initialised.
    unsafe fn set_init(&mut self, pos: usize);
}

// SAFETY: a `Vec`'s heap buffer does not move when the `Vec` does, and `as_ptr` is valid for
// `capacity()` bytes for as long as the `Vec` is neither dropped nor reallocated, which the
// operation that owns it never does.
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

// SAFETY: as for `IoBuf`; `set_len` only grows within the capacity, and the caller guarantees
// the bytes up to `pos` were initialised.
unsafe impl IoBufMut for Vec<u8> {
    fn stable_mut_ptr(&mut self) -> *mut u8 {
        self.as_mut_ptr()
    }
    unsafe fn set_init(&mut self, pos: usize) {
        // SAFETY: the caller upholds this function's safety contract.
        unsafe {
            if pos > self.len() {
                self.set_len(pos);
            }
        }
    }
}

// SAFETY: a boxed slice's memory does not move when the box does, and is valid for `len()`
// bytes.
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

// SAFETY: as for `IoBuf`; a boxed slice is always fully initialised.
unsafe impl IoBufMut for Box<[u8]> {
    fn stable_mut_ptr(&mut self) -> *mut u8 {
        self.as_mut_ptr()
    }
    unsafe fn set_init(&mut self, _pos: usize) {}
}

// SAFETY: static memory never moves or goes away.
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

// SAFETY: static memory never moves or goes away.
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

// SAFETY: as for `Vec<u8>`: the heap buffer does not move with the `String`.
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
    ///
    /// # Errors
    /// If there cannot be such buffers (at most 65535, none of them empty),
    /// there is no memory for them, or the kernel does not take them.
    pub(crate) fn new(
        count: usize,
        size: usize,
        register: impl FnOnce(&[crate::sys::uring::iovec]) -> io::Result<()>,
    ) -> io::Result<Rc<FixedPool>> {
        let invalid = |why| io::Error::new(io::ErrorKind::InvalidInput, why);
        if count == 0 || count > u16::MAX as usize || size == 0 {
            return Err(invalid("there must be 1 to 65535 fixed buffers, not empty"));
        }
        let layout = count
            .checked_mul(size)
            .and_then(|bytes| std::alloc::Layout::from_size_align(bytes, 4096).ok())
            .ok_or_else(|| invalid("fixed buffer pool too large"))?;
        // SAFETY: `layout` has a non-zero size (`count` and `size` are both non-zero, checked
        // above).
        let memory = unsafe { std::alloc::alloc_zeroed(layout) };
        if memory.is_null() {
            return Err(io::ErrorKind::OutOfMemory.into());
        }
        let iovecs: Vec<_> = (0..count)
            .map(|i| crate::sys::uring::iovec {
                // SAFETY: `i * size` is within the `count * size` bytes just allocated.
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
        // SAFETY: `memory` came from `alloc_zeroed` with this same `layout` and is freed once,
        // here.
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

    /// Size of the buffer in bytes.
    pub fn capacity(&self) -> usize {
        self.pool.buf_size
    }

    /// Bytes of data in the buffer.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether the buffer holds no data.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Forget the buffer's data (its length becomes 0).
    pub fn clear(&mut self) {
        self.len = 0;
    }

    /// Set the number of bytes holding data. The memory is always
    /// initialised (zeroed when the pool is made), so any length up to the
    /// capacity is safe.
    ///
    /// # Panics
    /// If `len` exceeds the capacity.
    pub fn set_len(&mut self, len: usize) {
        assert!(len <= self.capacity());
        self.len = len;
    }

    /// Copy `data` into the buffer, replacing its contents.
    ///
    /// # Panics
    /// If `data` is longer than the capacity.
    pub fn copy_from(&mut self, data: &[u8]) {
        assert!(
            data.len() <= self.capacity(),
            "data larger than fixed buffer"
        );
        // SAFETY: the assert above shows `data` fits in the buffer, and pool memory never
        // overlaps a borrowed slice.
        unsafe { std::ptr::copy_nonoverlapping(data.as_ptr(), self.ptr(), data.len()) };
        self.len = data.len();
    }

    fn ptr(&self) -> *mut u8 {
        // SAFETY: `index < count`, so this offset lies within the pool's allocation.
        unsafe {
            self.pool
                .memory
                .add(self.index as usize * self.pool.buf_size)
        }
    }
}

impl std::fmt::Debug for FixedBuf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FixedBuf")
            .field("index", &self.index)
            .field("len", &self.len)
            .field("capacity", &self.capacity())
            .finish()
    }
}

impl Deref for FixedBuf {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        // SAFETY: the pool memory is zero-initialised and `len <= capacity`, and this buffer's
        // region is used by no other `FixedBuf` (the index is taken from the free list).
        unsafe { std::slice::from_raw_parts(self.ptr(), self.len) }
    }
}

impl DerefMut for FixedBuf {
    fn deref_mut(&mut self) -> &mut [u8] {
        // SAFETY: as for `deref`; `&mut self` gives exclusive access to this buffer's region.
        unsafe { std::slice::from_raw_parts_mut(self.ptr(), self.len) }
    }
}

impl Drop for FixedBuf {
    fn drop(&mut self) {
        // `free` was created with capacity for every index, so this never allocates.
        self.pool.free.borrow_mut().push(self.index);
    }
}

// SAFETY: the pool memory is a single allocation that lives as long as any `FixedBuf` (each
// holds an `Rc` to the pool) and never moves.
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
        // Another runtime's ring knows other buffers, or none, by this number.
        let known = self.pool.registered.get() && crate::runtime::is_fixed_pool(&self.pool);
        known.then_some(self.index)
    }
}

// SAFETY: as for `IoBuf`; the memory is zero-initialised, so every byte up to the capacity is
// initialised.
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
