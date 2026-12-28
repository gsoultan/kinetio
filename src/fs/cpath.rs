use std::alloc::Layout;
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::ptr::NonNull;

/// A NUL-terminated path at a fixed address, for the kernel to read. Its
/// memory comes from the task-memory recycler, so after warmup making one
/// allocates nothing.
pub(super) struct CPath {
    ptr: NonNull<u8>,
    layout: Layout,
}

impl CPath {
    pub(super) fn new(path: &Path) -> io::Result<CPath> {
        let bytes = path.as_os_str().as_bytes();
        let invalid = |why| io::Error::new(io::ErrorKind::InvalidInput, why);
        if bytes.contains(&0) {
            return Err(invalid("path contains a NUL"));
        }
        let layout =
            Layout::array::<u8>(bytes.len() + 1).map_err(|_| invalid("path is too long"))?;
        let ptr = crate::pool::allocate(layout);
        // SAFETY: `allocate` returned a block of at least `bytes.len() + 1` bytes, never null
        // (it aborts through `handle_alloc_error`), and nothing else points into it.
        let ptr = unsafe {
            ptr.copy_from_nonoverlapping(bytes.as_ptr(), bytes.len());
            ptr.add(bytes.len()).write(0);
            NonNull::new_unchecked(ptr)
        };
        Ok(CPath { ptr, layout })
    }

    #[cfg(not(target_os = "linux"))]
    pub(super) fn as_path(&self) -> &Path {
        // SAFETY: `new` initialised the whole block, which lives as long as `self`; the NUL is its
        // last byte.
        let bytes = unsafe { std::slice::from_raw_parts(self.as_ptr(), self.layout.size() - 1) };
        Path::new(std::ffi::OsStr::from_bytes(bytes))
    }

    pub(super) fn as_ptr(&self) -> *const u8 {
        self.ptr.as_ptr()
    }
}

// SAFETY: a `CPath` owns its memory alone and never changes it after `new`, and the recycler takes
// blocks back, or frees them, on any thread.
#[cfg(not(target_os = "linux"))]
unsafe impl Send for CPath {}

impl Drop for CPath {
    fn drop(&mut self) {
        // SAFETY: `new` got the block from `allocate` with this layout, and it is freed once.
        unsafe { crate::pool::deallocate(self.ptr.as_ptr(), self.layout) }
    }
}
