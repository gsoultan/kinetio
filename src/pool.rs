//! Size-class memory recycler for task allocations.
//!
//! Spawning a task needs memory for the future, and futures have different
//! sizes, so a fixed slab cannot hold them. Instead each thread keeps a free
//! list per power-of-two size class. A finished task returns its block to the
//! free list of whichever thread frees it, and the next spawn of a similar size
//! pops it again. Classes step by 64 bytes up to 1 KiB, where most futures
//! fall, so a task wastes at most one cache line; above that they double. After warmup, spawning a task does not call the global
//! allocator at all.
//!
//! The free lists are intrusive: a free block stores the pointer to the next
//! free block in its own first word, so the cache itself never allocates.

use std::alloc::{self, Layout};
use std::cell::Cell;
use std::ptr;

/// Blocks are cache-line aligned so two tasks never share a line.
const ALIGN: usize = 64;
const MIN_SHIFT: u32 = 6; // 64 bytes
/// Classes 0..16 are 64 B, 128 B, ..., 1 KiB; then 2, 4 and 8 KiB.
const LINEAR_CLASSES: usize = 16;
const NUM_CLASSES: usize = LINEAR_CLASSES + 3;
/// Upper bound on cached bytes per class, so one burst cannot pin memory forever.
const MAX_CACHED_BYTES_PER_CLASS: usize = 4 << 20;

struct FreeNode {
    next: *mut FreeNode,
}

struct Cache {
    heads: [Cell<*mut FreeNode>; NUM_CLASSES],
    counts: [Cell<u32>; NUM_CLASSES],
}

impl Drop for Cache {
    fn drop(&mut self) {
        for (class, head) in self.heads.iter().enumerate() {
            let layout = class_layout(class);
            let mut p = head.replace(ptr::null_mut());
            while !p.is_null() {
                // SAFETY: every node on a free list is a block of this class's layout that this
                // cache owns.
                unsafe {
                    let next = (*p).next;
                    alloc::dealloc(p as *mut u8, layout);
                    p = next;
                }
            }
        }
    }
}

thread_local! {
    static CACHE: Cache = const {
        Cache {
            heads: [const { Cell::new(ptr::null_mut()) }; NUM_CLASSES],
            counts: [const { Cell::new(0) }; NUM_CLASSES],
        }
    };
}

#[inline(always)]
fn class_of(layout: Layout) -> Option<usize> {
    if layout.align() > ALIGN {
        return None;
    }
    let size = layout.size().max(1 << MIN_SHIFT);
    if size <= LINEAR_CLASSES << MIN_SHIFT {
        return Some((size - 1) >> MIN_SHIFT);
    }
    // 1025..=2048 -> 16, ..=4096 -> 17, ..=8192 -> 18.
    let pow = (usize::BITS - (size - 1).leading_zeros()) as usize; // log2 ceil
    let class = LINEAR_CLASSES + pow - 11;
    if class < NUM_CLASSES {
        Some(class)
    } else {
        None
    }
}

#[inline(always)]
fn class_size(class: usize) -> usize {
    if class < LINEAR_CLASSES {
        (class + 1) << MIN_SHIFT
    } else {
        1 << (class - LINEAR_CLASSES + 11)
    }
}

#[inline(always)]
fn class_layout(class: usize) -> Layout {
    // SAFETY: class sizes are non-zero multiples of 64 well below `isize::MAX`, and `ALIGN` is
    // a power of two.
    unsafe { Layout::from_size_align_unchecked(class_size(class), ALIGN) }
}

/// Allocate memory for `layout`, reusing a cached block when one is free.
#[inline]
pub(crate) fn allocate(layout: Layout) -> *mut u8 {
    let p = match class_of(layout) {
        Some(class) => {
            let cached = CACHE
                .try_with(|c| {
                    let head = c.heads[class].get();
                    if head.is_null() {
                        ptr::null_mut()
                    } else {
                        // SAFETY: `head` is a free block of this class owned by this thread's
                        // cache; its first word holds the next pointer.
                        unsafe { c.heads[class].set((*head).next) };
                        c.counts[class].set(c.counts[class].get() - 1);
                        head as *mut u8
                    }
                })
                .unwrap_or(ptr::null_mut());
            if !cached.is_null() {
                return cached;
            }
            // SAFETY: the class layout has a non-zero size.
            unsafe { alloc::alloc(class_layout(class)) }
        }
        // SAFETY: task and channel layouts are never zero-sized: they hold at least a header.
        None => unsafe { alloc::alloc(layout) },
    };
    if p.is_null() {
        alloc::handle_alloc_error(layout);
    }
    p
}

/// Free memory obtained from [`allocate`] with the same `layout` to the
/// global allocator, for a thread that would never reuse it.
pub(crate) unsafe fn free(p: *mut u8, layout: Layout) {
    let layout = class_of(layout).map_or(layout, class_layout);
    // SAFETY: the caller got `p` from `allocate`, which used this layout.
    unsafe { alloc::dealloc(p, layout) }
}

/// Return memory obtained from [`allocate`] with the same `layout`.
#[inline]
pub(crate) unsafe fn deallocate(p: *mut u8, layout: Layout) {
    // SAFETY: the caller upholds this function's safety contract.
    unsafe {
        match class_of(layout) {
            Some(class) => {
                let cached = CACHE
                    .try_with(|c| {
                        let limit = (MAX_CACHED_BYTES_PER_CLASS / class_size(class)) as u32;
                        if c.counts[class].get() >= limit {
                            return false;
                        }
                        let node = p as *mut FreeNode;
                        (*node).next = c.heads[class].get();
                        c.heads[class].set(node);
                        c.counts[class].set(c.counts[class].get() + 1);
                        true
                    })
                    .unwrap_or(false);
                if !cached {
                    alloc::dealloc(p, class_layout(class));
                }
            }
            None => alloc::dealloc(p, layout),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classes() {
        let l = |s| Layout::from_size_align(s, 8).unwrap();
        assert_eq!(class_of(l(1)), Some(0));
        assert_eq!(class_of(l(64)), Some(0));
        assert_eq!(class_of(l(65)), Some(1));
        assert_eq!(class_of(l(400)), Some(6));
        assert_eq!(class_size(6), 448);
        assert_eq!(class_of(l(1024)), Some(15));
        assert_eq!(class_of(l(1025)), Some(16));
        assert_eq!(class_size(16), 2048);
        assert_eq!(class_of(l(4096)), Some(17));
        assert_eq!(class_of(l(8192)), Some(18));
        assert_eq!(class_size(18), 8192);
        assert_eq!(class_of(l(8193)), None);
        assert_eq!(class_of(Layout::from_size_align(64, 128).unwrap()), None);
    }

    #[test]
    fn reuse() {
        let l = Layout::from_size_align(100, 8).unwrap();
        let a = allocate(l);
        // SAFETY: `a` came from `allocate` with the same layout.
        unsafe { deallocate(a, l) };
        let b = allocate(l);
        assert_eq!(a, b);
        // SAFETY: `b` came from `allocate` with the same layout.
        unsafe { deallocate(b, l) };
    }
}
