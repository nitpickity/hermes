//! Own each payload and return it to the allocator that created it.
use super::Error;
use core::alloc::{Allocator, Layout};
use core::mem::MaybeUninit;
use core::ptr::NonNull;

pub(super) struct Block<A: Allocator> {
    heap: A,
    ptr: NonNull<u8>,
    layout: Layout,
    capacity: usize,
    len: u32,
    key_len: u32,
}

#[allow(unsafe_code)]
impl<A: Allocator> Block<A> {
    pub(super) fn len(&self) -> usize {
        self.len as usize
    }

    // None means reuse the previous block, or no storage for an empty pair.
    pub(super) fn prepare(heap: A, old: Option<&Self>, size: usize) -> Result<Option<Self>, Error> {
        if size == 0 {
            return Ok(None);
        }
        if size > u32::MAX as usize {
            return Err(Error::BytesFull);
        }
        if let Some(block) = old
            && size <= block.capacity
        {
            // Give large blocks back to other keys. A failed optional shrink
            // leaves a fitting block, so it cannot reject the replacement.
            if block.capacity > size.saturating_mul(2) {
                return Ok(Self::new(heap, size).ok());
            }
            return Ok(None);
        }
        Self::new(heap, size).map(Some)
    }

    fn new(heap: A, size: usize) -> Result<Self, Error> {
        let layout = Layout::array::<u8>(size).map_err(|_| Error::BytesFull)?;
        let allocation = heap.allocate(layout).map_err(|_| Error::BytesFull)?;
        Ok(Self {
            heap,
            ptr: allocation.cast(),
            layout,
            capacity: allocation.len(),
            len: 0,
            key_len: 0,
        })
    }

    pub(super) fn write(&mut self, key: &[u8], value: &[u8]) {
        let len = key.len() + value.len();
        // SAFETY: the allocator granted this entire range to this unique
        // owner. Spare capacity may be uninitialized, hence MaybeUninit.
        let bytes = unsafe {
            core::slice::from_raw_parts_mut(
                self.ptr.cast::<MaybeUninit<u8>>().as_ptr(),
                self.capacity,
            )
        };
        // put checked the sum and prepare ensured it fits both capacity and u32.
        let (k, v) = bytes[..len].split_at_mut(key.len());
        k.write_copy_of_slice(key);
        v.write_copy_of_slice(value);
        self.key_len = key.len() as u32;
        self.len = len as u32;
    }

    pub(super) fn parts(&self) -> (&[u8], &[u8]) {
        // SAFETY: only write extends the initialized prefix. The slice borrows
        // this owner, so no overwrite or deallocation can occur while it lives.
        let bytes = unsafe { core::slice::from_raw_parts(self.ptr.as_ptr(), self.len()) };
        bytes.split_at(self.key_len as usize)
    }
}

#[allow(unsafe_code)]
impl<A: Allocator> Drop for Block<A> {
    fn drop(&mut self) {
        // SAFETY: this unique owner retains the original allocator and layout.
        unsafe { self.heap.deallocate(self.ptr, self.layout) }
    }
}

// SAFETY: this unique owner only moves bytes and its allocator together.
// The allocation remains valid when the allocator moves to another thread.
#[allow(unsafe_code)]
unsafe impl<A: Allocator + Send> Send for Block<A> {}
