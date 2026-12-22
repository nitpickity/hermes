//! One writer, one dedicated jemalloc 5 arena and one explicit thread cache.
//! The extent hooks and all payloads live in a single fixed anonymous mapping.
#![allow(unsafe_code)]
use std::alloc::{AllocError, Allocator, Layout};
use std::ffi::{CStr, c_char, c_int, c_uint, c_void};
use std::io::{self, Write};
use std::ptr::{NonNull, null_mut};
use std::sync::atomic::{AtomicUsize, Ordering};

type Ptr = *mut c_void;
#[link(name = "libjemalloc.so.2", kind = "dylib", modifiers = "+verbatim")]
unsafe extern "C" {
    fn mallctl(name: *const c_char, out: Ptr, len: *mut usize, input: Ptr, size: usize) -> c_int;
    fn mallocx(n: usize, flags: c_int) -> Ptr;
    fn sallocx(p: Ptr, flags: c_int) -> usize;
    fn dallocx(p: Ptr, flags: c_int);
}
// jemalloc's extent_hooks_t is the prefix at offset zero. NULL deallocation,
// destroy, commit, decommit and purge hooks leave the whole mapping intact.
#[repr(C)]
struct Source {
    alloc:
        unsafe extern "C" fn(*mut Source, Ptr, usize, usize, *mut bool, *mut bool, c_uint) -> Ptr,
    unused: [Option<extern "C" fn()>; 6],
    split: extern "C" fn(*mut Source, Ptr, usize, usize, usize, bool, c_uint) -> bool,
    merge: extern "C" fn(*mut Source, Ptr, usize, Ptr, usize, bool, c_uint) -> bool,
    next: AtomicUsize,
    len: usize,
}

// False means success. Adjacent ranges in this mapping may be subdivided
// and joined by jemalloc without changing the backing memory.
extern "C" fn split(
    _: *mut Source,
    _: Ptr,
    _: usize,
    _: usize,
    _: usize,
    _: bool,
    _: c_uint,
) -> bool {
    false
}
extern "C" fn merge(
    _: *mut Source,
    _: Ptr,
    _: usize,
    _: Ptr,
    _: usize,
    _: bool,
    _: c_uint,
) -> bool {
    false
}

unsafe extern "C" fn supply(
    base: *mut Source,
    at: Ptr,
    n: usize,
    align: usize,
    zero: *mut bool,
    commit: *mut bool,
    _: c_uint,
) -> Ptr {
    // SAFETY: the mapping stays pinned until the arena is destroyed.
    let source = unsafe { &*base };
    let mut offset = source.next.load(Ordering::Relaxed);
    loop {
        // jemalloc requests a nonzero power-of-two alignment.
        let pad = (base.addr() + offset).wrapping_neg() & align.wrapping_sub(1);
        if pad > source.len - offset || n > source.len - offset - pad {
            return null_mut();
        }
        let start = offset + pad;
        let p = base.cast::<u8>().wrapping_add(start).cast();
        if !at.is_null() && at != p {
            return null_mut();
        }
        match source.next.compare_exchange_weak(
            offset,
            start + n,
            Ordering::Relaxed,
            Ordering::Relaxed,
        ) {
            Ok(_) => {
                // SAFETY: jemalloc supplies writable flags. This range has
                // never been handed out, so the anonymous pages are zeroed.
                unsafe {
                    *zero = true;
                    *commit = true;
                }
                return p;
            }
            Err(actual) => offset = actual,
        }
    }
}

fn control(name: &CStr, out: Option<&mut c_uint>, input: Ptr, size: usize) -> io::Result<()> {
    let mut len = size_of::<c_uint>();
    let (ptr, len_ptr) = match out {
        Some(id) => (std::ptr::from_mut(id).cast(), &mut len as *mut usize),
        None => (null_mut(), null_mut()),
    };
    // SAFETY: private callers use unsigned IDs, an extent_hooks_t pointer
    // for arenas.create, and no data for arena destruction.
    let code = unsafe { mallctl(name.as_ptr(), ptr, len_ptr, input, size) };
    if code == 0 {
        Ok(())
    } else {
        Err(io::Error::from_raw_os_error(code))
    }
}

// NonNull keeps the private cache local to the writer thread.
pub(crate) struct Arena {
    base: NonNull<Source>,
    len: usize,
    id: Option<c_uint>,
    cache: Option<c_uint>,
    flags: c_int,
}

impl Arena {
    pub(crate) fn new(len: usize) -> io::Result<Self> {
        if len < size_of::<Source>() || len > isize::MAX as usize {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid arena size",
            ));
        }
        // SAFETY: private anonymous mapping with no requested address,
        // file descriptor or offset. The arena owns it until destruction.
        let raw = unsafe {
            libc::mmap(
                null_mut(),
                len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        if raw == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        let Some(base) = NonNull::new(raw.cast::<Source>()) else {
            // SAFETY: a successful mapping at address zero cannot host Rust references.
            unsafe {
                libc::munmap(raw, len);
            }
            return Err(io::Error::other("null arena mapping"));
        };
        // SAFETY: a fresh page-aligned mapping, large enough for Source.
        unsafe {
            base.write(Source {
                alloc: supply,
                unused: [None; 6],
                split,
                merge,
                next: AtomicUsize::new(size_of::<Source>()),
                len,
            })
        };
        let mut arena = Self {
            base,
            len,
            id: None,
            cache: None,
            flags: 0,
        };
        let mut hooks = base.as_ptr();
        let mut id = 0;
        control(
            c"arenas.create",
            Some(&mut id),
            std::ptr::from_mut(&mut hooks).cast(),
            size_of::<Ptr>(),
        )?;
        arena.id = Some(id);
        let mut tc = 0;
        control(c"tcache.create", Some(&mut tc), null_mut(), 0)?;
        arena.cache = Some(tc);
        // MALLOCX_ARENA and MALLOCX_TCACHE occupy disjoint fields.
        if id >= 2047 || tc >= 4094 {
            return Err(io::Error::other("jemalloc ID overflow"));
        }
        arena.flags = (((id + 1) << 20) | ((tc + 2) << 8)) as c_int;
        Ok(arena)
    }

    pub(crate) fn check_frame(&self, n: usize) -> io::Result<()> {
        if n == 0 {
            return Ok(());
        }
        let layout = Layout::array::<u8>(n).map_err(io::Error::other)?;
        let p = self.allocate(layout).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "arena cannot hold maximum frame payload",
            )
        })?;
        // SAFETY: this just-allocated block has not been published.
        unsafe { self.deallocate(p.cast(), layout) };
        Ok(())
    }
}

// SAFETY: live blocks are disjoint, aligned for u8 and pinned in this
// mapping. The dedicated cache never handles other arenas' allocations.
unsafe impl Allocator for Arena {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        let n = layout.size();
        if layout.align() != 1 || n == 0 || n > self.len {
            return Err(AllocError);
        }
        // SAFETY: nonzero request with live arena and cache identifiers.
        let p = NonNull::new(unsafe { mallocx(n, self.flags) }).ok_or(AllocError)?;
        // SAFETY: p is a live mallocx allocation.
        let usable = unsafe { sallocx(p.as_ptr(), 0) };
        let offset = p.as_ptr().addr().wrapping_sub(self.base.as_ptr().addr());
        if offset < size_of::<Source>()
            || offset > self.len
            || usable < n
            || usable > self.len - offset
        {
            // SAFETY: reject any unexpected range without caching it here.
            unsafe { dallocx(p.as_ptr(), 1 << 8) }; // MALLOCX_TCACHE_NONE
            return Err(AllocError);
        }
        Ok(NonNull::slice_from_raw_parts(p.cast(), usable))
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, _: Layout) {
        // SAFETY: the caller returns a live block allocated by this arena.
        unsafe { dallocx(ptr.as_ptr().cast(), self.flags) };
    }
}

impl Arena {
    // SAFETY: called once from Drop after all borrowers have gone away.
    unsafe fn destroy(&mut self) -> io::Result<()> {
        // Never unmap memory still reachable from jemalloc on teardown failure.
        if let Some(mut tc) = self.cache {
            control(
                c"tcache.destroy",
                None,
                std::ptr::from_mut(&mut tc).cast(),
                size_of::<c_uint>(),
            )?;
        }
        if let Some(id) = self.id {
            // Fixed space for the name and up to ten decimal digits.
            let mut name = [0; 32];
            write!(&mut name[..], "arena.{id}.destroy")?;
            control(
                CStr::from_bytes_until_nul(&name).map_err(io::Error::other)?,
                None,
                null_mut(),
                0,
            )?;
        }
        // SAFETY: no allocator or hook can use the mapping after destruction.
        if unsafe { libc::munmap(self.base.as_ptr().cast(), self.len) } != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
}

impl Drop for Arena {
    fn drop(&mut self) {
        // SAFETY: the owner is unique and no other code calls destroy.
        if let Err(error) = unsafe { self.destroy() } {
            let _ = writeln!(io::stderr(), "could not release jemalloc arena: {error}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hermes_core::{Error, Log, Slot};

    #[test]
    fn bounded_arenas_reject_pressure_and_release_for_reuse() {
        assert!(Arena::new(0).is_err());
        assert!(Arena::new(4096).is_err());
        const LIMIT: usize = 8 << 20;
        for _ in 0..3 {
            let heap = Arena::new(LIMIT).unwrap();
            heap.check_frame(65536).unwrap();
            assert!(heap.check_frame(LIMIT).is_err());
            let mut slots = [Slot::EMPTY; 128];
            let mut log = Log::new(&mut slots, &heap, LIMIT, 0).unwrap();
            let value = vec![42; 65535];
            let mut filled = 0;
            for k in 0..128 {
                match log.put(&[k], &value, 1) {
                    Ok(_) => filled += 1,
                    Err(Error::BytesFull) => break,
                    other => panic!("unexpected {other:?}"),
                }
            }
            assert!((1..128).contains(&filled));
            assert_eq!(log.len(), filled);
            assert_eq!(log.head(), filled as u64);
            for e in log.iter() {
                let offset = e.key.as_ptr().addr() - heap.base.as_ptr().addr();
                assert!(offset + 65536 <= LIMIT);
                assert_eq!(e.value, value);
            }
            assert_eq!(log.put(&[0], &value, 1), Ok(filled as u64 + 1));
            log.advance(1).unwrap();
            for k in 0..filled {
                log.put(&[k as u8], &value, 2).unwrap();
            }
        }
    }
}
