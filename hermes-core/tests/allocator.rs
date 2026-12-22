use core::alloc::{AllocError, Allocator, Layout};
use core::cell::{Cell, UnsafeCell};
use core::ptr::NonNull;
use hermes_core::{Error, Frame, Log, Slot, Topic, TopicError};

const SIZE: usize = 8;
#[derive(Default)]
struct Pool {
    blocks: [UnsafeCell<[u8; SIZE]>; 2],
    used: [Cell<Option<Layout>>; 2],
}

impl Pool {
    fn live(&self) -> usize {
        self.used.iter().filter(|cell| cell.get().is_some()).count()
    }
}

// SAFETY: single-threaded, borrowed in place. Each live block has its own
// UnsafeCell and stays reserved until the matching deallocation.
unsafe impl Allocator for &Pool {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        if layout.align() != 1 || layout.size() > SIZE {
            return Err(AllocError);
        }
        let i = self
            .used
            .iter()
            .position(|s| s.get().is_none())
            .ok_or(AllocError)?;
        self.used[i].set(Some(layout));
        let ptr = NonNull::new(self.blocks[i].get().cast()).unwrap();
        Ok(NonNull::slice_from_raw_parts(ptr, SIZE))
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        let i = self
            .blocks
            .iter()
            .position(|b| b.get().cast() == ptr.as_ptr())
            .unwrap();
        let original = self.used[i].take().unwrap();
        assert_eq!(layout.align(), original.align());
        assert!((original.size()..=SIZE).contains(&layout.size()));
    }
}

#[test]
fn full_pool_reuses_blocks_and_preserves_failed_writes() {
    let pool = &Pool::default();
    let mut slots = [Slot::EMPTY; 3];
    let mut log = Log::new(&mut slots, pool, 64, 10).unwrap();
    assert_eq!(log.put(b"A", b"x", 20), Ok(1));
    assert_eq!(log.put(b"B", b"y", 30), Ok(2));
    assert_eq!(pool.live(), 2);
    assert_eq!(log.put(b"C", b"", 40), Err(Error::BytesFull));
    assert_eq!(log.put(b"A", b"12345678", 40), Err(Error::BytesFull));
    assert_eq!(log.head(), 2);
    assert_eq!(log.now(), 10);
    assert!(
        log.iter()
            .map(|e| (e.key, e.value, e.expires_at, e.seq))
            .eq([(&b"A"[..], &b"x"[..], 20, 1), (b"B", b"y", 30, 2)])
    );
    // The allocator returned eight bytes even though we requested only two.
    assert_eq!(log.put(b"A", b"1234567", 50), Ok(3));
    assert!(log.iter().map(|e| e.seq).eq([2, 3]));
    assert_eq!(log.get(b"A").unwrap().value, b"1234567");
    // An optional shrink must still succeed with no free blocks.
    assert_eq!(log.put(b"A", b"v", 50), Ok(4));
    assert_eq!(log.get(b"A").unwrap().value, b"v");
    assert_eq!(pool.live(), 2);
    assert_eq!(log.put(b"", b"", 50), Ok(5));
    assert_eq!(log.put(b"C", b"", 40), Err(Error::KeysFull));
    assert_eq!(log.put(b"", b"x", 50), Err(Error::BytesFull));
    assert_eq!(log.get(b"").unwrap().value, b"");
    log.advance(30).unwrap();
    assert_eq!(pool.live(), 1);
    assert_eq!(log.put(b"", b"x", 50), Ok(6));
    assert_eq!(log.put(b"", b"", 50), Ok(7));
    assert_eq!(pool.live(), 1);
    assert_eq!(log.put(b"C", b"x", 50), Ok(8));
    assert_eq!(log.put(b"C", b"too large", 30), Ok(9));
    assert_eq!(pool.live(), 1);
    assert_eq!(log.delete(b"A"), Ok(Some(10)));
    assert_eq!(pool.live(), 0);
    log.put(b"D", b"y", 55).unwrap();
    drop(log);
    assert_eq!(pool.live(), 0);
    let next = Log::new(&mut slots, pool, 64, 0).unwrap();
    assert!(next.is_empty());
}

#[test]
fn failed_replacement_does_not_reach_the_ring() {
    let pool = &Pool::default();
    let mut slots = [Slot::EMPTY];
    let mut history = [0; 128];
    let mut log = Log::new(&mut slots, pool, 64, 0).unwrap();
    log.put(b"a", b"x", 5).unwrap();
    let mut topic = Topic::from_log(log, &mut history).unwrap();
    let mut sub = topic.subscribe();
    let mut buf = [0; 128];
    assert_eq!(
        topic.put(b"a", b"too large", 6),
        Err(TopicError::Storage(Error::BytesFull))
    );
    let n = topic.read(&mut sub, &mut buf).unwrap();
    let (Frame::Put(e), _) = Frame::decode(&buf[..n]).unwrap().unwrap() else {
        panic!()
    };
    assert_eq!((e.value, e.seq, e.expires_at), (&b"x"[..], 1, 5));
    let n = topic.read(&mut sub, &mut buf).unwrap();
    assert_eq!(
        Frame::decode(&buf[..n]),
        Ok(Some((Frame::Ready { head: 1 }, &[][..])))
    );
    assert!(!topic.has_pending(&sub).unwrap());
    topic.put(b"a", b"ok", 7).unwrap();
    let n = topic.read(&mut sub, &mut buf).unwrap();
    let (Frame::Put(e), _) = Frame::decode(&buf[..n]).unwrap().unwrap() else {
        panic!()
    };
    assert_eq!((e.value, e.seq), (&b"ok"[..], 2));
    drop(topic);
    assert_eq!(pool.live(), 0);
}

#[test]
fn growing_and_shrinking_preserves_other_blocks_and_copies_input() {
    let heap = std::alloc::System;
    let mut slots = [Slot::EMPTY; 2];
    let mut log = Log::new(&mut slots, &heap, 1024, 0).unwrap();
    let mut value = [42; 256];
    log.put(b"a", &value, 1).unwrap();
    value.fill(7);
    assert_eq!(log.get(b"a").unwrap().value, &[42; 256]);
    log.put(b"b", b"v", 2).unwrap();
    let b = log.get(b"b").unwrap().value.as_ptr();
    for size in [0, 1, 16, 200, 1, 256] {
        log.put(b"a", &value[..size], 3).unwrap();
        assert_eq!(log.get(b"b").unwrap().value.as_ptr(), b);
        assert_eq!(log.get(b"a").unwrap().value, &value[..size]);
        assert!(log.since(2).map(|e| e.key).eq([&b"a"[..]]));
    }
    log.advance(2).unwrap();
    assert_eq!(log.len(), 1);
    assert_eq!(log.get(b"a").unwrap().seq, 8);
}

#[test]
fn logical_limit_applies_even_when_the_block_has_spare_capacity() {
    let pool = &Pool::default();
    let mut slots = [Slot::EMPTY; 2];
    let mut log = Log::new(&mut slots, pool, 4, 0).unwrap();
    log.put(b"a", b"x", 10).unwrap();
    log.put(b"b", b"y", 20).unwrap();
    // Two eight-byte blocks are live, but only four logical bytes are allowed.
    assert_eq!(log.put(b"a", b"xx", 30), Err(Error::BytesFull));
    assert_eq!(log.head(), 2);
    assert_eq!(log.get(b"a").unwrap().expires_at, 10);
    assert_eq!(log.delete(b"b"), Ok(Some(3)));
    assert_eq!(log.put(b"a", b"xyz", 30), Ok(4));
    assert_eq!(log.get(b"a").unwrap().value, b"xyz");
    assert_eq!(pool.live(), 1);
}
