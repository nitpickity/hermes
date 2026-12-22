use Error::*;
use core::alloc::Allocator;

mod allocated;
use allocated::Block;

#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    InvalidStorage,
    SequenceExhausted,
    KeysFull,
    BytesFull,
    TimeReversed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Entry<'a> {
    pub key: &'a [u8],
    pub value: &'a [u8],
    pub expires_at: u64,
    pub seq: u64,
}

#[derive(Clone, Copy, Default)]
struct Links {
    prev: u32,
    next: u32,
}

/// One metadata slot. Initialize arrays with `[Slot::EMPTY; N]`.
pub struct Slot<A: Allocator> {
    seq: u64,
    expires_at: u64,
    payload: Option<Block<A>>,
    // Publication order while live. Free slots reuse order.next for the free list.
    order: Links,
    // Next live slot in the same hash bucket.
    bucket_next: u32,
    // Bucket heads belong to the table, even when this slot is free.
    bucket_head: u32,
}

const NONE: u32 = u32::MAX;

impl<A: Allocator> Slot<A> {
    pub const EMPTY: Self = Self {
        seq: 0,
        expires_at: 0,
        payload: None,
        order: Links {
            prev: NONE,
            next: NONE,
        },
        bucket_next: NONE,
        bucket_head: NONE,
    };

    fn entry(&self) -> Entry<'_> {
        let (key, value) = match &self.payload {
            Some(block) => block.parts(),
            None => (&[][..], &[][..]),
        };
        Entry {
            key,
            value,
            expires_at: self.expires_at,
            seq: self.seq,
        }
    }
}

impl<A: Allocator> Default for Slot<A> {
    fn default() -> Self {
        Self::EMPTY
    }
}

/// A resumable walk over survivors at or below the head captured by Log::scan.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Scan {
    through_seq: u64,
    emitted_seq: u64,
    next_slot: u32,
}

pub(crate) enum Step<'a> {
    Entry(Entry<'a>),
    /// Recovering a lost position. Count this against the work budget.
    Seek,
    Done,
}

// Each slot is either free (seq == 0) or linked once in both publication
// order and its hash bucket. Logical payload sizes sum to live_bytes.
pub struct Log<'a, A: Allocator + Copy> {
    slots: &'a mut [Slot<A>],
    heap: A,
    max_bytes: usize,
    first_slot: u32,
    last_slot: u32,
    free_slot: u32,
    live_keys: usize,
    live_bytes: usize,
    head_seq: u64,
    now: u64,
    // Removing the earliest entry can make this too early, never too late.
    next_expiry: u64,
}

impl<A: Allocator + Copy> core::fmt::Debug for Log<'_, A> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Log")
            .field("head", &self.head())
            .field("len", &self.len())
            .finish_non_exhaustive()
    }
}

impl<'a, A: Allocator + Copy> Log<'a, A> {
    /// Each slot holds one key. Pass a reference to a bounded allocator.
    /// The sum of live key and value lengths never exceeds max_bytes.
    /// Allocator exhaustion can return BytesFull earlier.
    pub fn new(
        slots: &'a mut [Slot<A>],
        heap: A,
        max_bytes: usize,
        now: u64,
    ) -> Result<Self, Error> {
        if slots.len() > u32::MAX as usize {
            return Err(InvalidStorage);
        }
        let mut free_slot = NONE;
        for (index, slot) in slots.iter_mut().enumerate().rev() {
            // Release any retained ownership, even if an earlier log was forgotten.
            slot.payload = None;
            slot.seq = 0;
            slot.bucket_head = NONE;
            slot.order.next = free_slot;
            free_slot = index as u32;
        }
        Ok(Self {
            first_slot: NONE,
            last_slot: NONE,
            free_slot,
            slots,
            heap,
            max_bytes,
            live_keys: 0,
            live_bytes: 0,
            head_seq: 0,
            now,
            next_expiry: u64::MAX,
        })
    }

    /// Consume the log, release the blocks and return the storage for reuse.
    pub fn into_storage(mut self) -> (&'a mut [Slot<A>], A, usize) {
        self.release();
        (core::mem::take(&mut self.slots), self.heap, self.max_bytes)
    }

    fn release(&mut self) {
        let mut i = self.first_slot;
        self.first_slot = NONE;
        while i != NONE {
            let slot = &mut self.slots[i as usize];
            slot.payload = None;
            slot.seq = 0;
            i = slot.order.next;
        }
    }

    /// The caller-supplied time of the last successful advance or construction.
    pub fn now(&self) -> u64 {
        self.now
    }

    pub fn head(&self) -> u64 {
        self.head_seq
    }
    pub fn len(&self) -> usize {
        self.live_keys
    }
    /// Bytes occupied by live keys and values, excluding gaps and metadata.
    pub(crate) fn live_bytes(&self) -> usize {
        self.live_bytes
    }
    pub fn is_empty(&self) -> bool {
        self.live_keys == 0
    }

    pub fn iter(&self) -> impl Iterator<Item = Entry<'_>> {
        self.iter_from_slot(self.first_slot)
    }

    /// Unlike iter(), this does not pin the log. A subsequent write can
    /// remove an unvisited entry. Only resume on the originating log.
    pub(crate) fn scan(&self, after: u64) -> Scan {
        Scan {
            through_seq: self.head_seq,
            emitted_seq: after,
            next_slot: self.first_slot,
        }
    }

    /// Inspect at most one candidate and its successor. A freed slot has
    /// sequence zero. A reused slot must be newer than the scan boundary.
    pub(crate) fn step(&self, scan: &mut Scan) -> Step<'_> {
        let Some(slot) = self.slots.get(scan.next_slot as usize) else {
            return Step::Done;
        };
        let invalidated = slot.seq == 0 || slot.seq > scan.through_seq;
        // Never follow a free-list link. On restart skip the emitted prefix.
        let next = if invalidated {
            self.first_slot
        } else {
            slot.order.next
        };
        scan.next_slot = match self.slots.get(next as usize) {
            Some(slot) if slot.seq <= scan.through_seq => next,
            _ => NONE,
        };
        if invalidated || slot.seq <= scan.emitted_seq {
            return Step::Seek;
        }
        scan.emitted_seq = slot.seq;
        Step::Entry(slot.entry())
    }

    /// Surviving entries only. This cannot replay deletes or superseded writes.
    pub fn since(&self, after_seq: u64) -> impl Iterator<Item = Entry<'_>> {
        let mut first_match = NONE;
        let mut index = self.last_slot;
        while index != NONE && self.slots[index as usize].seq > after_seq {
            first_match = index;
            index = self.slots[index as usize].order.prev;
        }
        self.iter_from_slot(first_match)
    }

    fn iter_from_slot(&self, mut index: u32) -> impl Iterator<Item = Entry<'_>> {
        core::iter::from_fn(move || {
            let slot = self.slots.get(index as usize)?;
            index = slot.order.next;
            Some(slot.entry())
        })
    }

    fn bucket_index(&self, key: &[u8]) -> usize {
        let hash = key.iter().fold(2166136261u32, |hash, &byte| {
            (hash ^ byte as u32).wrapping_mul(16777619)
        });
        hash as usize % self.slots.len().max(1)
    }

    fn find(&self, key: &[u8]) -> Option<u32> {
        let mut index = self.slots.get(self.bucket_index(key))?.bucket_head;
        while index != NONE {
            let slot = &self.slots[index as usize];
            if slot.entry().key == key {
                return Some(index);
            }
            index = slot.bucket_next;
        }
        None
    }

    pub fn get(&self, key: &[u8]) -> Option<Entry<'_>> {
        self.find(key)
            .map(|index| self.slots[index as usize].entry())
    }

    pub fn put(&mut self, key: &[u8], value: &[u8], expires_at: u64) -> Result<u64, Error> {
        let seq = self.head_seq.checked_add(1).ok_or(SequenceExhausted)?;
        let old_slot = self.find(key);
        if expires_at <= self.now {
            if let Some(index) = old_slot {
                self.discard(index);
            }
            self.head_seq = seq;
            return Ok(seq);
        }
        if old_slot.is_none() && self.live_keys == self.slots.len() {
            return Err(KeysFull);
        }

        let size = key.len().checked_add(value.len()).ok_or(BytesFull)?;
        let old = old_slot.and_then(|i| self.slots[i as usize].payload.as_ref());
        let surviving = self.live_bytes - old.map_or(0, Block::len);
        if size > self.max_bytes - surviving {
            return Err(BytesFull);
        }
        let fresh = Block::prepare(self.heap, old, size)?;
        // Unlink only after growth succeeds. Shrinking can always reuse the old block.
        let previous = old_slot.and_then(|i| self.discard(i));
        let mut payload = if size == 0 { None } else { fresh.or(previous) };
        if let Some(block) = &mut payload {
            block.write(key, value);
        }
        let index = self.free_slot;
        self.free_slot = self.slots[index as usize].order.next;
        let bucket = self.bucket_index(key);
        let bucket_next = self.slots[bucket].bucket_head;
        self.slots[bucket].bucket_head = index;
        if self.last_slot == NONE {
            self.first_slot = index;
        } else {
            self.slots[self.last_slot as usize].order.next = index;
        }
        self.slots[index as usize] = Slot {
            seq,
            expires_at,
            payload,
            order: Links {
                prev: self.last_slot,
                next: NONE,
            },
            bucket_next,
            // Preserve the updated head even when index is its own bucket.
            bucket_head: self.slots[index as usize].bucket_head,
        };
        self.last_slot = index;
        self.next_expiry = self.next_expiry.min(expires_at);
        self.live_bytes += size;
        self.live_keys += 1;
        self.head_seq = seq;
        Ok(seq)
    }

    fn discard(&mut self, index: u32) -> Option<Block<A>> {
        let slot = &self.slots[index as usize];
        let bucket_next = slot.bucket_next;
        let size = slot.payload.as_ref().map_or(0, Block::len);
        let bucket = self.bucket_index(slot.entry().key);
        let Links { prev, next } = slot.order;
        let mut predecessor = self.slots[bucket].bucket_head;
        if predecessor == index {
            self.slots[bucket].bucket_head = bucket_next;
        } else {
            while self.slots[predecessor as usize].bucket_next != index {
                predecessor = self.slots[predecessor as usize].bucket_next;
            }
            self.slots[predecessor as usize].bucket_next = bucket_next;
        }
        if prev == NONE {
            self.first_slot = next;
        } else {
            self.slots[prev as usize].order.next = next;
        }
        if next == NONE {
            self.last_slot = prev;
        } else {
            self.slots[next as usize].order.prev = prev;
        }
        self.slots[index as usize].seq = 0;
        self.slots[index as usize].order.next = self.free_slot;
        self.free_slot = index;
        self.live_bytes -= size;
        self.live_keys -= 1;
        self.slots[index as usize].payload.take()
    }

    pub fn delete(&mut self, key: &[u8]) -> Result<Option<u64>, Error> {
        let Some(index) = self.find(key) else {
            return Ok(None);
        };
        self.head_seq = self.head_seq.checked_add(1).ok_or(SequenceExhausted)?;
        self.discard(index);
        Ok(Some(self.head_seq))
    }

    pub(crate) fn latest_slot(&self) -> u32 {
        self.last_slot
    }

    // A replacement or reuse changes the sequence. A free slot has sequence zero.
    pub(crate) fn resolve(&self, index: u32, seq: u64) -> Option<Entry<'_>> {
        let slot = self.slots.get(index as usize)?;
        (slot.seq == seq).then(|| slot.entry())
    }

    pub fn advance(&mut self, now: u64) -> Result<(), Error> {
        self.advance_with(now, |_| {})
    }

    pub(crate) fn advance_with(
        &mut self,
        now: u64,
        mut expired: impl FnMut(Entry<'_>),
    ) -> Result<(), Error> {
        if now < self.now {
            return Err(TimeReversed);
        }
        if now == self.now {
            return Ok(());
        }
        self.now = now;
        if now < self.next_expiry {
            return Ok(());
        }
        self.next_expiry = u64::MAX;
        let mut index = self.first_slot;
        while index != NONE {
            let slot = &self.slots[index as usize];
            let next = slot.order.next;
            if slot.expires_at <= now {
                expired(slot.entry());
                self.discard(index);
            } else {
                self.next_expiry = self.next_expiry.min(slot.expires_at);
            }
            index = next;
        }
        Ok(())
    }
}

impl<A: Allocator + Copy> Drop for Log<'_, A> {
    fn drop(&mut self) {
        self.release();
    }
}

#[cfg(test)]
mod tests;
