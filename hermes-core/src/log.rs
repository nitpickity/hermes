use Error::*;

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
struct Payload {
    key_start: u32,
    value_start: u32,
    end: u32,
}

impl Payload {
    fn size(&self) -> usize {
        (self.end - self.key_start) as usize
    }
}

#[derive(Clone, Copy, Default)]
struct Links {
    prev: u32,
    next: u32,
}

#[derive(Clone, Copy, Default)]
pub struct Slot {
    seq: u64,
    expires_at: u64,
    payload: Payload,
    // Publication order while live. Free slots reuse order.next for the free list.
    order: Links,
    // Next live slot in the same hash bucket.
    bucket_next: u32,
    // Bucket heads belong to the table, even when this slot is free.
    bucket_head: u32,
}

const NONE: u32 = u32::MAX;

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
// order and its hash bucket. Live payloads are disjoint, in bounds and in
// publication order. Their sizes sum to live_bytes.
pub struct Log<'a> {
    slots: &'a mut [Slot],
    arena: &'a mut [u8],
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

impl core::fmt::Debug for Log<'_> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Log")
            .field("head", &self.head())
            .field("len", &self.len())
            .finish_non_exhaustive()
    }
}

impl<'a> Log<'a> {
    /// Each slot holds one key. The payload arena uses 32-bit offsets.
    pub fn new(slots: &'a mut [Slot], arena: &'a mut [u8], now: u64) -> Result<Self, Error> {
        if arena.len() > u32::MAX as usize || slots.len() > u32::MAX as usize {
            return Err(InvalidStorage);
        }
        let mut free_slot = NONE;
        for (index, slot) in slots.iter_mut().enumerate().rev() {
            // Reused storage can still contain offsets into a previous arena.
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
            arena,
            live_keys: 0,
            live_bytes: 0,
            head_seq: 0,
            now,
            next_expiry: u64::MAX,
        })
    }

    /// Consume the log and recover its caller-owned buffers for reuse.
    /// The bytes are not erased. Pass both buffers to `Log::new` before reuse.
    pub fn into_storage(self) -> (&'a mut [Slot], &'a mut [u8]) {
        (self.slots, self.arena)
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
    pub(crate) fn scan(&self) -> Scan {
        Scan {
            through_seq: self.head_seq,
            emitted_seq: 0,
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
        Step::Entry(self.entry(slot))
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
            Some(self.entry(slot))
        })
    }

    fn entry(&self, slot: &Slot) -> Entry<'_> {
        let Payload {
            key_start,
            value_start,
            end,
        } = slot.payload;
        Entry {
            key: &self.arena[key_start as usize..value_start as usize],
            value: &self.arena[value_start as usize..end as usize],
            expires_at: slot.expires_at,
            seq: slot.seq,
        }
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
            if self.entry(slot).key == key {
                return Some(index);
            }
            index = slot.bucket_next;
        }
        None
    }

    pub fn get(&self, key: &[u8]) -> Option<Entry<'_>> {
        self.find(key)
            .map(|index| self.entry(&self.slots[index as usize]))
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
        let mut key_start = self
            .slots
            .get(self.last_slot as usize)
            .map_or(0, |slot| slot.payload.end as usize);
        let needs_pack = size > self.arena.len() - key_start;
        if needs_pack {
            let old_size = old_slot.map_or(0, |index| self.slots[index as usize].payload.size());
            if size > self.arena.len() - self.live_bytes + old_size {
                return Err(BytesFull);
            }
        }

        // All fallible checks are complete. Replacement frees its own slot.
        // After packing, key_start equals the surviving live byte count.
        if let Some(index) = old_slot {
            self.discard(index);
        }
        if needs_pack {
            key_start = self.pack();
        }
        let value_start = key_start + key.len();
        let end = value_start + value.len();
        self.arena[key_start..value_start].copy_from_slice(key);
        self.arena[value_start..end].copy_from_slice(value);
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
            payload: Payload {
                key_start: key_start as u32,
                value_start: value_start as u32,
                end: end as u32,
            },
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

    fn discard(&mut self, index: u32) {
        let slot = self.slots[index as usize];
        let bucket = self.bucket_index(self.entry(&slot).key);
        let mut predecessor = self.slots[bucket].bucket_head;
        if predecessor == index {
            self.slots[bucket].bucket_head = slot.bucket_next;
        } else {
            while self.slots[predecessor as usize].bucket_next != index {
                predecessor = self.slots[predecessor as usize].bucket_next;
            }
            self.slots[predecessor as usize].bucket_next = slot.bucket_next;
        }
        let Links { prev, next } = slot.order;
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
        self.live_bytes -= slot.payload.size();
        self.live_keys -= 1;
    }

    // Publication order is also byte order, so moving left never clobbers unread data.
    fn pack(&mut self) -> usize {
        let mut packed_end = 0;
        let mut index = self.first_slot;
        while index != NONE {
            let slot = &mut self.slots[index as usize];
            index = slot.order.next;
            let payload = &mut slot.payload;
            let gap = payload.key_start - packed_end;
            self.arena.copy_within(
                payload.key_start as usize..payload.end as usize,
                packed_end as usize,
            );
            payload.key_start -= gap;
            payload.value_start -= gap;
            payload.end -= gap;
            packed_end = payload.end;
        }
        packed_end as usize
    }

    pub fn delete(&mut self, key: &[u8]) -> Result<Option<u64>, Error> {
        let Some(index) = self.find(key) else {
            return Ok(None);
        };
        self.head_seq = self.head_seq.checked_add(1).ok_or(SequenceExhausted)?;
        self.discard(index);
        Ok(Some(self.head_seq))
    }

    pub fn advance(&mut self, now: u64) -> Result<(), Error> {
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
            let slot = self.slots[index as usize];
            if slot.expires_at <= now {
                self.discard(index);
            } else {
                self.next_expiry = self.next_expiry.min(slot.expires_at);
            }
            index = slot.order.next;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
