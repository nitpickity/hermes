#![no_std]
#![forbid(unsafe_code)]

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
pub struct Slot {
    seq: u64,
    expires_at: u64,
    start: u32,
    split: u32,
    end: u32,
    prev: u32,
    next: u32,
    chain: u32,
    // Bucket heads belong to the table, even when this slot is free.
    bucket: u32,
}

const NONE: u32 = u32::MAX;

impl Slot {
    fn size(&self) -> usize {
        (self.end - self.start) as usize
    }
}

pub struct Log<'a> {
    slots: &'a mut [Slot],
    bytes: &'a mut [u8],
    first: u32,
    last: u32,
    free: u32,
    len: usize,
    used: usize,
    head: u64,
    now: u64,
    // Removing the earliest entry can make this too early, never too late.
    next_expiry: u64,
}

impl<'a> Log<'a> {
    /// Each slot holds one key. The payload arena uses 32-bit offsets.
    pub fn new(slots: &'a mut [Slot], bytes: &'a mut [u8], now: u64) -> Result<Self, Error> {
        if bytes.len() > u32::MAX as usize || slots.len() > u32::MAX as usize {
            return Err(InvalidStorage);
        }
        let mut free = NONE;
        for (i, s) in slots.iter_mut().enumerate().rev() {
            s.bucket = NONE;
            s.next = free;
            free = i as u32;
        }
        Ok(Self {
            first: NONE,
            last: NONE,
            free,
            slots,
            bytes,
            len: 0,
            used: 0,
            head: 0,
            now,
            next_expiry: u64::MAX,
        })
    }

    pub fn head(&self) -> u64 {
        self.head
    }
    pub fn len(&self) -> usize {
        self.len
    }
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn iter(&self) -> impl Iterator<Item = Entry<'_>> {
        self.from_slot(self.first)
    }

    pub fn since(&self, after: u64) -> impl Iterator<Item = Entry<'_>> {
        let mut first = NONE;
        let mut i = self.last;
        while i != NONE && self.slots[i as usize].seq > after {
            first = i;
            i = self.slots[i as usize].prev;
        }
        self.from_slot(first)
    }

    fn from_slot(&self, mut i: u32) -> impl Iterator<Item = Entry<'_>> {
        core::iter::from_fn(move || {
            let s = self.slots.get(i as usize)?;
            i = s.next;
            Some(self.entry(s))
        })
    }

    fn entry(&self, s: &Slot) -> Entry<'_> {
        Entry {
            key: &self.bytes[s.start as usize..s.split as usize],
            value: &self.bytes[s.split as usize..s.end as usize],
            expires_at: s.expires_at,
            seq: s.seq,
        }
    }

    fn bucket(&self, key: &[u8]) -> usize {
        let hash = key
            .iter()
            .fold(2166136261u32, |h, &b| (h ^ b as u32).wrapping_mul(16777619));
        hash as usize % self.slots.len().max(1)
    }

    fn find(&self, key: &[u8]) -> Option<u32> {
        let mut i = self.slots.get(self.bucket(key))?.bucket;
        while i != NONE {
            let s = &self.slots[i as usize];
            if self.entry(s).key == key {
                return Some(i);
            }
            i = s.chain;
        }
        None
    }

    pub fn get(&self, key: &[u8]) -> Option<Entry<'_>> {
        self.find(key).map(|i| self.entry(&self.slots[i as usize]))
    }

    pub fn put(&mut self, key: &[u8], value: &[u8], expires_at: u64) -> Result<u64, Error> {
        let seq = self.head.checked_add(1).ok_or(SequenceExhausted)?;
        let old = self.find(key);
        if expires_at <= self.now {
            if let Some(i) = old {
                self.discard(i);
            }
            self.head = seq;
            return Ok(seq);
        }
        if old.is_none() && self.len == self.slots.len() {
            return Err(KeysFull);
        }

        let size = key.len().checked_add(value.len()).ok_or(BytesFull)?;
        let mut start = self
            .slots
            .get(self.last as usize)
            .map_or(0, |s| s.end as usize);
        let pack = size > self.bytes.len() - start;
        if pack {
            let credit = old.map_or(0, |i| self.slots[i as usize].size());
            if size > self.bytes.len() - self.used + credit {
                return Err(BytesFull);
            }
        }

        if let Some(i) = old {
            self.discard(i);
        }
        if pack {
            start = self.pack();
        }
        let split = start + key.len();
        let end = split + value.len();
        self.bytes[start..split].copy_from_slice(key);
        self.bytes[split..end].copy_from_slice(value);
        let i = self.free;
        self.free = self.slots[i as usize].next;
        let bucket = self.bucket(key);
        let chain = self.slots[bucket].bucket;
        self.slots[bucket].bucket = i;
        if self.last == NONE {
            self.first = i;
        } else {
            self.slots[self.last as usize].next = i;
        }
        self.slots[i as usize] = Slot {
            bucket: self.slots[i as usize].bucket,
            chain,
            prev: self.last,
            next: NONE,
            seq,
            expires_at,
            start: start as u32,
            split: split as u32,
            end: end as u32,
        };
        self.last = i;
        self.next_expiry = self.next_expiry.min(expires_at);
        self.used += size;
        self.len += 1;
        self.head = seq;
        Ok(seq)
    }

    fn discard(&mut self, i: u32) {
        let s = self.slots[i as usize];
        let bucket = self.bucket(self.entry(&s).key);
        let mut link = self.slots[bucket].bucket;
        if link == i {
            self.slots[bucket].bucket = s.chain;
        } else {
            while self.slots[link as usize].chain != i {
                link = self.slots[link as usize].chain;
            }
            self.slots[link as usize].chain = s.chain;
        }
        if s.prev == NONE {
            self.first = s.next;
        } else {
            self.slots[s.prev as usize].next = s.next;
        }
        if s.next == NONE {
            self.last = s.prev;
        } else {
            self.slots[s.next as usize].prev = s.prev;
        }
        self.slots[i as usize].next = self.free;
        self.free = i;
        self.used -= s.size();
        self.len -= 1;
    }

    // Publication order is also byte order, so moving left never clobbers unread data.
    fn pack(&mut self) -> usize {
        let mut end = 0;
        let mut i = self.first;
        while i != NONE {
            let s = &mut self.slots[i as usize];
            i = s.next;
            let gap = s.start - end;
            self.bytes
                .copy_within(s.start as usize..s.end as usize, end as usize);
            s.start -= gap;
            s.split -= gap;
            s.end -= gap;
            end = s.end;
        }
        end as usize
    }

    pub fn remove(&mut self, key: &[u8]) -> Result<Option<u64>, Error> {
        let Some(i) = self.find(key) else {
            return Ok(None);
        };
        self.head = self.head.checked_add(1).ok_or(SequenceExhausted)?;
        self.discard(i);
        Ok(Some(self.head))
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
        let mut i = self.first;
        while i != NONE {
            let s = self.slots[i as usize];
            if s.expires_at <= now {
                self.discard(i);
            } else {
                self.next_expiry = self.next_expiry.min(s.expires_at);
            }
            i = s.next;
        }
        Ok(())
    }
}

#[test]
fn exhausted_sequence_still_allows_expiration() {
    let mut slots = [Slot::default()];
    let mut log = Log::new(&mut slots, &mut [], 0).unwrap();
    log.head = u64::MAX - 1;
    assert_eq!(log.put(b"", b"", 1), Ok(u64::MAX));
    assert_eq!(log.put(b"a", b"b", 2), Err(SequenceExhausted));
    assert_eq!(log.remove(b""), Err(SequenceExhausted));
    assert_eq!(log.get(b"").unwrap().seq, u64::MAX);
    log.advance(1).unwrap();
    assert_eq!(log.remove(b""), Ok(None));
}
