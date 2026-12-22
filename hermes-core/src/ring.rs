use crate::wire::{Header, Tag};
use crate::{HEADER, TopicError};

// A publication's sequence determines its cell. Live cells hold slot
// indices. Larger numbers point into the circular removal-key storage.
const FIRST_KEY: u64 = 1 << 32;

pub(crate) enum Change {
    Slot(u32),
    Removal(u64),
}

pub(crate) struct Ring<'a> {
    cells: &'a mut [[u8; 8]],
    keys: &'a mut [u8],
    end: u64,
    // No sequence at or below this boundary has a readable cell.
    floor: u64,
    // Above this sequence every change is represented by a surviving
    // value or a later replacement. Preloaded history is unknown.
    last_removal: u64,
}

impl<'a> Ring<'a> {
    pub(crate) fn new(bytes: &'a mut [u8], head: u64) -> Result<Self, TopicError> {
        let (cells, keys) = bytes.split_at_mut(bytes.len() / 16 * 8);
        Self::with_buffers(cells, keys, head)
    }

    pub(crate) fn with_buffers(
        cells: &'a mut [u8],
        keys: &'a mut [u8],
        head: u64,
    ) -> Result<Self, TopicError> {
        let (cells, _) = cells.as_chunks_mut::<8>();
        if cells.is_empty() || keys.len() < 4 {
            return Err(TopicError::FrameTooLarge);
        }
        Ok(Self {
            cells,
            keys,
            end: FIRST_KEY,
            floor: head,
            last_removal: head,
        })
    }

    fn capacity(&self) -> u64 {
        self.cells.len() as u64
    }

    pub(crate) fn bytes(&self) -> usize {
        self.cells.len() * 8 + self.keys.len()
    }

    pub(crate) fn fits(&self, key: &[u8]) -> bool {
        key.len() <= self.keys.len() - 4 && u32::try_from(key.len()).is_ok()
    }

    pub(crate) fn check(&self, after: u64, head: u64) -> Result<(), TopicError> {
        let distance = head.checked_sub(after).ok_or(TopicError::InvalidProgress)?;
        if after < self.floor || distance > self.capacity() {
            return Err(TopicError::Lagged);
        }
        Ok(())
    }

    pub(crate) fn can_scan_after(&self, after: u64) -> bool {
        after >= self.last_removal
    }

    fn index(&self, seq: u64) -> usize {
        (seq % self.capacity()) as usize
    }

    pub(crate) fn put(&mut self, seq: u64, slot: u32) {
        self.store(seq, u64::from(slot));
    }

    fn store(&mut self, seq: u64, value: u64) {
        // index selects one complete eight-byte cell, ignoring trailing bytes.
        let i = self.index(seq);
        self.cells[i] = value.to_le_bytes();
    }

    // After check(), each sequence in (after, head] has a written cell.
    pub(crate) fn load(&self, seq: u64) -> Change {
        let value = u64::from_le_bytes(self.cells[self.index(seq)]);
        match u32::try_from(value) {
            Ok(slot) => Change::Slot(slot),
            Err(_) => Change::Removal(value),
        }
    }

    // Admission bounds each record to one lap. Its length prefix and
    // key may each straddle the end, so both append and copy split once.
    fn append(&mut self, bytes: &[u8]) {
        let start = (self.end % self.keys.len() as u64) as usize;
        let n = bytes.len().min(self.keys.len() - start);
        self.keys[start..start + n].copy_from_slice(&bytes[..n]);
        self.keys[..bytes.len() - n].copy_from_slice(&bytes[n..]);
        self.end += bytes.len() as u64;
    }

    // A missed replacement that expires must still suppress its predecessor.
    // Replace its reference at the original sequence. Never touch a reused cell.
    pub(crate) fn deleted(&mut self, head: u64, seq: u64, key: &[u8]) {
        // Expiry matters even when the expired reference has wrapped.
        self.last_removal = self.last_removal.max(seq);
        if seq <= self.floor || head - seq >= self.capacity() {
            return;
        }
        // All post-construction keys fit by admission. Preloaded entries
        // never have a cell and are excluded by floor.
        let n = 4 + key.len() as u64;
        if self.end.checked_add(n).is_none() {
            // Never alias an old key address, even after 2^64 bytes.
            self.floor = head;
            self.end = FIRST_KEY;
            return;
        }
        self.store(seq, self.end);
        self.append(&(key.len() as u32).to_le_bytes());
        self.append(key);
    }

    fn copy(&self, pos: u64, out: &mut [u8]) {
        let start = (pos % self.keys.len() as u64) as usize;
        let n = out.len().min(self.keys.len() - start);
        let (a, b) = out.split_at_mut(n);
        a.copy_from_slice(&self.keys[start..start + n]);
        b.copy_from_slice(&self.keys[..b.len()]);
    }

    pub(crate) fn encode_delete(
        &self,
        pos: u64,
        seq: u64,
        out: &mut [u8],
    ) -> Result<usize, TopicError> {
        // Positions are absolute. If the prefix is retained so is its key.
        if pos < self.end.saturating_sub(self.keys.len() as u64) {
            return Err(TopicError::Lagged);
        }
        let mut size = [0; 4];
        self.copy(pos, &mut size);
        let len = u32::from_le_bytes(size) as usize;
        let n = HEADER.checked_add(len).ok_or(TopicError::FrameTooLarge)?;
        let frame = out.get_mut(..n).ok_or(TopicError::FrameTooLarge)?;
        let header =
            Header::prepare(Tag::Delete, 0, len, 0).map_err(|_| TopicError::FrameTooLarge)?;
        frame[..HEADER].copy_from_slice(&header.with_seq(seq));
        self.copy(pos + 4, &mut frame[HEADER..]);
        Ok(n)
    }
}

#[test]
fn absolute_key_positions_never_alias_after_overflow() {
    let mut bytes = [0; 32];
    let mut ring = Ring::new(&mut bytes, 0).unwrap();
    ring.end = u64::MAX - 5;
    ring.deleted(1, 1, b"x");
    assert_eq!(ring.end, u64::MAX);
    ring.deleted(2, 2, b"y");
    assert_eq!(ring.check(1, 2), Err(TopicError::Lagged));
    ring.deleted(3, 3, b"z");
    assert_eq!(ring.check(2, 3), Ok(()));
    let Change::Removal(pos) = ring.load(3) else {
        panic!()
    };
    let mut frame = [0; HEADER + 1];
    assert_eq!(ring.encode_delete(pos, 3, &mut frame), Ok(frame.len()));
    assert_eq!(frame[HEADER], b'z');
}
