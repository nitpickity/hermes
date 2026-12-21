use crate::{HEADER, TopicError};

/// One bounded byte stream. Offsets are absolute, only buffer indices wrap.
pub(crate) struct Ring<'a> {
    bytes: &'a mut [u8],
    end: Cursor,
}

/// A byte position valid only within the originating topic.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Cursor {
    offset: u128,
}

impl<'a> Ring<'a> {
    /// Reserve storage for whole frames. At least [`HEADER`] bytes are required.
    pub(crate) fn new(bytes: &'a mut [u8]) -> Result<Self, TopicError> {
        if bytes.len() < HEADER {
            return Err(TopicError::FrameTooLarge);
        }
        Ok(Self {
            bytes,
            end: Cursor { offset: 0 },
        })
    }

    pub(crate) fn capacity(&self) -> usize {
        self.bytes.len()
    }

    pub(crate) fn payload_capacity(&self) -> usize {
        self.bytes.len() - HEADER
    }

    pub(crate) fn end(&self) -> Cursor {
        self.end
    }

    fn index(&self, cursor: Cursor) -> usize {
        (cursor.offset % self.bytes.len() as u128) as usize
    }

    /// Topic checks the whole frame fits before committing the mutation.
    /// At most u64::MAX mutations, each shorter than 2^34 bytes.
    pub(crate) fn append(&mut self, part: &[u8]) {
        let start = self.index(self.end);
        let before_wrap = part.len().min(self.bytes.len() - start);
        self.bytes[start..start + before_wrap].copy_from_slice(&part[..before_wrap]);
        self.bytes[..part.len() - before_wrap].copy_from_slice(&part[before_wrap..]);
        self.end.offset += part.len() as u128;
    }

    pub(crate) fn pending(&self, cursor: &Cursor) -> Result<&[u8], TopicError> {
        let unread = self
            .end
            .offset
            .checked_sub(cursor.offset)
            .ok_or(TopicError::InvalidProgress)?;
        if unread > self.bytes.len() as u128 {
            return Err(TopicError::Lagged);
        }
        let start = self.index(*cursor);
        let count = (unread as usize).min(self.bytes.len() - start);
        Ok(&self.bytes[start..start + count])
    }

    pub(crate) fn written(&self, cursor: &mut Cursor, count: usize) -> Result<(), TopicError> {
        if count > self.pending(cursor)?.len() {
            return Err(TopicError::InvalidProgress);
        }
        cursor.offset += count as u128;
        Ok(())
    }

    /// Copy at most one contiguous chunk. Zero means the captured end was reached.
    pub(crate) fn replay(
        &self,
        cursor: &mut Cursor,
        end: Cursor,
        out: &mut [u8],
    ) -> Result<usize, TopicError> {
        let pending = self.pending(cursor)?;
        if *cursor == end {
            return Ok(0);
        }
        if end.offset < cursor.offset || end.offset > self.end.offset {
            return Err(TopicError::InvalidProgress);
        }
        // The entire unread distance fits in the ring, so this prefix fits usize.
        let remaining = (end.offset - cursor.offset) as usize;
        let count = pending.len().min(out.len()).min(remaining);
        if count == 0 {
            return Err(TopicError::FrameTooLarge);
        }
        out[..count].copy_from_slice(&pending[..count]);
        cursor.offset += count as u128;
        Ok(count)
    }
}

#[test]
fn reject_a_ring_shorter_than_one_header() {
    let mut bytes = [0; HEADER - 1];
    assert!(matches!(
        Ring::new(&mut bytes),
        Err(TopicError::FrameTooLarge)
    ));
}

#[test]
fn invalid_replay_bounds_leave_the_reader_in_place() {
    let mut bytes = [0; HEADER];
    let mut ring = Ring::new(&mut bytes).unwrap();
    let start = ring.end();
    ring.append(b"ab");
    let mut cursor = start;
    ring.written(&mut cursor, 1).unwrap();
    let future = Cursor { offset: u128::MAX };
    assert_eq!(ring.pending(&future), Err(TopicError::InvalidProgress));
    for end in [start, future] {
        assert_eq!(
            ring.replay(&mut cursor, end, &mut [0]),
            Err(TopicError::InvalidProgress)
        );
        assert_eq!(ring.pending(&cursor), Ok(&b"b"[..]));
    }
}

#[test]
fn exact_fit_wraps_and_one_more_byte_loses_only_the_stalled_reader() {
    let mut bytes = [0; HEADER];
    let mut ring = Ring::new(&mut bytes).unwrap();
    ring.append(&[0; HEADER - 1]);
    let stalled = ring.end();
    let mut cursor = stalled;
    ring.append(&[1; HEADER]);
    assert_eq!(ring.pending(&cursor), Ok(&[1][..]));
    assert_eq!(
        ring.written(&mut cursor, 2),
        Err(TopicError::InvalidProgress)
    );
    assert!(cursor == stalled);
    ring.written(&mut cursor, 1).unwrap();
    ring.append(&[2]);
    assert_eq!(ring.pending(&stalled), Err(TopicError::Lagged));
    let mut expected = [1; HEADER];
    expected[HEADER - 1] = 2;
    assert_eq!(ring.pending(&cursor), Ok(&expected[..]));
    ring.written(&mut cursor, HEADER - 1).unwrap();
    assert_eq!(ring.pending(&cursor), Ok(&[2][..]));
}

#[test]
fn replay_stops_at_the_saved_end_across_wrap() {
    let mut bytes = [0; HEADER];
    let mut ring = Ring::new(&mut bytes).unwrap();
    ring.append(&[0; HEADER - 1]);
    let mut cursor = ring.end();
    ring.append(b"abc");
    let end = ring.end();
    ring.append(b"live");
    let mut out = [0; HEADER];
    assert_eq!(ring.replay(&mut cursor, end, &mut out), Ok(1));
    assert_eq!(ring.replay(&mut cursor, end, &mut out[1..]), Ok(2));
    assert_eq!(&out[..3], b"abc");
    assert_eq!(ring.replay(&mut cursor, end, &mut out), Ok(0));
    assert_eq!(ring.pending(&cursor), Ok(&b"live"[..]));
}
