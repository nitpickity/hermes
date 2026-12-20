use crate::{FanoutError, HEADER};

/// One bounded byte stream. Offsets are absolute, only buffer indices wrap.
pub struct Ring<'a> {
    bytes: &'a mut [u8],
    end: Reader,
}

/// A byte position valid only within the originating fanout.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Reader {
    offset: u128,
}

impl<'a> Ring<'a> {
    /// Reserve storage for whole frames. At least [`HEADER`] bytes are required.
    pub fn new(bytes: &'a mut [u8]) -> Result<Self, FanoutError> {
        if bytes.len() < HEADER {
            return Err(FanoutError::FrameTooLarge);
        }
        Ok(Self {
            bytes,
            end: Reader { offset: 0 },
        })
    }

    pub(crate) fn capacity(&self) -> usize {
        self.bytes.len()
    }

    pub(crate) fn payload_capacity(&self) -> usize {
        self.bytes.len() - HEADER
    }

    pub(crate) fn end(&self) -> Reader {
        self.end
    }

    fn index(&self, reader: Reader) -> usize {
        (reader.offset % self.bytes.len() as u128) as usize
    }

    /// Fanout checks the whole frame fits before committing the mutation.
    /// At most u64::MAX mutations, each shorter than 2^34 bytes.
    pub(crate) fn append(&mut self, part: &[u8]) {
        let start = self.index(self.end);
        let before_wrap = part.len().min(self.bytes.len() - start);
        self.bytes[start..start + before_wrap].copy_from_slice(&part[..before_wrap]);
        self.bytes[..part.len() - before_wrap].copy_from_slice(&part[before_wrap..]);
        self.end.offset += part.len() as u128;
    }

    pub(crate) fn pending(&self, reader: &Reader) -> Result<&[u8], FanoutError> {
        let unread = self
            .end
            .offset
            .checked_sub(reader.offset)
            .ok_or(FanoutError::InvalidProgress)?;
        if unread > self.bytes.len() as u128 {
            return Err(FanoutError::Lagged);
        }
        let start = self.index(*reader);
        let count = (unread as usize).min(self.bytes.len() - start);
        Ok(&self.bytes[start..start + count])
    }

    pub(crate) fn written(&self, reader: &mut Reader, count: usize) -> Result<(), FanoutError> {
        if count > self.pending(reader)?.len() {
            return Err(FanoutError::InvalidProgress);
        }
        reader.offset += count as u128;
        Ok(())
    }

    /// Copy at most one contiguous chunk. Zero means the captured end was reached.
    pub(crate) fn replay(
        &self,
        reader: &mut Reader,
        end: Reader,
        out: &mut [u8],
    ) -> Result<usize, FanoutError> {
        let pending = self.pending(reader)?;
        if *reader == end {
            return Ok(0);
        }
        if end.offset < reader.offset || end.offset > self.end.offset {
            return Err(FanoutError::InvalidProgress);
        }
        // The entire unread distance fits in the ring, so this prefix fits usize.
        let remaining = (end.offset - reader.offset) as usize;
        let count = pending.len().min(out.len()).min(remaining);
        if count == 0 {
            return Err(FanoutError::FrameTooLarge);
        }
        out[..count].copy_from_slice(&pending[..count]);
        reader.offset += count as u128;
        Ok(count)
    }
}

#[test]
fn reject_a_ring_shorter_than_one_header() {
    let mut bytes = [0; HEADER - 1];
    assert!(matches!(
        Ring::new(&mut bytes),
        Err(FanoutError::FrameTooLarge)
    ));
}

#[test]
fn invalid_replay_bounds_leave_the_reader_in_place() {
    let mut bytes = [0; HEADER];
    let mut ring = Ring::new(&mut bytes).unwrap();
    let start = ring.end();
    ring.append(b"ab");
    let mut reader = start;
    ring.written(&mut reader, 1).unwrap();
    let future = Reader { offset: u128::MAX };
    assert_eq!(ring.pending(&future), Err(FanoutError::InvalidProgress));
    for end in [start, future] {
        assert_eq!(
            ring.replay(&mut reader, end, &mut [0]),
            Err(FanoutError::InvalidProgress)
        );
        assert_eq!(ring.pending(&reader), Ok(&b"b"[..]));
    }
}

#[test]
fn exact_fit_wraps_and_one_more_byte_loses_only_the_stalled_reader() {
    let mut bytes = [0; HEADER];
    let mut ring = Ring::new(&mut bytes).unwrap();
    ring.append(&[0; HEADER - 1]);
    let stalled = ring.end();
    let mut reader = stalled;
    ring.append(&[1; HEADER]);
    assert_eq!(ring.pending(&reader), Ok(&[1][..]));
    assert_eq!(
        ring.written(&mut reader, 2),
        Err(FanoutError::InvalidProgress)
    );
    assert!(reader == stalled);
    ring.written(&mut reader, 1).unwrap();
    ring.append(&[2]);
    assert_eq!(ring.pending(&stalled), Err(FanoutError::Lagged));
    let mut expected = [1; HEADER];
    expected[HEADER - 1] = 2;
    assert_eq!(ring.pending(&reader), Ok(&expected[..]));
    ring.written(&mut reader, HEADER - 1).unwrap();
    assert_eq!(ring.pending(&reader), Ok(&[2][..]));
}

#[test]
fn replay_stops_at_the_saved_end_across_wrap() {
    let mut bytes = [0; HEADER];
    let mut ring = Ring::new(&mut bytes).unwrap();
    ring.append(&[0; HEADER - 1]);
    let mut reader = ring.end();
    ring.append(b"abc");
    let end = ring.end();
    ring.append(b"live");
    let mut out = [0; HEADER];
    assert_eq!(ring.replay(&mut reader, end, &mut out), Ok(1));
    assert_eq!(ring.replay(&mut reader, end, &mut out[1..]), Ok(2));
    assert_eq!(&out[..3], b"abc");
    assert_eq!(ring.replay(&mut reader, end, &mut out), Ok(0));
    assert_eq!(ring.pending(&reader), Ok(&b"live"[..]));
}
