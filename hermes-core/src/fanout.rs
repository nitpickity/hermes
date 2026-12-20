use crate::log::{Scan, Step};
use crate::wire::{Header, Tag};
use crate::{Error, Frame, HEADER, Log, Reader, Ring};

/// One writer, one encoded byte stream. No subscriber registry.
pub struct Fanout<'a> {
    log: Log<'a>,
    ring: Ring<'a>,
}

/// One incremental join. Keep the staged bytes until fully written.
/// Resume only on the originating [`Fanout`]. Positions are local to that instance.
pub struct Rolling {
    reader: Reader,
    phase: Phase,
}

enum Phase {
    Scan(Scan),
    Replay { end: Reader, through_seq: u64 },
    Live,
}

impl Rolling {
    /// Available once Ready is staged. Start tailing only after sending Ready.
    pub fn live(&self) -> Option<Reader> {
        matches!(self.phase, Phase::Live).then_some(self.reader)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum FanoutError {
    Storage(Error),
    FrameTooLarge,
    Lagged,
    InvalidProgress,
}

impl<'a> Fanout<'a> {
    /// Attach an empty ring to a new or preloaded log.
    pub fn new(log: Log<'a>, ring: Ring<'a>) -> Self {
        Self { log, ring }
    }

    /// Upper bound through Ready for a join started now. The scan emits
    /// only original survivors. Replay must fit in the ring at the cut.
    /// None means the bound would overflow usize.
    pub fn snapshot_bound(&self) -> Option<usize> {
        self.log
            .len()
            .checked_add(1)?
            .checked_mul(HEADER)?
            .checked_add(self.log.live_bytes())?
            .checked_add(self.ring.capacity())
    }

    /// Capture the initial publication boundary and the matching ring byte.
    pub fn rolling(&self) -> Rolling {
        Rolling {
            reader: self.ring.end(),
            phase: Phase::Scan(self.log.scan()),
        }
    }

    /// Check retention during backpressure without advancing the join.
    /// On [`FanoutError::Lagged`], discard the stream and start a fresh join.
    pub fn check_lag(&self, join: &Rolling) -> Result<(), FanoutError> {
        self.ring.pending(&join.reader).map(|_| ())
    }

    /// Stage one scan step, one contiguous replay chunk, or Ready.
    /// A zero-length step during the scan spends work seeking a lost slot.
    /// Budget calls as well as bytes. On Lagged discard the entire stream.
    pub fn stage(&self, join: &mut Rolling, out: &mut [u8]) -> Result<usize, FanoutError> {
        if let Phase::Scan(mut scan) = join.phase {
            self.check_lag(join)?;
            let count = match self.log.step(&mut scan) {
                Step::Entry(entry) => Some(stage_frame(Frame::Put(entry), out)?),
                Step::Seek => Some(0),
                Step::Done => None,
            };
            if let Some(count) = count {
                join.phase = Phase::Scan(scan);
                return Ok(count);
            }
            // Pin the finish boundary. Later writes follow Ready.
            join.phase = Phase::Replay {
                end: self.ring.end(),
                through_seq: self.log.head(),
            };
        }
        let Phase::Replay { end, through_seq } = join.phase else {
            return Err(FanoutError::InvalidProgress);
        };
        let count = self.ring.replay(&mut join.reader, end, out)?;
        if count != 0 {
            return Ok(count);
        }
        let count = stage_frame(Frame::Ready { head: through_seq }, out)?;
        join.phase = Phase::Live;
        Ok(count)
    }

    pub fn advance(&mut self, now: u64) -> Result<(), Error> {
        self.log.advance(now)
    }

    pub fn put(&mut self, key: &[u8], value: &[u8], expires_at: u64) -> Result<(), FanoutError> {
        if key.len().saturating_add(value.len()) > self.ring.payload_capacity() {
            return Err(FanoutError::FrameTooLarge);
        }
        // Even an expired put must fit on the wire before it supersedes a key.
        let header = Header::prepare(Tag::Put, expires_at, key.len(), value.len())
            .map_err(|_| FanoutError::FrameTooLarge)?;
        let seq = self
            .log
            .put(key, value, expires_at)
            .map_err(FanoutError::Storage)?;
        self.ring.append(&header.with_seq(seq));
        self.ring.append(key);
        self.ring.append(value);
        Ok(())
    }

    pub fn remove(&mut self, key: &[u8]) -> Result<(), FanoutError> {
        let header = match Header::prepare(Tag::Delete, 0, key.len(), 0) {
            Ok(header) if key.len() <= self.ring.payload_capacity() => header,
            // Only a preloaded key can require a delete larger than the ring.
            _ if self.log.get(key).is_none() => return Ok(()),
            _ => return Err(FanoutError::FrameTooLarge),
        };
        if let Some(seq) = self.log.remove(key).map_err(FanoutError::Storage)? {
            self.ring.append(&header.with_seq(seq));
            self.ring.append(key);
        }
        Ok(())
    }

    /// One contiguous write. Empty means caught up. On lag discard the partial
    /// stream and bootstrap a fresh replica; the next byte may be mid-frame.
    pub fn pending(&self, reader: &Reader) -> Result<&[u8], FanoutError> {
        self.ring.pending(reader)
    }

    pub fn written(&self, reader: &mut Reader, count: usize) -> Result<(), FanoutError> {
        self.ring.written(reader, count)
    }
}

fn stage_frame(frame: Frame<'_>, out: &mut [u8]) -> Result<usize, FanoutError> {
    let mut header = [0; HEADER];
    let parts = frame
        .encode(&mut header)
        .map_err(|_| FanoutError::FrameTooLarge)?;
    let frame_len = parts
        .iter()
        .try_fold(0usize, |count, part| count.checked_add(part.len()))
        .filter(|&count| count <= out.len())
        .ok_or(FanoutError::FrameTooLarge)?;
    let mut offset = 0;
    for part in parts {
        out[offset..offset + part.len()].copy_from_slice(part);
        offset += part.len();
    }
    Ok(frame_len)
}
