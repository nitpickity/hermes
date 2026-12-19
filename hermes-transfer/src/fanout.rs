use crate::{Error, Frame, HEADER, Log, delete, publish, snapshot};

/// One writer, one encoded byte stream. No subscriber registry.
pub struct Fanout<'a> {
    log: Log<'a>,
    ring: &'a mut [u8],
    end: u128,
}

/// A position in one Fanout's lifetime, not a source sequence number.
#[derive(Clone, Copy)]
pub struct Reader(u128);

#[derive(Debug, PartialEq, Eq)]
pub enum FanoutError {
    Storage(Error),
    FrameTooLarge,
    Lagged,
    InvalidProgress,
}

impl<'a> Fanout<'a> {
    pub fn new(log: Log<'a>, ring: &'a mut [u8]) -> Result<Self, FanoutError> {
        if ring.len() < HEADER {
            return Err(FanoutError::FrameTooLarge);
        }
        Ok(Self { log, ring, end: 0 })
    }

    /// Encode the snapshot once and copy the reader for each recipient.
    /// After encoding, writes may resume while the snapshot is in flight.
    pub fn subscribe(&self) -> (impl Iterator<Item = Frame<'_>>, Reader) {
        (snapshot(&self.log), Reader(self.end))
    }

    pub fn advance(&mut self, now: u64) -> Result<(), Error> {
        self.log.advance(now)
    }

    pub fn put(&mut self, key: &[u8], value: &[u8], expires_at: u64) -> Result<(), FanoutError> {
        if key.len().saturating_add(value.len()) > self.ring.len() - HEADER
            || key.len() > u32::MAX as usize
            || value.len() > u32::MAX as usize
        {
            return Err(FanoutError::FrameTooLarge);
        }
        let frame = publish(&mut self.log, key, value, expires_at).map_err(FanoutError::Storage)?;
        self.append(frame);
        Ok(())
    }

    pub fn remove(&mut self, key: &[u8]) -> Result<(), FanoutError> {
        if key.len() > self.ring.len() - HEADER && self.log.get(key).is_some() {
            return Err(FanoutError::FrameTooLarge);
        }
        if let Some(frame) = delete(&mut self.log, key).map_err(FanoutError::Storage)? {
            self.append(frame);
        }
        Ok(())
    }

    fn append(&mut self, frame: Frame<'_>) {
        // At most u64::MAX mutations, each shorter than 2^34 bytes.
        for part in frame
            .encode(&mut [0; HEADER])
            .expect("validated frame length")
        {
            let start = (self.end % self.ring.len() as u128) as usize;
            let n = part.len().min(self.ring.len() - start);
            self.ring[start..start + n].copy_from_slice(&part[..n]);
            self.ring[..part.len() - n].copy_from_slice(&part[n..]);
            self.end += part.len() as u128;
        }
    }

    /// One contiguous write. Empty means caught up. On lag discard the partial
    /// stream and bootstrap a fresh replica; the next byte may be mid-frame.
    pub fn pending(&self, reader: &Reader) -> Result<&[u8], FanoutError> {
        let left = self
            .end
            .checked_sub(reader.0)
            .ok_or(FanoutError::InvalidProgress)?;
        if left > self.ring.len() as u128 {
            return Err(FanoutError::Lagged);
        }
        let start = (reader.0 % self.ring.len() as u128) as usize;
        Ok(&self.ring[start..(start + left as usize).min(self.ring.len())])
    }

    pub fn written(&self, reader: &mut Reader, n: usize) -> Result<(), FanoutError> {
        if n > self.pending(reader)?.len() {
            return Err(FanoutError::InvalidProgress);
        }
        reader.0 += n as u128;
        Ok(())
    }
}
