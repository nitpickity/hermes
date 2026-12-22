#![no_std]
#![forbid(unsafe_code)]
//! Bounded publisher batches and subscriber state. The host owns transport and time.

#[cfg(test)]
extern crate std;
use core::alloc::Allocator;
use hermes_core::{Entry, Error as StorageError, Frame, Log, Slot, StreamValidator, WireError};

/// Encode commands into a caller-owned buffer. A failed append leaves prior commands intact.
pub struct Batch<'a> {
    buf: &'a mut [u8],
    used: usize,
    count: usize,
}

impl<'a> Batch<'a> {
    pub fn new(buf: &'a mut [u8]) -> Self {
        Self {
            buf,
            used: 0,
            count: 0,
        }
    }

    pub fn put(&mut self, key: &[u8], value: &[u8], expires_at: u64) -> Result<(), WireError> {
        self.append(Frame::Put(Entry {
            seq: 0,
            key,
            value,
            expires_at,
        }))
    }

    pub fn delete(&mut self, key: &[u8]) -> Result<(), WireError> {
        self.append(Frame::Delete { seq: 0, key })
    }

    fn append(&mut self, frame: Frame<'_>) -> Result<(), WireError> {
        self.used += frame.encode_into(&mut self.buf[self.used..])?;
        // Every command occupies at least HEADER bytes.
        self.count += 1;
        Ok(())
    }

    /// Send the bytes once. Keep the reply tracker even if the write fails.
    pub fn finish(self) -> (&'a [u8], Replies) {
        (
            &self.buf[..self.used],
            Replies {
                pending: self.count,
                failed: false,
            },
        )
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Ack {
    Accepted,
    Rejected,
}

pub struct Replies {
    pending: usize,
    failed: bool,
}

impl Replies {
    /// Number of commands whose outcomes are unknown if the connection ends now.
    pub fn pending(&self) -> usize {
        self.pending
    }

    /// Consume one reply in command order. An error freezes the unknown
    /// count and rejects further replies. Discard the connection on error.
    pub fn accept(&mut self, byte: u8) -> Result<Ack, WireError> {
        if self.failed || self.pending == 0 {
            return Err(WireError::OutOfOrder);
        }
        let ack = match byte {
            0 => Ack::Accepted,
            1 => Ack::Rejected,
            _ => {
                // Further bytes cannot be matched to commands reliably.
                self.failed = true;
                return Err(WireError::InvalidHeader);
            }
        };
        self.pending -= 1;
        Ok(ack)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    Protocol(WireError),
    Storage(StorageError),
    Disconnected,
}

/// One replica. Only resume against the same source lifetime.
pub struct Subscriber<'a, A: Allocator + Copy> {
    view: Log<'a, A>,
    validator: Option<StreamValidator>,
    head: Option<u64>,
}

impl<'a, A: Allocator + Copy> Subscriber<'a, A> {
    /// All slots and live bytes belong to one view, hidden until Ready.
    pub fn new(
        slots: &'a mut [Slot<A>],
        heap: A,
        max_bytes: usize,
        now: u64,
    ) -> Result<Self, StorageError> {
        Ok(Self {
            view: Log::new(slots, heap, max_bytes, now)?,
            validator: Some(StreamValidator::default()),
            head: None,
        })
    }

    /// Last visible source sequence, including after disconnection.
    pub fn head(&self) -> Option<u64> {
        self.head
    }

    pub fn is_live(&self) -> bool {
        self.validator.is_some() && self.head.is_some()
    }

    pub fn get(&self, key: &[u8]) -> Option<&[u8]> {
        self.head?;
        self.view.get(key).map(|e| e.value)
    }

    pub fn len(&self) -> usize {
        if self.head.is_some() {
            self.view.len()
        } else {
            0
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Stop accepting frames. The last complete view remains readable.
    pub fn disconnect(&mut self) {
        self.validator = None;
    }

    /// Reuse a disconnected replica for a nonzero resume request. Send the
    /// returned sequence in big-endian order to the same topic instance.
    /// Hide the map until Ready. If catch-up fails, rebuild from empty.
    pub fn resume(&mut self) -> Result<u64, Error> {
        let after = self
            .head
            .filter(|&h| h != 0 && self.validator.is_none())
            .ok_or(Error::Protocol(WireError::OutOfOrder))?;
        self.validator = Some(StreamValidator::after(after));
        self.head = None;
        Ok(after)
    }

    /// Advance expiry even while idle or disconnected.
    pub fn advance(&mut self, now: u64) -> Result<(), StorageError> {
        self.view.advance(now)
    }

    /// A failed frame disconnects the session and leaves the visible head intact.
    pub fn apply(&mut self, frame: Frame<'_>) -> Result<(), Error> {
        let mut validator = self.validator.take().ok_or(Error::Disconnected)?;
        validator.accept(frame).map_err(Error::Protocol)?;
        match frame {
            Frame::Ready { .. } => {}
            Frame::Put(e) => {
                self.view
                    .put(e.key, e.value, e.expires_at)
                    .map_err(Error::Storage)?;
            }
            Frame::Delete { key, .. } => {
                self.view.delete(key).map_err(Error::Storage)?;
            }
        }
        self.head = validator.live_head();
        self.validator = Some(validator);
        Ok(())
    }
}

#[cfg(test)]
mod tests;
