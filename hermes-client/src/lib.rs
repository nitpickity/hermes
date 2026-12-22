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

/// One subscription. Recreate it from empty storage on reconnect or after an apply error.
pub struct Subscriber<'a, A: Allocator + Copy> {
    visible: Log<'a, A>,
    session: Option<Session<'a, A>>,
    head: Option<u64>,
}

struct Session<'a, A: Allocator + Copy> {
    validator: StreamValidator,
    staging: Log<'a, A>,
}

impl<'a, A: Allocator + Copy> Subscriber<'a, A> {
    /// Half the slots and half the logical byte budget are reserved per view.
    /// Both views draw from the same allocator during resync.
    pub fn new(
        slots: &'a mut [Slot<A>],
        heap: A,
        max_bytes: usize,
        now: u64,
    ) -> Result<Self, StorageError> {
        let (next_slots, visible_slots) = slots.split_at_mut(slots.len() / 2);
        let next_bytes = max_bytes / 2;
        Ok(Self {
            visible: Log::new(visible_slots, heap, max_bytes - next_bytes, now)?,
            session: Some(Session {
                validator: StreamValidator::default(),
                staging: Log::new(next_slots, heap, next_bytes, now)?,
            }),
            head: None,
        })
    }

    /// Last visible source sequence. Remains unchanged during replacement.
    pub fn head(&self) -> Option<u64> {
        self.head
    }

    pub fn is_live(&self) -> bool {
        self.session
            .as_ref()
            .is_some_and(|session| session.validator.live_head().is_some())
    }

    pub fn get(&self, key: &[u8]) -> Option<&[u8]> {
        self.visible.get(key).map(|e| e.value)
    }

    pub fn len(&self) -> usize {
        self.visible.len()
    }

    pub fn is_empty(&self) -> bool {
        self.visible.is_empty()
    }

    /// Stop accepting frames after transport or decoding failure. The last
    /// complete view remains readable and can still expire.
    pub fn disconnect(&mut self) {
        self.session = None;
    }

    /// Advance expiry even while idle. Reversed time leaves both views and
    /// the subscription unchanged.
    pub fn advance(&mut self, now: u64) -> Result<(), StorageError> {
        // Both active views start at the same time and advance together.
        // The only possible error, reversed time, is caught by the first call.
        self.visible.advance(now)?;
        if let Some(session) = &mut self.session
            && session.validator.live_head().is_none()
        {
            session.staging.advance(now)?;
        }
        Ok(())
    }

    /// Apply one decoded frame at the last explicitly supplied time.
    /// On error, disconnect without changing the visible view or its head.
    pub fn apply(&mut self, frame: Frame<'_>) -> Result<(), Error> {
        // Restore the subscription only after validation and application succeed.
        let mut session = self.session.take().ok_or(Error::Disconnected)?;
        session.validator.accept(frame).map_err(Error::Protocol)?;
        let live_head = session.validator.live_head();
        let target = if live_head.is_some() {
            &mut self.visible
        } else {
            &mut session.staging
        };
        match frame {
            // Ready left staging empty. Catch its clock up before loading.
            Frame::Resync => session
                .staging
                .advance(self.visible.now())
                .map_err(Error::Storage)?,
            Frame::Ready { .. } => {
                core::mem::swap(&mut self.visible, &mut session.staging);
                // Both views share one allocator. Release superseded blocks now.
                // Construction only checks slot count, already validated for this slice.
                let (slots, heap, limit) = session.staging.into_storage();
                session.staging =
                    Log::new(slots, heap, limit, self.visible.now()).map_err(Error::Storage)?;
            }
            Frame::Put(e) => {
                target
                    .put(e.key, e.value, e.expires_at)
                    .map_err(Error::Storage)?;
            }
            Frame::Delete { key, .. } => {
                target.delete(key).map_err(Error::Storage)?;
            }
        }
        self.head = live_head.or(self.head);
        self.session = Some(session);
        Ok(())
    }
}

#[cfg(test)]
mod tests;
