#![no_std]
#![forbid(unsafe_code)]
//! Bounded publisher batches and subscriber state. The host owns transport and time.

use hermes_core::{Cursor, Entry, Error as StorageError, Frame, HEADER, Log, Slot, WireError};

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
        let mut header = [0; HEADER];
        let parts = frame.encode(&mut header)?;
        let end = parts
            .iter()
            .try_fold(self.used, |n, part| n.checked_add(part.len()))
            .filter(|&n| n <= self.buf.len())
            .ok_or(WireError::TooLarge)?;
        let mut out = &mut self.buf[self.used..end];
        for part in parts {
            let (dst, rest) = out.split_at_mut(part.len());
            dst.copy_from_slice(part);
            out = rest;
        }
        self.used = end;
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
}

impl Replies {
    /// Number of commands whose outcomes are unknown if the connection ends now.
    pub fn pending(&self) -> usize {
        self.pending
    }

    /// Consume one reply in command order. Discard the connection on error.
    pub fn accept(&mut self, byte: u8) -> Result<Ack, WireError> {
        if self.pending == 0 {
            return Err(WireError::OutOfOrder);
        }
        let ack = match byte {
            0 => Ack::Accepted,
            1 => Ack::Rejected,
            _ => return Err(WireError::InvalidHeader),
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
pub struct Replica<'a> {
    visible: Log<'a>,
    subscription: Option<(Cursor, Log<'a>)>,
    head: Option<u64>,
    live: bool,
}

impl<'a> Replica<'a> {
    /// Each half of the slot and byte buffers must accommodate a full replica.
    pub fn new(slots: &'a mut [Slot], arena: &'a mut [u8], now: u64) -> Result<Self, StorageError> {
        let (next_slots, visible_slots) = slots.split_at_mut(slots.len() / 2);
        let (next_bytes, visible_bytes) = arena.split_at_mut(arena.len() / 2);
        Ok(Self {
            visible: Log::new(visible_slots, visible_bytes, now)?,
            subscription: Some((Cursor::default(), Log::new(next_slots, next_bytes, now)?)),
            head: None,
            live: false,
        })
    }

    /// Last visible source sequence. Remains unchanged during replacement.
    pub fn head(&self) -> Option<u64> {
        self.head
    }
    pub fn is_live(&self) -> bool {
        self.live && self.subscription.is_some()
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

    /// Advance expiry even while idle. Supply nondecreasing Unix seconds.
    pub fn advance(&mut self, now: u64) -> Result<(), StorageError> {
        self.visible.advance(now)?;
        if !self.live
            && let Some((_, staging)) = &mut self.subscription
        {
            staging.advance(now)?;
        }
        Ok(())
    }

    /// Accept one decoded frame. A failed update terminates this subscription
    /// so a later Ready cannot expose an incomplete replacement.
    pub fn apply(&mut self, frame: Frame<'_>, now: u64) -> Result<(), Error> {
        if let Err(error) = self.advance(now) {
            self.subscription = None;
            return Err(Error::Storage(error));
        }
        // Restore the subscription only after validation and application succeed.
        let (mut cursor, mut staging) = self.subscription.take().ok_or(Error::Disconnected)?;
        cursor.accept(frame).map_err(Error::Protocol)?;
        let target = if self.live {
            &mut self.visible
        } else {
            &mut staging
        };
        match frame {
            Frame::Reset => {
                let (slots, arena) = staging.into_storage();
                staging = Log::new(slots, arena, now).map_err(Error::Storage)?;
                self.live = false;
            }
            Frame::Ready { head } => {
                core::mem::swap(&mut self.visible, &mut staging);
                self.head = Some(head);
                self.live = true;
            }
            Frame::Put(e) => {
                target
                    .put(e.key, e.value, e.expires_at)
                    .map_err(Error::Storage)?;
                if self.live {
                    self.head = Some(e.seq);
                }
            }
            Frame::Delete { key, seq } => {
                target.remove(key).map_err(Error::Storage)?;
                if self.live {
                    self.head = Some(seq);
                }
            }
        }
        self.subscription = Some((cursor, staging));
        Ok(())
    }
}

#[cfg(test)]
mod tests;
