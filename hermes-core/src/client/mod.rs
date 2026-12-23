#![forbid(unsafe_code)]
//! Bounded publisher batches and subscriber state. The host owns transport and time.

use crate::log::{Scan, Step};
use crate::{Entry, Error as StorageError, Frame, Log, Slot, StreamValidator, WireError};
use core::alloc::Allocator;

/// Ordinary joins send a checkpoint. Replicas always request a fresh view.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Join {
    After(u64),
    Replica,
}

const fn extended(tag: u8) -> [u8; 9] {
    let mut request = [0xff; 9];
    request[8] = tag;
    request
}

impl Join {
    /// Keep the eight-byte request for ordinary checkpoints. All ones
    /// introduces a tag, including for the last possible checkpoint.
    pub fn encode(self, out: &mut [u8; 9]) -> &[u8] {
        *out = match self {
            Self::After(u64::MAX) => extended(0),
            Self::Replica => extended(1),
            Self::After(after) => {
                out[..8].copy_from_slice(&after.to_be_bytes());
                return &out[..8];
            }
        };
        out
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Option<Self>, WireError> {
        let Some((checkpoint, tag)) = bytes.split_first_chunk::<8>() else {
            return Ok(None);
        };
        match (u64::from_be_bytes(*checkpoint), tag) {
            (u64::MAX, []) => Ok(None),
            (u64::MAX, [0]) => Ok(Some(Self::After(u64::MAX))),
            (u64::MAX, [1]) => Ok(Some(Self::Replica)),
            (after, []) => Ok(Some(Self::After(after))),
            _ => Err(WireError::InvalidHeader),
        }
    }
}

/// A replica receives this tag and the broker's big-endian u128 generation
/// before its first snapshot frame. Distinct from every frame tag.
pub const REPLICA_ACK: u8 = b'R';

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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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
    // A skipped publication may still have its replacement in flight.
    consistent: bool,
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
            consistent: false,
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
        self.entry(key).map(|e| e.value)
    }

    /// Includes the absolute deadline for reads during a frozen export.
    /// The entry sequence is local to this map. Use head() for source progress.
    pub fn entry(&self, key: &[u8]) -> Option<Entry<'_>> {
        self.head?;
        self.view.get(key)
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

    /// Opt in to exporting a disconnected, consistent view. A sequence gap
    /// blocks export until a same-generation catch-up completes with Ready.
    /// Advance expiry before borrowing the view. The host tracks generation.
    pub fn recovery(&self) -> Option<Recovery<'_, A>> {
        let head = self.head?;
        if self.validator.is_some() || !self.consistent || head == 0 {
            return None;
        }
        Some(Recovery {
            head,
            view: &self.view,
        })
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
        self.consistent = false;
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
        let next = validator.live_head();
        self.consistent = matches!(frame, Frame::Ready { .. })
            || (self.consistent && self.head.is_some_and(|h| h.checked_add(1) == next));
        self.head = next;
        self.validator = Some(validator);
        Ok(())
    }
}

/// A frozen donor view. The source head is independent of local log numbering.
pub struct Recovery<'a, A: Allocator + Copy> {
    head: u64,
    view: &'a Log<'a, A>,
}

/// Position between frames. Only use with the same unchanged donor view.
pub struct RecoveryCursor {
    scan: Option<Scan>,
    ordinal: u64,
}

/// A selected donor sends its snapshot only after receiving this byte.
pub const SELECT_DONOR: u8 = 1;

/// A recovering broker can reject ordinary joins and stale generations
/// as soon as the incoming bytes differ from this prefix.
pub fn offer_prefix(generation: u128) -> [u8; 25] {
    let mut prefix = [0; 25];
    prefix[..9].copy_from_slice(&extended(2));
    prefix[9..].copy_from_slice(&generation.to_be_bytes());
    prefix
}

impl<A: Allocator + Copy> Recovery<'_, A> {
    pub fn head(&self) -> u64 {
        self.head
    }

    pub fn count(&self) -> usize {
        self.view.len()
    }

    /// The discovery header. Generation must identify the original broker.
    pub fn offer(&self, generation: u128) -> [u8; 37] {
        let mut bytes = [0; 37];
        bytes[..25].copy_from_slice(&offer_prefix(generation));
        bytes[25..33].copy_from_slice(&self.head.to_be_bytes());
        // The number of slots fits in u32.
        bytes[33..].copy_from_slice(&(self.count() as u32).to_be_bytes());
        bytes
    }

    pub fn cursor(&self) -> RecoveryCursor {
        RecoveryCursor {
            scan: Some(self.view.scan(0)),
            ordinal: 0,
        }
    }

    /// Borrow just one frame, so the host can release its lock during I/O.
    /// Keep the view frozen between calls, including local expiration.
    pub fn next_frame(&self, cursor: &mut RecoveryCursor) -> Result<Option<Frame<'_>>, WireError> {
        let Some(scan) = &mut cursor.scan else {
            return Ok(None);
        };
        match self.view.step(scan) {
            Step::Entry(e) => {
                cursor.ordinal = cursor.ordinal.checked_add(1).ok_or(WireError::OutOfOrder)?;
                Ok(Some(Frame::Put(Entry {
                    seq: cursor.ordinal,
                    ..e
                })))
            }
            Step::Done if cursor.ordinal == self.count() as u64 => {
                cursor.scan = None;
                Ok(Some(Frame::Ready { head: self.head }))
            }
            Step::Done | Step::Seek => Err(WireError::OutOfOrder),
        }
    }

    /// Dense transfer ordinals detect omitted frames. Ready names the old
    /// source head even if every key has been deleted or expired.
    pub fn frames(&self) -> impl Iterator<Item = Frame<'_>> {
        self.view
            .iter()
            .enumerate()
            .map(|(i, entry)| {
                // Slot count is bounded by u32::MAX.
                Frame::Put(Entry {
                    seq: i as u64 + 1,
                    ..entry
                })
            })
            .chain(core::iter::once(Frame::Ready { head: self.head }))
    }
}

#[cfg(test)]
mod tests;
