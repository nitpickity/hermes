use crate::log::{Scan, Step};
use crate::ring::{Cursor, Ring};
use crate::wire::{Header, Tag, frame_fits};
use crate::{Error, Frame, HEADER, Log, Slot};
use core::alloc::Allocator;

/// One writer, one encoded byte stream. No subscriber registry.
pub struct Topic<'a, A: Allocator + Copy> {
    log: Log<'a, A>,
    ring: Ring<'a>,
}

/// Independent progress through one topic's stream. Resume only on the
/// originating topic. Copies continue from the same byte independently.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Subscription {
    cursor: Cursor,
    phase: Phase,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Scan(Scan),
    Replay { end: Cursor, through_seq: u64 },
    Live,
}

impl Subscription {
    /// True once [`Topic::read`] has returned the Ready frame.
    pub fn is_ready(&self) -> bool {
        matches!(self.phase, Phase::Live)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum TopicError {
    Storage(Error),
    FrameTooLarge,
    Lagged,
    InvalidProgress,
}

impl<'a, A: Allocator + Copy> Topic<'a, A> {
    /// Create an empty topic. History must fit at least one [`HEADER`].
    /// Size it for the largest frame and the updates readers may fall behind.
    pub fn new(
        slots: &'a mut [Slot<A>],
        heap: A,
        max_bytes: usize,
        history: &'a mut [u8],
        now: u64,
    ) -> Result<Self, TopicError> {
        let ring = Ring::new(history)?;
        let log = Log::new(slots, heap, max_bytes, now).map_err(TopicError::Storage)?;
        Ok(Self { log, ring })
    }

    /// Start with an existing log and empty history. Return the unchanged log
    /// if history is shorter than [`HEADER`] or a snapshot frame exceeds isize::MAX.
    pub fn from_log(log: Log<'a, A>, history: &'a mut [u8]) -> Result<Self, Log<'a, A>> {
        // Only scan if the aggregate could exceed the slice limit with a header.
        if !frame_fits(log.live_bytes() as u64)
            && log
                .iter()
                .any(|e| !frame_fits((e.key.len() + e.value.len()) as u64))
        {
            return Err(log);
        }
        match Ring::new(history) {
            Ok(ring) => Ok(Self { log, ring }),
            Err(_) => Err(log),
        }
    }

    /// Maximum bytes through Ready for a subscription started now.
    /// Returns None if the bound overflows usize.
    pub fn ready_bound(&self) -> Option<usize> {
        self.log
            .len()
            .checked_add(1)?
            .checked_mul(HEADER)?
            .checked_add(self.log.live_bytes())?
            .checked_add(self.ring.capacity())
    }

    /// Start a stream of current values, Ready, then consecutive updates.
    pub fn subscribe(&self) -> Subscription {
        Subscription {
            cursor: self.ring.end(),
            phase: Phase::Scan(self.log.scan()),
        }
    }

    /// Check for work or lag without advancing, including during backpressure.
    pub fn has_pending(&self, subscription: &Subscription) -> Result<bool, TopicError> {
        let bytes = self.ring.pending(&subscription.cursor)?;
        Ok(!subscription.is_ready() || !bytes.is_empty())
    }

    /// Copy the next stream chunk and advance by the bytes returned.
    /// Retain unsent bytes across short writes. Chunks may split frames.
    /// Allow space for the largest frame. On FrameTooLarge retry with more space.
    ///
    /// Each call does bounded work. Zero bytes can mean a skipped entry or
    /// an idle stream. Use [`Self::has_pending`] to decide whether to retry.
    /// On Lagged discard the partial stream and subscribe again.
    pub fn read(
        &self,
        subscription: &mut Subscription,
        out: &mut [u8],
    ) -> Result<usize, TopicError> {
        let encode = |frame: Frame<'_>, out: &mut [u8]| {
            frame
                .encode_into(out)
                .map_err(|_| TopicError::FrameTooLarge)
        };
        if let Phase::Scan(mut scan) = subscription.phase {
            self.has_pending(subscription)?;
            let count = match self.log.step(&mut scan) {
                Step::Entry(entry) => Some(encode(Frame::Put(entry), out)?),
                Step::Seek => Some(0),
                Step::Done => None,
            };
            if let Some(count) = count {
                subscription.phase = Phase::Scan(scan);
                return Ok(count);
            }
            // Pin the finish boundary. Later writes follow Ready.
            subscription.phase = Phase::Replay {
                end: self.ring.end(),
                through_seq: self.log.head(),
            };
        }
        let Phase::Replay { end, through_seq } = subscription.phase else {
            return self
                .ring
                .replay(&mut subscription.cursor, self.ring.end(), out);
        };
        let count = self.ring.replay(&mut subscription.cursor, end, out)?;
        if count != 0 {
            return Ok(count);
        }
        let count = encode(Frame::Ready { head: through_seq }, out)?;
        subscription.phase = Phase::Live;
        Ok(count)
    }

    pub fn advance(&mut self, now: u64) -> Result<(), Error> {
        self.log.advance(now)
    }

    pub fn put(&mut self, key: &[u8], value: &[u8], expires_at: u64) -> Result<(), TopicError> {
        if key.len().saturating_add(value.len()) > self.ring.payload_capacity() {
            return Err(TopicError::FrameTooLarge);
        }
        // Even an expired put must fit on the wire before it supersedes a key.
        let header = Header::prepare(Tag::Put, expires_at, key.len(), value.len())
            .map_err(|_| TopicError::FrameTooLarge)?;
        let seq = self
            .log
            .put(key, value, expires_at)
            .map_err(TopicError::Storage)?;
        self.ring.append(&header.with_seq(seq));
        self.ring.append(key);
        self.ring.append(value);
        Ok(())
    }

    pub fn delete(&mut self, key: &[u8]) -> Result<(), TopicError> {
        let header = match Header::prepare(Tag::Delete, 0, key.len(), 0) {
            Ok(header) if key.len() <= self.ring.payload_capacity() => header,
            // Only a preloaded key can require a delete larger than history.
            _ if self.log.get(key).is_none() => return Ok(()),
            _ => return Err(TopicError::FrameTooLarge),
        };
        if let Some(seq) = self.log.delete(key).map_err(TopicError::Storage)? {
            self.ring.append(&header.with_seq(seq));
            self.ring.append(key);
        }
        Ok(())
    }

    /// Optional zero-copy access after Ready. Use [`Self::read`] at any time
    /// instead. The slice may end mid-frame. Empty means caught up.
    pub fn pending(&self, subscription: &Subscription) -> Result<&[u8], TopicError> {
        if !subscription.is_ready() {
            return Err(TopicError::InvalidProgress);
        }
        self.ring.pending(&subscription.cursor)
    }

    /// Consume bytes accepted from [`Self::pending`]. Never call for copied reads.
    pub fn written(&self, subscription: &mut Subscription, count: usize) -> Result<(), TopicError> {
        if !subscription.is_ready() {
            return Err(TopicError::InvalidProgress);
        }
        self.ring.written(&mut subscription.cursor, count)
    }
}
