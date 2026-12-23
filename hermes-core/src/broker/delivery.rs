use super::Error;
use crate::Subscription;
use crate::client::Join;
use crate::{HEADER, Topic, TopicError};
use core::ops::{DerefMut, Range};

/// Progress building a shared snapshot. Keep its bytes in one host buffer.
/// The buffer may grow between steps but its staged prefix must stay intact.
pub struct Snapshot {
    cursor: Subscription,
    used: usize,
}

impl Snapshot {
    pub fn new(topic: &Topic<'_, impl core::alloc::Allocator + Copy>) -> Self {
        Self {
            cursor: topic.subscribe(),
            used: 0,
        }
    }

    pub fn used(&self) -> usize {
        self.used
    }

    pub fn is_ready(&self) -> bool {
        self.cursor.is_ready()
    }

    pub fn check(
        &self,
        topic: &Topic<'_, impl core::alloc::Allocator + Copy>,
    ) -> Result<(), TopicError> {
        topic.has_pending(&self.cursor).map(|_| ())
    }

    /// Take at most `steps` scan/replay steps. Grow the output on
    /// FrameTooLarge. On lag discard the image and disconnect its readers.
    pub fn step(
        &mut self,
        topic: &Topic<'_, impl core::alloc::Allocator + Copy>,
        out: &mut [u8],
        steps: usize,
    ) -> Result<(), TopicError> {
        let start = self.used;
        for _ in 0..steps {
            if self.is_ready() {
                break;
            }
            let rest = out.get_mut(self.used..).ok_or(TopicError::FrameTooLarge)?;
            match topic.read(&mut self.cursor, rest) {
                Ok(n) => self.used += n,
                Err(TopicError::FrameTooLarge) if self.used > start => break,
                Err(e) => return Err(e),
            }
            if self.used == out.len() {
                break;
            }
        }
        Ok(())
    }

    /// Stage a chunk in scratch space and append its encoded representation
    /// to the shared image. Commit the cursor and transmitted length together.
    /// The callback must append the whole chunk or leave the image unchanged.
    pub fn step_encoded(
        &mut self,
        topic: &Topic<'_, impl core::alloc::Allocator + Copy>,
        scratch: &mut [u8],
        steps: usize,
        append: impl FnOnce(&[u8]) -> Result<usize, Error>,
    ) -> Result<(), Error> {
        let mut chunk = Self {
            cursor: self.cursor,
            used: 0,
        };
        chunk.step(topic, scratch, steps).map_err(Error::Topic)?;
        if chunk.used != 0 {
            let n = append(&scratch[..chunk.used])?;
            if n == 0 {
                return Err(Error::InvalidProgress);
            }
            self.used = self.used.checked_add(n).ok_or(Error::InvalidCapacity)?;
        }
        self.cursor = chunk.cursor;
        Ok(())
    }

    /// Pair this snapshot with the same storage passed to `step`.
    pub fn image<'a>(&self, bytes: &'a [u8]) -> Result<Image<'a>, Error> {
        Ok(Image {
            bytes: bytes.get(..self.used).ok_or(Error::InvalidCapacity)?,
            cursor: self.cursor,
        })
    }
}

/// A staged prefix, shared by every subscriber joining this snapshot.
#[derive(Clone, Copy)]
pub struct Image<'a> {
    bytes: &'a [u8],
    cursor: Subscription,
}

enum Position {
    Snapshot(Option<Subscription>),
    Request(usize),
    Stream(Subscription),
}

/// One subscriber. Storage holds unsent live bytes. Snapshot bytes are borrowed directly from the shared image.
pub struct Subscriber<B> {
    storage: B,
    position: Position,
    pending: Range<usize>,
}

impl<B: DerefMut<Target = [u8]>> Subscriber<B> {
    pub fn new(storage: B) -> Result<Self, Error> {
        if storage.len() < HEADER {
            return Err(Error::InvalidCapacity);
        }
        Ok(Self {
            storage,
            position: Position::Snapshot(None),
            pending: 0..0,
        })
    }

    /// Begin a TCP subscription. Reuse frame storage for the join request.
    pub fn connecting(storage: B) -> Result<Self, Error> {
        let mut reader = Self::new(storage)?;
        reader.position = Position::Request(0);
        Ok(reader)
    }

    pub fn is_connecting(&self) -> bool {
        matches!(self.position, Position::Request(_))
    }

    /// Continue the same live stream after a worker handoff. The first
    /// `unsent` bytes in storage must immediately precede `cursor`.
    pub fn resume(storage: B, cursor: Subscription, unsent: usize) -> Result<Self, Error> {
        if !cursor.is_ready() || unsent > storage.len() {
            return Err(Error::InvalidProgress);
        }
        let mut reader = Self::new(storage)?;
        reader.position = Position::Stream(cursor);
        reader.pending = 0..unsent;
        Ok(reader)
    }

    pub fn joining(&self) -> bool {
        matches!(self.position, Position::Snapshot(_))
    }

    /// A worker may take over only once all previously staged bytes are sent.
    pub fn continuation(&self) -> Option<Subscription> {
        match self.position {
            Position::Stream(cursor) if cursor.is_ready() && self.pending.is_empty() => {
                Some(cursor)
            }
            _ => None,
        }
    }

    pub fn has_pending(
        &self,
        topic: &Topic<'_, impl core::alloc::Allocator + Copy>,
        snapshot: Option<&Snapshot>,
    ) -> Result<bool, Error> {
        match self.position {
            Position::Request(_) => Ok(false),
            Position::Snapshot(_) => {
                let snapshot = snapshot.ok_or(Error::InvalidProgress)?;
                snapshot.check(topic)?;
                Ok(self.pending.start < snapshot.used)
            }
            Position::Stream(cursor) => Ok(topic.has_pending(&cursor)? || !self.pending.is_empty()),
        }
    }

    /// Take one bounded step. Keep using the same growing snapshot until
    /// the join completes. An action borrows the session but never the topic.
    pub fn poll<'a>(
        &'a mut self,
        topic: &Topic<'_, impl core::alloc::Allocator + Copy>,
        image: Option<Image<'a>>,
    ) -> Result<Action<'a>, Error> {
        self.poll_encoded(topic, image, |_, n| Ok(n))
    }

    /// Transform newly staged individual frames once. The first n bytes
    /// contain one complete frame. Return the new length in the same buffer.
    /// Shared images and previously staged suffixes are already encoded.
    pub fn poll_encoded<'a>(
        &'a mut self,
        topic: &Topic<'_, impl core::alloc::Allocator + Copy>,
        image: Option<Image<'a>>,
        encode: impl FnOnce(&mut [u8], usize) -> Result<usize, Error>,
    ) -> Result<Action<'a>, Error> {
        let bytes = match &mut self.position {
            Position::Request(used) => {
                // The initial checkpoint and optional tag both fit in HEADER.
                let end = if *used == 8 { 9 } else { 8 };
                return Ok(Action::Receive(Request {
                    used: *used,
                    position: &mut self.position,
                    bytes: &mut self.storage[..end],
                }));
            }
            Position::Snapshot(next) => {
                let Some(image) = image else {
                    return Ok(Action::AwaitSnapshot);
                };
                topic.has_pending(&image.cursor)?;
                if image.bytes.len() < self.pending.end {
                    return Err(Error::InvalidProgress);
                }
                self.pending.end = image.bytes.len();
                *next = image.cursor.is_ready().then_some(image.cursor);
                if self.pending.is_empty() {
                    return Ok(Action::AwaitSnapshot);
                }
                &image.bytes[self.pending.clone()]
            }
            Position::Stream(cursor) => {
                if self.pending.is_empty() {
                    let mut next = *cursor;
                    let n = topic.read(&mut next, &mut self.storage)?;
                    if n == 0 {
                        *cursor = next;
                        return Ok(if topic.has_pending(cursor)? {
                            Action::Retry
                        } else {
                            Action::Idle
                        });
                    }
                    let n = encode(&mut self.storage, n)?;
                    if n == 0 || n > self.storage.len() {
                        return Err(Error::InvalidCapacity);
                    }
                    *cursor = next;
                    self.pending = 0..n;
                } else {
                    topic.has_pending(cursor)?;
                }
                &self.storage[self.pending.clone()]
            }
        };
        Ok(Action::Send(Output {
            position: &mut self.position,
            pending: &mut self.pending,
            bytes,
        }))
    }
}

/// Drop an offer without reporting progress only if no bytes were transferred.
#[must_use]
pub enum Action<'a> {
    Receive(Request<'a>),
    Send(Output<'a>),
    /// Provide a shared snapshot or extend its staged prefix.
    AwaitSnapshot,
    /// Scan work remains. Schedule another turn without waiting for new data.
    Retry,
    /// Caught up. Wait for a publication.
    Idle,
}

/// An incomplete subscription request. Report a read at most once.
pub struct Request<'a> {
    used: usize,
    position: &'a mut Position,
    bytes: &'a mut [u8],
}

impl Request<'_> {
    pub fn buffer(&mut self) -> &mut [u8] {
        &mut self.bytes[self.used..]
    }

    /// Commit only bytes filled in buffer(). A complete replica join requires
    /// a generation reply before the snapshot. Close on error.
    pub fn received(
        self,
        topic: &Topic<'_, impl core::alloc::Allocator + Copy>,
        count: usize,
    ) -> Result<Option<Join>, Error> {
        if count > self.bytes.len() - self.used {
            return Err(Error::InvalidProgress);
        }
        let used = self.used + count;
        let Some(join) = Join::decode(&self.bytes[..used]).map_err(|_| Error::InvalidCommand)?
        else {
            *self.position = Position::Request(used);
            return Ok(None);
        };
        *self.position = match join {
            Join::After(0) | Join::Replica => Position::Snapshot(None),
            Join::After(after) => Position::Stream(topic.resume(after)?),
        };
        Ok(Some(join))
    }
}

/// A nonempty offer. Reporting progress consumes it even on a short write.
pub struct Output<'a> {
    position: &'a mut Position,
    pending: &'a mut Range<usize>,
    bytes: &'a [u8],
}

impl Output<'_> {
    pub fn bytes(&self) -> &[u8] {
        self.bytes
    }

    pub fn written(self, count: usize) -> Result<(), Error> {
        if count > self.bytes.len() {
            return Err(Error::InvalidProgress);
        }
        self.pending.start += count;
        if count == self.bytes.len()
            && let Position::Snapshot(Some(cursor)) = *self.position
        {
            *self.position = Position::Stream(cursor);
            *self.pending = 0..0;
        }
        Ok(())
    }
}
