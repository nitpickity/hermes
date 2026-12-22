use crate::{Error, HEADER, Topic, TopicError};
use core::ops::{DerefMut, Range};
use hermes_core::Subscription;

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

    /// Begin a TCP subscription. Reuse frame storage for the eight-byte
    /// request. Only zero needs the host's shared snapshot.
    pub fn connecting(storage: B) -> Result<Self, Error> {
        let mut reader = Self::new(storage)?;
        reader.position = Position::Request(0);
        Ok(reader)
    }

    pub fn request(&mut self) -> Option<&mut [u8]> {
        match self.position {
            Position::Request(used) => Some(&mut self.storage[used..8]),
            _ => None,
        }
    }

    /// Report bytes filled in request(). Discard this session on error.
    pub fn received(
        &mut self,
        topic: &Topic<'_, impl core::alloc::Allocator + Copy>,
        count: usize,
    ) -> Result<(), Error> {
        let Position::Request(used) = self.position else {
            return Err(Error::InvalidProgress);
        };
        if count > 8 - used {
            return Err(Error::InvalidProgress);
        }
        if used + count < 8 {
            self.position = Position::Request(used + count);
            return Ok(());
        }
        let mut bytes = [0; 8];
        bytes.copy_from_slice(&self.storage[..8]);
        self.position = match u64::from_be_bytes(bytes) {
            0 => Position::Snapshot(None),
            after => Position::Stream(topic.resume(after)?),
        };
        Ok(())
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

    /// Offer bytes for one write. Reuse the same image until the reader
    /// leaves it. On lag close the connection.
    pub fn pending<'a>(
        &'a mut self,
        topic: &Topic<'_, impl core::alloc::Allocator + Copy>,
        image: Option<Image<'a>>,
    ) -> Result<&'a [u8], Error> {
        match &mut self.position {
            Position::Request(_) => Err(Error::InvalidProgress),
            Position::Snapshot(next) => {
                let image = image.ok_or(Error::InvalidProgress)?;
                topic.has_pending(&image.cursor)?;
                if image.bytes.len() < self.pending.end {
                    return Err(Error::InvalidProgress);
                }
                self.pending.end = image.bytes.len();
                *next = image.cursor.is_ready().then_some(image.cursor);
                Ok(&image.bytes[self.pending.clone()])
            }
            Position::Stream(cursor) => {
                if self.pending.is_empty() {
                    let n = topic.read(cursor, &mut self.storage)?;
                    self.pending = 0..n;
                } else {
                    topic.has_pending(cursor)?;
                }
                Ok(&self.storage[self.pending.clone()])
            }
        }
    }

    /// Report only the accepted prefix. Dropping an offer leaves it pending.
    pub fn written(&mut self, count: usize) -> Result<(), Error> {
        if count > self.pending.len() {
            return Err(Error::InvalidProgress);
        }
        self.pending.start += count;
        if self.pending.is_empty()
            && let Position::Snapshot(Some(cursor)) = self.position
        {
            self.position = Position::Stream(cursor);
            self.pending = 0..0;
        }
        Ok(())
    }
}
