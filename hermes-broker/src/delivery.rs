use crate::{Error, HEADER, Topic, TopicError};
use core::ops::{DerefMut, Range};
use hermes_core::{Frame, Subscription};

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
    Live(Subscription),
    Resync,
}

/// One subscriber. Storage holds a complete live frame or a recovery suffix
/// and Resync. Snapshot bytes are borrowed directly from the shared image.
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

    pub fn joining(&self) -> bool {
        matches!(self.position, Position::Snapshot(_))
    }

    /// True after the Resync marker drains. Start a fresh snapshot for this reader.
    pub fn waiting(&self) -> bool {
        matches!(self.position, Position::Resync) && self.pending.is_empty()
    }

    pub fn rejoin(&mut self) -> Result<(), Error> {
        if !self.waiting() {
            return Err(Error::InvalidProgress);
        }
        self.position = Position::Snapshot(None);
        self.pending = 0..0;
        Ok(())
    }

    /// A worker may take over only once all previously staged bytes are sent.
    pub fn continuation(&self) -> Option<Subscription> {
        match self.position {
            Position::Live(cursor) if self.pending.is_empty() => Some(cursor),
            _ => None,
        }
    }

    pub fn has_pending(
        &self,
        topic: &Topic<'_, impl core::alloc::Allocator + Copy>,
        snapshot: Option<&Snapshot>,
    ) -> Result<bool, Error> {
        match self.position {
            Position::Snapshot(_) => {
                let snapshot = snapshot.ok_or(Error::InvalidProgress)?;
                snapshot.check(topic)?;
                Ok(self.pending.start < snapshot.used)
            }
            Position::Live(cursor) => Ok(topic.has_pending(&cursor)? || !self.pending.is_empty()),
            _ => Ok(!self.pending.is_empty()),
        }
    }

    /// Offer bytes for one write. Reuse the same image until the reader
    /// leaves it. A live lag can be recovered with `resync`.
    pub fn pending<'a>(
        &'a mut self,
        topic: &Topic<'_, impl core::alloc::Allocator + Copy>,
        image: Option<Image<'a>>,
    ) -> Result<&'a [u8], Error> {
        match &mut self.position {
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
            Position::Live(cursor) => {
                if self.pending.is_empty() {
                    let n = stage(topic, cursor, &mut self.storage)?;
                    self.pending = 0..n;
                } else {
                    topic.has_pending(cursor)?;
                }
                Ok(&self.storage[self.pending.clone()])
            }
            _ => Ok(&self.storage[self.pending.clone()]),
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
            self.position = Position::Live(cursor);
            self.pending = 0..0;
        }
        Ok(())
    }

    /// On live history loss, finish just the frame already started, then
    /// send Resync. No previously unstarted frame is exposed after the loss.
    pub fn resync(&mut self) -> Result<(), Error> {
        if !matches!(self.position, Position::Live(_)) {
            return Err(Error::InvalidProgress);
        }
        let start = self.pending.start;
        let end = if self.pending.is_empty() {
            start
        } else {
            frame_end(&self.storage[..self.pending.end], start)?
        };
        let len = end - start;
        if len > self.storage.len() - HEADER {
            return Err(Error::InvalidCapacity);
        }
        if len != 0 {
            self.storage.copy_within(start..end, 0);
        }
        self.restart(len)
    }

    /// Reclaim a live connection from a worker which has lost history.
    /// Finish only the frame started in `chunk` before sending Resync.
    pub fn recover(storage: B, chunk: &[u8], sent: usize) -> Result<Self, Error> {
        let mut reader = Self::new(storage)?;
        let end = frame_end(chunk, sent)?;
        let len = end - sent;
        if len > reader.storage.len() - HEADER {
            return Err(Error::InvalidCapacity);
        }
        reader.storage[..len].copy_from_slice(&chunk[sent..end]);
        reader.restart(len)?;
        Ok(reader)
    }

    // Both paths reserve HEADER bytes after the saved suffix.
    fn restart(&mut self, len: usize) -> Result<(), Error> {
        let end = len + HEADER;
        Frame::Resync
            .encode_into(&mut self.storage[len..end])
            .map_err(|_| Error::InvalidCapacity)?;
        self.pending = 0..end;
        self.position = Position::Resync;
        Ok(())
    }
}

/// End of the last started frame in a batch beginning on a frame boundary.
fn frame_end(bytes: &[u8], sent: usize) -> Result<usize, Error> {
    if sent > bytes.len() {
        return Err(Error::InvalidProgress);
    }
    let mut through = 0;
    while through < sent {
        let (_, rest) = Frame::decode(&bytes[through..])
            .map_err(|_| Error::InvalidProgress)?
            .ok_or(Error::InvalidProgress)?;
        through = bytes.len() - rest.len();
    }
    Ok(through)
}

/// Stage a shareable batch of complete live frames, including across wrap.
/// The cursor advances only through the returned prefix. Retain the batch
/// until sent. On insufficient capacity the cursor remains unchanged.
pub fn stage(
    topic: &Topic<'_, impl core::alloc::Allocator + Copy>,
    reader: &mut Subscription,
    out: &mut [u8],
) -> Result<usize, Error> {
    let mut pos = *reader;
    let mut used = 0;
    while used < out.len() {
        let bytes = topic.pending(&pos)?;
        if bytes.is_empty() {
            break;
        }
        let n = bytes.len().min(out.len() - used);
        out[used..used + n].copy_from_slice(&bytes[..n]);
        topic.written(&mut pos, n)?;
        used += n;
    }
    let mut input = &out[..used];
    while let Some((_, rest)) = Frame::decode(input).map_err(|_| Error::InvalidProgress)? {
        input = rest;
    }
    let complete = used - input.len();
    if complete == 0 && !topic.pending(reader)?.is_empty() {
        return Err(Error::InvalidCapacity);
    }
    if complete == used {
        *reader = pos;
    } else {
        let mut pos = *reader;
        let mut left = complete;
        while left > 0 {
            let n = topic.pending(&pos)?.len().min(left);
            if n == 0 {
                return Err(Error::InvalidProgress);
            }
            topic.written(&mut pos, n)?;
            left -= n;
        }
        *reader = pos;
    }
    Ok(complete)
}
