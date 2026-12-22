use super::Error;
use crate::Frame;
use crate::{HEADER, Topic};
use core::ops::{DerefMut, Range};

/// One ordered publisher. Supply owned buffers or mutable slices.
/// Read into `input`, commit with `received`, then drain `pending` before reading again.
pub struct Publisher<B> {
    input: B,
    used: usize,
    replies: B,
    pending: Range<usize>,
    frame_limit: usize,
    closed: bool,
}

impl<B: DerefMut<Target = [u8]>> Publisher<B> {
    pub fn new(input: B, replies: B, frame_limit: usize) -> Result<Self, Error> {
        if frame_limit < HEADER || input.len() < frame_limit || replies.len() < input.len() / HEADER
        {
            return Err(Error::InvalidCapacity);
        }
        Ok(Self {
            input,
            replies,
            frame_limit,
            pending: 0..0,
            used: 0,
            closed: false,
        })
    }

    /// Empty while replies are outstanding or input is closed.
    pub fn input(&mut self) -> &mut [u8] {
        if self.closed || !self.pending.is_empty() {
            return &mut [];
        }
        &mut self.input[self.used..]
    }

    /// Commit only bytes actually received. A malformed command permanently
    /// closes input. Earlier commands stand and their replies remain available.
    pub fn received(
        &mut self,
        topic: &mut Topic<'_, impl core::alloc::Allocator + Copy>,
        count: usize,
    ) -> Result<(), Error> {
        if self.closed {
            return Err(Error::Closed);
        }
        if !self.pending.is_empty() || count > self.input.len() - self.used {
            return Err(Error::InvalidProgress);
        }
        self.used += count;
        let mut input = &self.input[..self.used];
        while !input.is_empty() {
            let (frame, rest) = match Frame::decode(input) {
                Ok(Some((frame, rest))) if input.len() - rest.len() <= self.frame_limit => {
                    (frame, rest)
                }
                Ok(None) if input.len() < self.frame_limit => break,
                _ => return self.malformed(),
            };
            // One byte per complete command. Even with the retained prefix,
            // there can be at most input capacity / HEADER commands.
            let reply = &mut self.replies[self.pending.end];
            let result = match frame {
                Frame::Put(e) if e.seq == 0 => topic.put(e.key, e.value, e.expires_at),
                Frame::Delete { seq: 0, key } => topic.delete(key),
                _ => return self.malformed(),
            };
            *reply = u8::from(result.is_err());
            self.pending.end += 1;
            input = rest;
        }
        let left = input.len();
        self.input.copy_within(self.used - left..self.used, 0);
        self.used = left;
        Ok(())
    }

    fn malformed(&mut self) -> Result<(), Error> {
        self.closed = true;
        Err(Error::InvalidCommand)
    }

    pub fn is_closed(&self) -> bool {
        self.closed
    }

    pub fn pending(&self) -> &[u8] {
        &self.replies[self.pending.clone()]
    }

    pub fn written(&mut self, count: usize) -> Result<(), Error> {
        if count > self.pending.len() {
            return Err(Error::InvalidProgress);
        }
        self.pending.start += count;
        if self.pending.is_empty() {
            self.pending = 0..0;
        }
        Ok(())
    }
}
