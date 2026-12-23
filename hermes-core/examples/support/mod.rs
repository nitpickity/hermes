//! Blocking TCP adapter shared by the standalone client and the broker demo.
use hermes_core::Frame;
use hermes_core::client::{Ack, Batch, Join, Subscriber};
use std::io::{self, Read, Write};
use std::net::TcpStream;
use std::time::{SystemTime, UNIX_EPOCH};

pub const MAX_FRAME: usize = 64 * 1024;

pub fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

// For small batches only. Large batches need concurrent reply reads.
pub fn publish(socket: &mut TcpStream, batch: Batch<'_>) -> io::Result<()> {
    let (bytes, mut replies) = batch.finish();
    let unknown =
        |e: io::Error, n: usize| io::Error::new(e.kind(), format!("{e}, unknown outcomes = {n}"));
    socket
        .write_all(bytes)
        .map_err(|e| unknown(e, replies.pending()))?;
    let mut rejected = false;
    while replies.pending() > 0 {
        let mut byte = [0];
        socket
            .read_exact(&mut byte)
            .map_err(|e| unknown(e, replies.pending()))?;
        rejected |= replies
            .accept(byte[0])
            .map_err(|e| unknown(invalid(e), replies.pending()))?
            == Ack::Rejected;
    }
    if rejected {
        return Err(io::Error::other("publication rejected"));
    }
    Ok(())
}

pub struct Reader {
    socket: TcpStream,
    buffer: Vec<u8>,
    used: usize,
    time: u64,
}

impl Reader {
    pub fn start(mut socket: TcpStream, after: u64) -> io::Result<Self> {
        socket.write_all(Join::After(after).encode(&mut [0; 9]))?;
        Ok(Self::new(socket))
    }

    pub fn new(socket: TcpStream) -> Self {
        Self {
            socket,
            buffer: vec![0; MAX_FRAME],
            used: 0,
            time: now(),
        }
    }

    /// Keep a partial frame across reads, including idle timeouts.
    pub fn read(
        &mut self,
        subscriber: &mut Subscriber<'_, std::alloc::System>,
    ) -> io::Result<Option<u64>> {
        let result = self.read_once(subscriber);
        if let Err(error) = &result
            && !retryable(error)
        {
            subscriber.disconnect();
        }
        result
    }

    fn read_once(
        &mut self,
        subscriber: &mut Subscriber<'_, std::alloc::System>,
    ) -> io::Result<Option<u64>> {
        if self.used == self.buffer.len() {
            return Err(io::Error::other("frame exceeds reader capacity"));
        }
        let result = self.socket.read(&mut self.buffer[self.used..]);
        self.time = self.time.max(now());
        subscriber.advance(self.time).map_err(invalid)?;
        match result {
            Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(n) => self.used += n,
            Err(e) => return Err(e),
        }
        let mut ready = None;
        let mut input = &self.buffer[..self.used];
        while let Some((frame, rest)) = Frame::decode(input).map_err(invalid)? {
            subscriber.apply(frame).map_err(invalid)?;
            if let Frame::Ready { head } = frame {
                ready = Some(head);
            }
            input = rest;
        }
        let left = input.len();
        self.buffer.copy_within(self.used - left..self.used, 0);
        self.used = left;
        Ok(ready)
    }
}

pub fn retryable(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut | io::ErrorKind::Interrupted
    )
}

pub fn invalid(error: impl std::fmt::Debug) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, format!("{error:?}"))
}
