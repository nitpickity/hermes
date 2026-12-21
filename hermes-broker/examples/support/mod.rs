//! Blocking TCP adapter shared by the demo and the standalone reader.
use hermes_broker::{MAX_FRAME, now};
use hermes_client::Subscriber;
use hermes_core::Frame;
use std::io::{self, Read};
use std::net::TcpStream;

pub struct Reader {
    socket: TcpStream,
    buffer: Vec<u8>,
    used: usize,
    time: u64,
}

impl Reader {
    pub fn new(socket: TcpStream) -> Self {
        Self {
            socket,
            buffer: vec![0; MAX_FRAME],
            used: 0,
            time: now(),
        }
    }

    /// Keep a partial frame across reads, including idle timeouts.
    pub fn read(&mut self, subscriber: &mut Subscriber<'_>) -> io::Result<Option<u64>> {
        let result = self.read_once(subscriber);
        if let Err(error) = &result
            && !retryable(error)
        {
            subscriber.disconnect();
        }
        result
    }

    fn read_once(&mut self, subscriber: &mut Subscriber<'_>) -> io::Result<Option<u64>> {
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
