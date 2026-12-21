#![deny(unsafe_code)]
#![cfg(target_os = "linux")]

mod broker;
pub use broker::run;

use hermes_core::{Frame, HEADER, Slot, Subscription, Topic, TopicError};
use std::io::{self, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::mpsc;
#[cfg(test)]
use std::sync::mpsc::TryRecvError;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub const MAX_FRAME: usize = 64 * 1024;
const MAX_PUBLISHERS: usize = 32;
const MAX_SUBSCRIBERS: usize = 512;
const SNAPSHOT_CHUNK: usize = 256 * 1024;
const SCAN_STEPS: usize = 256;

fn buffer<T: Default + Clone>(len: usize) -> io::Result<Vec<T>> {
    let mut buf = Vec::new();
    buf.try_reserve_exact(len)?;
    buf.resize(len, T::default());
    Ok(buf)
}

/// Whole Unix seconds. Clamp pre-epoch readings to the earliest representable
/// instant. The writer also rejects any regression from its current time.
pub fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

// One nonblocking write. Only actual progress resets the idle timeout.
fn write_chunk(
    socket: &mut impl Write,
    data: &[u8],
    budget: usize,
    progress: &mut Instant,
) -> io::Result<usize> {
    let n = socket.write(&data[..data.len().min(budget)])?;
    if n == 0 {
        return Err(io::ErrorKind::WriteZero.into());
    }
    *progress = Instant::now();
    Ok(n)
}

struct Publisher<S = TcpStream> {
    socket: S,
    buf: Vec<u8>,
    used: usize,
    ack: Vec<u8>,
    closing: bool,
    last: Instant,
}

impl Publisher {
    fn new(socket: TcpStream, receive: usize) -> io::Result<Self> {
        socket.set_nonblocking(true)?;
        socket.set_nodelay(true)?;
        Self::with_io(socket, receive)
    }
}

impl<S: Read + Write> Publisher<S> {
    fn with_io(socket: S, receive: usize) -> io::Result<Self> {
        // Drain all replies before reading again. Each command needs at least a header.
        let mut ack = Vec::new();
        ack.try_reserve_exact(receive / HEADER)?;
        Ok(Self {
            socket,
            buf: buffer(receive)?,
            used: 0,
            ack,
            closing: false,
            last: Instant::now(),
        })
    }

    // A malformed suffix terminates input. Earlier complete commands have
    // already taken effect, so drain their replies just as for separate reads.
    fn service(&mut self, topic: &mut Topic<'_>, frame_limit: usize, budget: usize) -> bool {
        if !self.ack.is_empty() {
            return keep(self.flush_ack()) && !(self.closing && self.ack.is_empty());
        }
        let result = self.read_commands(topic, frame_limit, budget);
        if !self.ack.is_empty() && result.is_err() {
            self.closing = true;
            return true;
        }
        keep(result)
    }

    fn flush_ack(&mut self) -> io::Result<()> {
        let n = write_chunk(&mut self.socket, &self.ack, self.ack.len(), &mut self.last)?;
        self.ack.drain(..n);
        Ok(())
    }

    fn read_commands(
        &mut self,
        topic: &mut Topic<'_>,
        frame_limit: usize,
        budget: usize,
    ) -> io::Result<()> {
        let end = self.used.saturating_add(budget).min(self.buf.len());
        let n = self.socket.read(&mut self.buf[self.used..end])?;
        if n == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        self.last = Instant::now();
        self.used += n;
        let mut input = &self.buf[..self.used];
        while let Some((frame, rest)) =
            Frame::decode(input).map_err(|_| io::ErrorKind::InvalidData)?
        {
            if input.len() - rest.len() > frame_limit {
                return Err(io::ErrorKind::InvalidData.into());
            }
            let result = match frame {
                Frame::Put(e) if e.seq == 0 => topic.put(e.key, e.value, e.expires_at),
                Frame::Delete { seq: 0, key } => topic.delete(key),
                _ => return Err(io::ErrorKind::InvalidData.into()),
            };
            self.ack.push(u8::from(result.is_err()));
            input = rest;
        }
        let left = input.len();
        if left >= frame_limit {
            return Err(io::ErrorKind::InvalidData.into());
        }
        self.buf.copy_within(self.used - left..self.used, 0);
        self.used = left;
        Ok(())
    }
}

/// One growing prefix shared by all joining sockets. Only initialized,
/// staged bytes below `used` may be sent.
struct SharedSnapshot {
    subscription: Subscription,
    bytes: Vec<u8>,
    limit: usize,
    used: usize,
    created: Instant,
}

#[cfg(test)]
thread_local! {
    static FAIL_RESERVATION: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}

impl SharedSnapshot {
    fn new(topic: &Topic<'_>) -> io::Result<Self> {
        let limit = topic.ready_bound().ok_or(io::ErrorKind::OutOfMemory)?;
        let mut bytes = Vec::new();
        #[cfg(test)]
        FAIL_RESERVATION.with(|remaining| -> io::Result<()> {
            if let Some(n) = remaining.get() {
                remaining.set(n.checked_sub(1));
                if n == 0 {
                    bytes.try_reserve_exact(usize::MAX)?;
                }
            }
            Ok(())
        })?;
        bytes.try_reserve_exact(limit)?;
        Ok(Self {
            subscription: topic.subscribe(),
            bytes,
            limit,
            used: 0,
            created: Instant::now(),
        })
    }

    fn step(&mut self, topic: &Topic<'_>) -> Result<(), TopicError> {
        let start = self.used;
        let end = start.saturating_add(SNAPSHOT_CHUNK).min(self.limit);
        if self.bytes.len() < end {
            self.bytes.resize(end, 0);
        }
        for _ in 0..SCAN_STEPS {
            match topic.read(&mut self.subscription, &mut self.bytes[self.used..]) {
                Ok(n) => self.used += n,
                // The next whole entry needs a fresh chunk. The scan hasn't advanced.
                Err(TopicError::FrameTooLarge) if self.used > start => break,
                // Preloaded entries can exceed the TCP frame limit. Grow by one
                // chunk and retry the same entry on the next turn.
                Err(TopicError::FrameTooLarge) if self.bytes.len() < self.limit => {
                    let end = self
                        .bytes
                        .len()
                        .saturating_add(SNAPSHOT_CHUNK)
                        .min(self.limit);
                    self.bytes.resize(end, 0);
                    break;
                }
                Err(err) => return Err(err),
            }
            if self.subscription.is_ready() || self.used == self.bytes.len() {
                break;
            }
        }
        Ok(())
    }
}

enum Position {
    Resync,
    Snapshot(usize),
    Live(Subscription),
}

struct Subscriber {
    recovery: broker::Recovery,
    socket: TcpStream,
    progress: Instant,
    position: Position,
}

impl Subscriber {
    fn new(socket: TcpStream, position: Position) -> Self {
        Self {
            socket,
            position,
            progress: Instant::now(),
            recovery: broker::Recovery::default(),
        }
    }
    fn write_snapshot(
        &mut self,
        snapshot: Option<&SharedSnapshot>,
        budget: usize,
    ) -> io::Result<()> {
        let Position::Snapshot(offset) = &mut self.position else {
            return Err(io::ErrorKind::InvalidData.into());
        };
        let image = snapshot.ok_or(io::ErrorKind::InvalidData)?;
        let data = image
            .bytes
            .get(*offset..image.used)
            .ok_or(io::ErrorKind::InvalidData)?;
        if data.is_empty() {
            return Ok(());
        }
        let n = write_chunk(
            &mut self.socket,
            data,
            SNAPSHOT_CHUNK.min(budget),
            &mut self.progress,
        )?;
        *offset += n;
        if n == data.len() && image.subscription.is_ready() {
            self.position = Position::Live(image.subscription);
        }
        Ok(())
    }
}

fn discard_snapshot(clients: &mut Vec<Subscriber>, snapshot: &mut Option<SharedSnapshot>) {
    clients.retain(|c| !matches!(c.position, Position::Snapshot(_)));
    *snapshot = None;
}

fn keep<T>(result: io::Result<T>) -> bool {
    match result {
        Ok(_) => true,
        Err(e) => matches!(
            e.kind(),
            io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
        ),
    }
}

/// Serve a caller-owned topic with the same event loop and I/O defaults as the CLI.
/// The caller retains the topic on shutdown and on any I/O error. Resume
/// with new listeners and fresh connections. Unreceived replies remain unknown.
pub fn serve(
    incoming: TcpListener,
    outgoing: TcpListener,
    topic: &mut Topic<'_>,
    running: impl Fn() -> bool,
) -> io::Result<()> {
    broker::serve_ready(
        incoming,
        outgoing,
        topic,
        &broker::Limits::default(),
        running,
    )
}

#[cfg(test)]
mod tests;
