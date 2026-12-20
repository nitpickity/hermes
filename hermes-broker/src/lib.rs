#![deny(unsafe_code)]
#![cfg(target_os = "linux")]

mod broker;
pub use broker::run;

use hermes_core::{Fanout, FanoutError, Frame, HEADER, Log, Reader, Ring, Rolling, Slot};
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

pub fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

struct Publisher {
    socket: TcpStream,
    buf: Vec<u8>,
    used: usize,
    ack: Vec<u8>,
    last: Instant,
}

impl Publisher {
    fn new(socket: TcpStream, receive: usize) -> io::Result<Self> {
        socket.set_nonblocking(true)?;
        socket.set_nodelay(true)?;
        // Drain all replies before reading again. Each command needs at least a header.
        let mut ack = Vec::new();
        ack.try_reserve_exact(receive / HEADER)?;
        Ok(Self {
            socket,
            buf: buffer(receive)?,
            used: 0,
            ack,
            last: Instant::now(),
        })
    }

    fn flush_ack(&mut self) -> io::Result<()> {
        let n = self.socket.write(&self.ack)?;
        if n == 0 {
            return Err(io::ErrorKind::WriteZero.into());
        }
        self.ack.drain(..n);
        self.last = Instant::now();
        Ok(())
    }

    fn step(&mut self, tx: &mut Fanout<'_>, frame_limit: usize, budget: usize) -> io::Result<()> {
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
                Frame::Put(e) if e.seq == 0 => tx.put(e.key, e.value, e.expires_at),
                Frame::Delete { seq: 0, key } => tx.remove(key),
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
struct Snapshot {
    join: Rolling,
    bytes: Vec<u8>,
    limit: usize,
    used: usize,
    created: Instant,
}

#[cfg(test)]
thread_local! {
    static FAIL_RESERVATION: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}

impl Snapshot {
    fn new(tx: &Fanout<'_>) -> io::Result<Self> {
        let limit = tx.snapshot_bound().ok_or(io::ErrorKind::OutOfMemory)?;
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
            join: tx.rolling(),
            bytes,
            limit,
            used: 0,
            created: Instant::now(),
        })
    }

    fn step(&mut self, tx: &Fanout<'_>) -> Result<(), FanoutError> {
        let start = self.used;
        let end = start.saturating_add(SNAPSHOT_CHUNK).min(self.limit);
        if self.bytes.len() < end {
            self.bytes.resize(end, 0);
        }
        for _ in 0..SCAN_STEPS {
            match tx.stage(&mut self.join, &mut self.bytes[self.used..]) {
                Ok(n) => self.used += n,
                // The next whole entry needs a fresh chunk. The scan hasn't advanced.
                Err(FanoutError::FrameTooLarge) if self.used > start => break,
                // Preloaded entries can exceed the TCP frame limit. Grow by one
                // chunk and retry the same entry on the next turn.
                Err(FanoutError::FrameTooLarge) if self.bytes.len() < self.limit => {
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
            if self.join.live().is_some() || self.used == self.bytes.len() {
                break;
            }
        }
        Ok(())
    }
}

enum Position {
    Reset,
    Snapshot(usize),
    Live(Reader),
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
    fn write_snapshot(&mut self, snapshot: Option<&Snapshot>, budget: usize) -> io::Result<()> {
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
        let n = self
            .socket
            .write(&data[..SNAPSHOT_CHUNK.min(budget).min(data.len())])?;
        if n == 0 {
            return Err(io::ErrorKind::WriteZero.into());
        }
        self.progress = Instant::now();
        *offset += n;
        if n == data.len()
            && let Some(reader) = image.join.live()
        {
            self.position = Position::Live(reader);
        }
        Ok(())
    }
}

fn discard_snapshot(clients: &mut Vec<Subscriber>, snapshot: &mut Option<Snapshot>) {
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
/// The supplied log and ring enforce their own storage limits.
pub fn serve(
    incoming: TcpListener,
    outgoing: TcpListener,
    tx: Fanout<'_>,
    running: impl Fn() -> bool,
) -> io::Result<()> {
    broker::serve_ready(incoming, outgoing, tx, &broker::Limits::default(), running)
}

#[cfg(test)]
mod tests;
