#![deny(unsafe_code)]
#![cfg(any(target_os = "linux", target_os = "macos"))]

mod arena;
mod broker;
mod transport;
use arena::Arena;
pub use broker::{offer_recovery, run};
use hermes_transport::{Compression, Decoder, Encoder};
use transport::Socket;
pub use transport::Transport;

#[cfg(test)]
use hermes_core::Frame;
use hermes_core::broker::Action;
use hermes_core::client::Join;
use hermes_core::{HEADER, Slot, Subscription, Topic, TopicError};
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

fn buffer<T: Default>(len: usize) -> io::Result<Vec<T>> {
    let mut buf = Vec::new();
    buf.try_reserve_exact(len)?;
    buf.resize_with(len, T::default);
    Ok(buf)
}

fn new_generation() -> io::Result<u128> {
    let mut id = [0; 16];
    std::fs::File::open("/dev/urandom")?.read_exact(&mut id)?;
    Ok(u128::from_be_bytes(id))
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

fn protocol(error: hermes_core::broker::Error) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, format!("{error:?}"))
}

struct Publisher<S = Socket> {
    decoder: Decoder,
    socket: S,
    state: hermes_core::broker::Publisher<Vec<u8>>,
    last: Instant,
}

impl Publisher {
    fn new(
        socket: TcpStream,
        receive: usize,
        frame: usize,
        transport: &Transport,
    ) -> io::Result<Self> {
        let mut writer = Self::with_io(transport.accept(socket)?, receive, frame)?;
        writer.decoder = transport.compression.decoder()?;
        Ok(writer)
    }

    fn draining(&self) -> bool {
        !self.state.pending().is_empty() || self.socket.flushing()
    }
}

impl<S: Read + Write> Publisher<S> {
    fn with_io(socket: S, receive: usize, frame: usize) -> io::Result<Self> {
        let state =
            hermes_core::broker::Publisher::new(buffer(receive)?, buffer(receive / HEADER)?, frame)
                .map_err(protocol)?;
        Ok(Self {
            socket,
            state,
            last: Instant::now(),
            decoder: Decoder::default(),
        })
    }

    fn service(
        &mut self,
        topic: &mut Topic<'_, impl core::alloc::Allocator + Copy>,
        budget: usize,
    ) -> bool {
        if !self.state.pending().is_empty() {
            return keep(self.flush_ack())
                && !(self.state.is_closed() && self.state.pending().is_empty());
        }
        let input = self.state.input();
        let size = input.len().min(budget);
        match self
            .decoder
            .read(&mut input[..size], |buf| self.socket.read(buf))
        {
            Ok(None) => true,
            Ok(Some(0)) => false,
            Ok(Some(n)) => {
                self.last = Instant::now();
                self.state.received(topic, n).is_ok() || !self.state.pending().is_empty()
            }
            Err(error) => keep::<()>(Err(error)),
        }
    }

    fn flush_ack(&mut self) -> io::Result<()> {
        let ack = self.state.pending();
        let n = write_chunk(&mut self.socket, ack, ack.len(), &mut self.last)?;
        self.state.written(n).map_err(protocol)
    }
}

/// One growing prefix shared by all joining sockets. Only initialized,
/// staged bytes below `used` may be sent.
struct SharedSnapshot {
    state: hermes_core::broker::Snapshot,
    bytes: Vec<u8>,
    limit: usize,
    created: Instant,
}

#[cfg(test)]
thread_local! {
    static FAIL_RESERVATION: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}

impl SharedSnapshot {
    fn new(topic: &Topic<'_, impl core::alloc::Allocator + Copy>) -> io::Result<Self> {
        let limit = topic.snapshot_budget().ok_or(io::ErrorKind::OutOfMemory)?;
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
            state: hermes_core::broker::Snapshot::new(topic),
            bytes,
            limit,
            created: Instant::now(),
        })
    }

    fn build(
        &mut self,
        topic: &Topic<'_, impl core::alloc::Allocator + Copy>,
        scratch: &mut [u8],
        encoder: &mut Encoder,
    ) -> io::Result<()> {
        if scratch.is_empty() {
            return self
                .step(topic)
                .map_err(|e| io::Error::other(format!("{e:?}")));
        }
        // In compressed mode limit counts remaining *decoded* bytes.
        // Each nonempty append has at least one complete Hermes frame.
        let len = self.limit.min(scratch.len());
        self.state
            .step_encoded(topic, &mut scratch[..len], SCAN_STEPS, |chunk| {
                use hermes_core::broker::Error::InvalidCapacity;
                let data = encoder.encode(chunk).map_err(|_| InvalidCapacity)?;
                self.bytes
                    .try_reserve(data.len())
                    .map_err(|_| InvalidCapacity)?;
                self.bytes.extend_from_slice(data);
                self.limit -= chunk.len();
                Ok(data.len())
            })
            .map_err(protocol)
    }

    fn step(
        &mut self,
        topic: &Topic<'_, impl core::alloc::Allocator + Copy>,
    ) -> Result<(), TopicError> {
        let end = self
            .state
            .used()
            .saturating_add(SNAPSHOT_CHUNK)
            .min(self.limit);
        if self.bytes.len() < end {
            self.bytes.resize(end, 0);
        }
        match self.state.step(topic, &mut self.bytes, SCAN_STEPS) {
            // A preloaded entry may exceed one scheduling chunk.
            Err(TopicError::FrameTooLarge) if self.bytes.len() < self.limit => {
                self.bytes.resize(
                    self.bytes
                        .len()
                        .saturating_add(SNAPSHOT_CHUNK)
                        .min(self.limit),
                    0,
                );
                Ok(())
            }
            result => result,
        }
    }
}

struct Subscriber {
    socket: Socket,
    progress: Instant,
    state: hermes_core::broker::Subscriber<Vec<u8>>,
}

impl Subscriber {
    #[cfg(test)]
    fn new(socket: Socket, frame: usize) -> io::Result<Self> {
        let state = hermes_core::broker::Subscriber::new(buffer(frame)?).map_err(protocol)?;
        Ok(Self {
            socket,
            state,
            progress: Instant::now(),
        })
    }

    fn connecting(socket: Socket, frame: usize) -> io::Result<Self> {
        Ok(Self {
            socket,
            state: hermes_core::broker::Subscriber::connecting(buffer(frame)?).map_err(protocol)?,
            progress: Instant::now(),
        })
    }

    fn read_request(
        &mut self,
        topic: &Topic<'_, impl core::alloc::Allocator + Copy>,
        snapshot: &mut Option<SharedSnapshot>,
    ) -> io::Result<()> {
        let Action::Receive(mut request) = self.state.poll(topic, None).map_err(protocol)? else {
            return Err(io::ErrorKind::InvalidData.into());
        };
        let n = self.socket.read(request.buffer())?;
        if n == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        if request.received(topic, n).map_err(protocol)? == Some(Join::Replica) {
            self.socket.replica = Some(0);
        }
        self.progress = Instant::now();
        if self.state.joining() && snapshot.is_none() {
            *snapshot = Some(SharedSnapshot::new(topic)?);
        }
        Ok(())
    }

    #[cfg(test)]
    fn write_resumable(
        &mut self,
        topic: &Topic<'_, impl core::alloc::Allocator + Copy>,
        snapshot: Option<&SharedSnapshot>,
        budget: usize,
    ) -> io::Result<()> {
        self.write_encoded(topic, snapshot, budget, &mut Encoder::default())
    }

    fn write_encoded(
        &mut self,
        topic: &Topic<'_, impl core::alloc::Allocator + Copy>,
        snapshot: Option<&SharedSnapshot>,
        budget: usize,
        encoder: &mut Encoder,
    ) -> io::Result<()> {
        let image = snapshot
            .map(|s| s.state.image(&s.bytes))
            .transpose()
            .map_err(protocol)?;
        match self
            .state
            .poll_encoded(topic, image, |buf, n| {
                encoder
                    .encode_in_place(buf, n)
                    .map_err(|_| hermes_core::broker::Error::InvalidCapacity)
            })
            .map_err(protocol)?
        {
            Action::Send(output) => {
                let n = write_chunk(&mut self.socket, output.bytes(), budget, &mut self.progress)?;
                output.written(n).map_err(protocol)
            }
            Action::Idle | Action::AwaitSnapshot | Action::Retry => Ok(()),
            Action::Receive(_) => Err(io::ErrorKind::InvalidData.into()),
        }
    }
}

fn discard_snapshot(clients: &mut Vec<Subscriber>, snapshot: &mut Option<SharedSnapshot>) {
    clients.retain(|c| !c.state.joining());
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
/// The first false result from `running` permanently stops admission and reads.
/// Queued replies get up to five seconds to drain before a timeout error.
pub fn serve(
    incoming: TcpListener,
    outgoing: TcpListener,
    topic: &mut Topic<'_, impl core::alloc::Allocator + Copy>,
    running: impl Fn() -> bool,
) -> io::Result<()> {
    serve_with_transport(incoming, outgoing, topic, Transport::default(), running)
}

/// Like [serve] with a single policy for all publisher and subscriber sockets.
pub fn serve_with_transport(
    incoming: TcpListener,
    outgoing: TcpListener,
    topic: &mut Topic<'_, impl core::alloc::Allocator + Copy>,
    transport: Transport,
    running: impl Fn() -> bool,
) -> io::Result<()> {
    let mut limits = broker::Limits::default();
    limits.transport = transport;
    limits.generation = new_generation()?;
    broker::serve_ready(incoming, outgoing, topic, &limits, running)
}

#[cfg(test)]
mod tests;
