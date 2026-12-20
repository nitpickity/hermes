#![deny(unsafe_code)]

#[cfg(target_os = "linux")]
pub mod broker;

use hermes_core::{Fanout, FanoutError, Frame, HEADER, Log, Reader, Ring, Rolling, Slot};
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::mpsc::{self, TryRecvError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub const MAX_FRAME: usize = 64 * 1024;
const MAX_PUBLISHERS: usize = 32;
const MAX_SUBSCRIBERS: usize = 512;
// A batch can span many frames. Match the per-socket write budget.
const BATCH: usize = 1024 * 1024;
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

    fn step(
        &mut self,
        tx: &mut Fanout<'_>,
        frame_limit: usize,
        budget: usize,
    ) -> io::Result<usize> {
        if self.last.elapsed() > Duration::from_secs(60) {
            return Err(io::ErrorKind::TimedOut.into());
        }
        if !self.ack.is_empty() {
            self.flush_ack()?;
            if !self.ack.is_empty() {
                return Ok(0);
            }
        }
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
        Ok(n)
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
    #[cfg(target_os = "linux")]
    Reset,
    Snapshot(usize),
    Live(Reader),
}

struct Subscriber {
    #[cfg(target_os = "linux")]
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
            #[cfg(target_os = "linux")]
            recovery: broker::Recovery::default(),
        }
    }
    fn step(
        &mut self,
        tx: &Fanout<'_>,
        snapshot: Option<&Snapshot>,
        budget: usize,
    ) -> io::Result<()> {
        let (data, limit, handoff) = match &self.position {
            #[cfg(target_os = "linux")]
            Position::Reset => return Err(io::ErrorKind::InvalidData.into()),
            Position::Snapshot(offset) => {
                let image = snapshot.ok_or(io::ErrorKind::InvalidData)?;
                let pending = image
                    .bytes
                    .get(*offset..image.used)
                    .ok_or(io::ErrorKind::InvalidData)?;
                (pending, SNAPSHOT_CHUNK, image.join.live())
            }
            Position::Live(reader) => (
                tx.pending(reader).map_err(|_| io::ErrorKind::InvalidData)?,
                BATCH,
                None,
            ),
        };
        if data.is_empty() {
            self.progress = Instant::now();
            return Ok(());
        }
        let n = match self
            .socket
            .write(&data[..limit.min(budget).min(data.len())])
        {
            Err(e)
                if e.kind() == io::ErrorKind::WouldBlock
                    && self.progress.elapsed() > Duration::from_secs(30) =>
            {
                return Err(io::ErrorKind::TimedOut.into());
            }
            result => result?,
        };
        self.progress = Instant::now();
        if n == 0 {
            return Err(io::ErrorKind::WriteZero.into());
        }
        match &mut self.position {
            #[cfg(target_os = "linux")]
            Position::Reset => return Err(io::ErrorKind::InvalidData.into()),
            Position::Snapshot(offset) => {
                *offset += n;
                if n == data.len()
                    && let Some(reader) = handoff
                {
                    self.position = Position::Live(reader);
                }
            }
            Position::Live(reader) => tx
                .written(reader, n)
                .map_err(|_| io::ErrorKind::InvalidData)?,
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

/// Both listeners belong to this loop. The caller chooses storage and shutdown policy.
pub fn serve(
    pub_in: TcpListener,
    sub_in: TcpListener,
    tx: Fanout<'_>,
    running: impl Fn() -> bool,
) -> io::Result<()> {
    serve_with_acceptor(pub_in, &sub_in, tx, running, TcpListener::accept)
}

fn serve_with_acceptor(
    pub_in: TcpListener,
    sub_in: &TcpListener,
    mut tx: Fanout<'_>,
    running: impl Fn() -> bool,
    mut accept: impl FnMut(&TcpListener) -> io::Result<(TcpStream, SocketAddr)> + Send,
) -> io::Result<()> {
    pub_in.set_nonblocking(true)?;
    sub_in.set_nonblocking(true)?;
    let mut writers: Vec<Publisher> = Vec::new();
    let mut clients: Vec<Subscriber> = Vec::new();
    writers.try_reserve_exact(MAX_PUBLISHERS)?;
    clients.try_reserve_exact(MAX_SUBSCRIBERS)?;
    // Keep accepting during snapshot construction. The kernel's listen queue
    // can be smaller than a single wave of reconnecting subscribers.
    let (accepted, pending) = mpsc::sync_channel(MAX_SUBSCRIBERS);
    std::thread::scope(|scope| {
        let (stop, shutdown) = mpsc::channel::<()>();
        let acceptor =
            std::thread::Builder::new().spawn_scoped(scope, move || -> io::Result<()> {
                while matches!(shutdown.try_recv(), Err(TryRecvError::Empty)) {
                    match accept(sub_in) {
                        Ok((socket, _)) => {
                            let _ = accepted.try_send(socket);
                        }
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                            std::thread::sleep(Duration::from_millis(1))
                        }
                        Err(e)
                            if matches!(
                                e.kind(),
                                io::ErrorKind::Interrupted | io::ErrorKind::ConnectionAborted
                            ) =>
                        {
                            continue;
                        }
                        Err(e) => return Err(e),
                    }
                }
                Ok(())
            });
        let mut snapshot: Option<Snapshot> = None;
        let mut last_probe = Instant::now();
        while running() {
            tx.advance(now()).ok(); // Ignore backwards wall-clock adjustments.
            for _ in 0..16 {
                let Ok((socket, _)) = pub_in.accept() else {
                    break;
                };
                if writers.len() < MAX_PUBLISHERS
                    && let Ok(writer) = Publisher::new(socket, BATCH)
                {
                    writers.push(writer);
                }
            }
            let mut received = false;
            writers.retain_mut(|w| {
                let result = w.step(&mut tx, MAX_FRAME, BATCH);
                received |= matches!(result, Ok(1..));
                keep(result)
            });
            if last_probe.elapsed() >= Duration::from_secs(1) {
                // Subscriber sockets are receive-only at the client. EOF or input closes them.
                clients.retain(|c| match c.socket.peek(&mut [0]) {
                    Err(e) => matches!(
                        e.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                    ),
                    Ok(_) => false,
                });
                last_probe = Instant::now();
            }
            // Validate the shared continuation once, including while sockets stall.
            if let Some(image) = &snapshot {
                if tx.check_lag(&image.join).is_err() {
                    discard_snapshot(&mut clients, &mut snapshot);
                } else if image.created.elapsed() >= Duration::from_secs(30)
                    && !clients
                        .iter()
                        .any(|c| matches!(c.position, Position::Snapshot(_)))
                {
                    snapshot = None;
                }
            }
            for _ in 0..32 {
                let socket = match pending.try_recv() {
                    Ok(socket) => socket,
                    Err(TryRecvError::Empty) => break,
                    // The helper only accelerates admission. The writer owns the listener.
                    Err(TryRecvError::Disconnected) => match sub_in.accept() {
                        Ok((socket, _)) => socket,
                        Err(_) => break,
                    },
                };
                if clients.len() == MAX_SUBSCRIBERS
                    || socket.set_nonblocking(true).is_err()
                    || socket.set_nodelay(true).is_err()
                {
                    continue;
                }
                if snapshot.is_none() {
                    let Ok(image) = Snapshot::new(&tx) else { break };
                    snapshot = Some(image);
                }
                clients.push(Subscriber::new(socket, Position::Snapshot(0)));
            }
            if let Some(image) = &mut snapshot
                && image.join.live().is_none()
                && image.step(&tx).is_err()
            {
                discard_snapshot(&mut clients, &mut snapshot);
            }
            clients.retain_mut(|c| keep(c.step(&tx, snapshot.as_ref(), BATCH)));
            let building = snapshot.as_ref().is_some_and(|s| s.join.live().is_none());
            if !received && !building {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        drop(stop);
        // Report helper failures only after the caller has stopped the topic.
        acceptor?.join().map_err(|_| io::ErrorKind::Other)?
    })
}

pub fn run(publish: &str, subscribe: &str) -> io::Result<()> {
    let incoming = TcpListener::bind(publish)?;
    let outgoing = TcpListener::bind(subscribe)?;
    let mut slots = buffer::<Slot>(400_000)?;
    let mut bytes = buffer(1_200_000_000)?;
    let mut ring = buffer(64 << 20)?;
    let log = Log::new(&mut slots, &mut bytes, now()).map_err(|_| io::ErrorKind::InvalidInput)?;
    let ring = Ring::new(&mut ring).map_err(|_| io::ErrorKind::InvalidInput)?;
    let tx = Fanout::new(log, ring);
    writeln!(
        io::stderr(),
        "publish {} subscribe {}",
        incoming.local_addr()?,
        outgoing.local_addr()?
    )?;
    serve(incoming, outgoing, tx, || true)
}

#[cfg(test)]
mod tests;
