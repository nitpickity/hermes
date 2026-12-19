#![forbid(unsafe_code)]

use hermes_transfer::{Fanout, Frame, HEADER, Log, Reader, Slot};
use std::io::{self, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub const MAX_FRAME: usize = 64 * 1024;
const MAX_PUBLISHERS: usize = 32;
const MAX_SUBSCRIBERS: usize = 512;
// A batch can span many frames. Match the per-socket write budget.
const BATCH: usize = 1024 * 1024;
const SNAPSHOT_CHUNK: usize = 256 * 1024;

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
    fn step(&mut self, tx: &mut Fanout<'_>) -> io::Result<usize> {
        if self.last.elapsed() > Duration::from_secs(60) {
            return Err(io::ErrorKind::TimedOut.into());
        }
        if !self.ack.is_empty() {
            let n = self.socket.write(&self.ack)?;
            if n == 0 {
                return Err(io::ErrorKind::WriteZero.into());
            }
            self.ack.drain(..n);
            if !self.ack.is_empty() {
                return Ok(0);
            }
        }
        let n = self.socket.read(&mut self.buf[self.used..])?;
        if n == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        self.last = Instant::now();
        self.used += n;
        let mut input = &self.buf[..self.used];
        while let Some((frame, rest)) =
            Frame::decode(input).map_err(|_| io::ErrorKind::InvalidData)?
        {
            if input.len() - rest.len() > MAX_FRAME {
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
        if left >= MAX_FRAME {
            return Err(io::ErrorKind::InvalidData.into());
        }
        self.buf.copy_within(self.used - left..self.used, 0);
        self.used = left;
        Ok(n)
    }
}

struct Subscriber {
    socket: TcpStream,
    remaining: usize,
    progress: Instant,
    reader: Reader,
}

impl Subscriber {
    fn step(&mut self, tx: &Fanout<'_>, image: &[u8]) -> io::Result<()> {
        let live = tx
            .pending(&self.reader)
            .map_err(|_| io::ErrorKind::InvalidData)?;
        let snapshot = &image[image.len() - self.remaining..];
        let (data, limit) = if snapshot.is_empty() {
            (live, BATCH)
        } else {
            (snapshot, SNAPSHOT_CHUNK)
        };
        if data.is_empty() {
            self.progress = Instant::now();
            return Ok(());
        }
        let n = match self.socket.write(&data[..limit.min(data.len())]) {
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
        if snapshot.is_empty() {
            tx.written(&mut self.reader, n).unwrap();
        } else {
            self.remaining -= n;
        }
        Ok(())
    }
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
    mut tx: Fanout<'_>,
    running: impl Fn() -> bool,
) -> io::Result<()> {
    pub_in.set_nonblocking(true)?;
    sub_in.set_nonblocking(true)?;
    // Keep accepting during snapshot construction. The kernel's listen queue
    // can be smaller than a single wave of reconnecting subscribers.
    let (accepted, pending) = std::sync::mpsc::sync_channel(MAX_SUBSCRIBERS);
    std::thread::scope(|scope| {
        let (stop, shutdown) = std::sync::mpsc::channel::<()>();
        let acceptor = scope.spawn(move || -> io::Result<()> {
            while matches!(
                shutdown.try_recv(),
                Err(std::sync::mpsc::TryRecvError::Empty)
            ) {
                match sub_in.accept() {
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
        let mut writers: Vec<Publisher> = Vec::new();
        let mut clients: Vec<Subscriber> = Vec::new();
        let mut image = Vec::new();
        let mut cached = None;
        let mut last_probe = Instant::now();
        while running() && !acceptor.is_finished() {
            tx.advance(now()).ok(); // Ignore backwards wall-clock adjustments.
            for _ in 0..16 {
                let Ok((socket, _)) = pub_in.accept() else {
                    break;
                };
                if writers.len() < MAX_PUBLISHERS
                    && socket.set_nonblocking(true).is_ok()
                    && socket.set_nodelay(true).is_ok()
                {
                    writers.push(Publisher {
                        socket,
                        buf: vec![0; BATCH],
                        used: 0,
                        ack: Vec::new(),
                        last: Instant::now(),
                    });
                }
            }
            let mut received = false;
            writers.retain_mut(|w| {
                let result = w.step(&mut tx);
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
            for _ in 0..32 {
                let Ok(socket) = pending.try_recv() else {
                    break;
                };
                if clients.len() == MAX_SUBSCRIBERS
                    || socket.set_nonblocking(true).is_err()
                    || socket.set_nodelay(true).is_err()
                {
                    continue;
                }
                let reader = match cached {
                    Some((r, created))
                        if tx.pending(&r).is_ok()
                            && (Instant::now().duration_since(created)
                                < Duration::from_secs(30)
                                || clients.iter().any(|c| c.remaining != 0)) =>
                    {
                        r
                    }
                    _ => {
                        // In-flight snapshots from the old generation have already lost their tail.
                        clients.retain(|c| c.remaining == 0);
                        image.clear();
                        let (snapshot, r) = tx.subscribe();
                        for frame in snapshot {
                            for part in frame.encode(&mut [0; HEADER]).unwrap() {
                                image.extend_from_slice(part);
                            }
                        }
                        cached = Some((r, Instant::now()));
                        r
                    }
                };
                clients.push(Subscriber {
                    socket,
                    remaining: image.len(),
                    progress: Instant::now(),
                    reader,
                });
            }
            clients.retain_mut(|c| keep(c.step(&tx, &image)));
            if !received {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        drop(stop);
        acceptor.join().unwrap()
    })
}

pub fn run(publish: &str, subscribe: &str) -> io::Result<()> {
    let incoming = TcpListener::bind(publish)?;
    let outgoing = TcpListener::bind(subscribe)?;
    let mut slots = vec![Slot::default(); 400_000];
    let mut bytes = vec![0; 1_200_000_000];
    let mut ring = vec![0; 64 << 20];
    let log = Log::new(&mut slots, &mut bytes, now()).unwrap();
    eprintln!(
        "publish {} subscribe {}",
        incoming.local_addr()?,
        outgoing.local_addr()?
    );
    serve(
        incoming,
        outgoing,
        Fanout::new(log, &mut ring).unwrap(),
        || true,
    )
}
