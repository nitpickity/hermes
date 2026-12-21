//! Single-topic Linux TCP broker with one writer and outbound workers.
mod linux;
mod recovery;
pub(crate) use recovery::Recovery;
mod workers;
use super::*;
use linux::{Interest, READ, WRITE};
use std::os::fd::AsRawFd;

pub(super) struct Limits {
    workers: usize,
    queue: usize,
    slots: usize,
    arena: usize,
    ring: usize,
    frame: usize,
    publishers: usize,
    subscribers: usize,
    receive: usize,
    budget: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            workers: 1,
            queue: 64,
            slots: 100_000,
            arena: 64 << 20,
            ring: 16 << 20,
            frame: MAX_FRAME,
            publishers: MAX_PUBLISHERS,
            subscribers: MAX_SUBSCRIBERS,
            receive: 256 << 10,
            budget: 128 << 10,
        }
    }
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

impl Limits {
    fn set(&mut self, key: &str, value: &str) -> io::Result<()> {
        let field = match key {
            "--io-workers" => &mut self.workers,
            "--io-queue" => &mut self.queue,
            "--slots" => &mut self.slots,
            "--arena" => &mut self.arena,
            "--ring" => &mut self.ring,
            "--frame" => &mut self.frame,
            "--publishers" => &mut self.publishers,
            "--subscribers" => &mut self.subscribers,
            "--receive" => &mut self.receive,
            "--budget" => &mut self.budget,
            _ => return Err(invalid("unknown option, see --help")),
        };
        *field = value
            .parse()
            .map_err(|_| invalid("expected unsigned integer"))?;
        Ok(())
    }
    fn validate(&self) -> io::Result<usize> {
        if self.slots == 0
            || self.slots > u32::MAX as usize
            || self.arena > u32::MAX as usize
            || self.frame < HEADER
            || self.frame - HEADER > self.arena
            || self.frame > self.ring
            || self.frame > self.receive
            || self.publishers == 0
            || self.subscribers == 0
            || self.budget == 0
        {
            return Err(invalid(
                "invalid capacity or frame exceeds arena payload, ring or receive capacity",
            ));
        }
        let count = self
            .publishers
            .checked_add(self.subscribers)
            .and_then(|n| n.checked_add(2))
            .filter(|&n| n <= i32::MAX as usize)
            .ok_or_else(|| invalid("too many sockets"))?;
        // Bound all size calculations including a full rolling snapshot and ACK queues.
        let pool = workers::pool_layout(self)?;
        let mut total = 0usize;
        for (n, size) in [
            (pool.batches, pool.bytes_per_batch),
            (self.subscribers + 1, self.frame),
            (self.subscribers, HEADER),
            (pool.batches, 128),
            (self.slots, size_of::<Slot>()),
            (2, self.arena),
            (2, self.ring),
            (self.slots, HEADER),
            (1, HEADER),
            (count, size_of::<Interest>()),
            (self.publishers, size_of::<Publisher>()),
            (self.subscribers, size_of::<Subscriber>()),
            (self.publishers, self.receive),
            (self.publishers, self.receive / HEADER),
        ] {
            total = n
                .checked_mul(size)
                .and_then(|v| total.checked_add(v))
                .filter(|&v| v <= isize::MAX as usize)
                .ok_or_else(|| invalid("capacity overflow"))?;
        }
        Ok(count)
    }
}

pub fn run() -> io::Result<()> {
    let mut limits = Limits::default();
    let mut publish = String::from("127.0.0.1:7700");
    let mut subscribe = String::from("127.0.0.1:7701");
    let mut args = std::env::args_os().skip(1);
    while let Some(key) = args.next() {
        if key == "--help" {
            return writeln!(
                io::stdout(),
                "hermes-broker [--publish IP:PORT] [--subscribe IP:PORT] [--slots N] [--arena BYTES] [--ring BYTES] [--frame BYTES] [--publishers N] [--subscribers N] [--receive BYTES] [--budget BYTES] [--io-workers N] [--io-queue N]"
            );
        }
        let value = args
            .next()
            .and_then(|v| v.into_string().ok())
            .ok_or_else(|| invalid("missing or invalid option value"))?;
        match key.to_str().ok_or_else(|| invalid("invalid option"))? {
            "--publish" => publish = value,
            "--subscribe" => subscribe = value,
            name => limits.set(name, &value)?,
        }
    }
    limits.validate()?;
    let mut slots = buffer::<Slot>(limits.slots)?;
    let mut arena = buffer(limits.arena)?;
    let mut ring = buffer(limits.ring)?;
    let mut topic = Topic::new(&mut slots, &mut arena, &mut ring, now())
        .map_err(|_| invalid("invalid topic storage"))?;
    let incoming = TcpListener::bind(publish)?;
    let outgoing = TcpListener::bind(subscribe)?;
    let running = linux::shutdown_signals()?;
    writeln!(
        io::stderr(),
        "publish {} subscribe {}",
        incoming.local_addr()?,
        outgoing.local_addr()?
    )?;
    serve_ready(incoming, outgoing, &mut topic, &limits, running)
}

fn watch(socket: &impl AsRawFd, events: i16) -> Interest {
    Interest {
        fd: socket.as_raw_fd(),
        events,
        ready: 0,
    }
}

// Back off a failing listener (e.g. descriptor exhaustion) independently.
fn admit(listener: &TcpListener, retry: &mut Option<Instant>, mut add: impl FnMut(TcpStream)) {
    for _ in 0..32 {
        match listener.accept() {
            Ok((socket, _)) => add(socket),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::Interrupted | io::ErrorKind::ConnectionAborted
                ) =>
            {
                continue;
            }
            Err(e) => {
                let _ = writeln!(io::stderr(), "accept failed: {e}");
                *retry = Some(Instant::now());
                break;
            }
        }
    }
}

pub(super) fn serve_ready(
    incoming: TcpListener,
    outgoing: TcpListener,
    topic: &mut Topic<'_>,
    limits: &Limits,
    running: impl Fn() -> bool,
) -> io::Result<()> {
    serve_with_poll(incoming, outgoing, topic, limits, running, linux::wait)
}

fn serve_with_poll(
    incoming: TcpListener,
    outgoing: TcpListener,
    topic: &mut Topic<'_>,
    limits: &Limits,
    running: impl Fn() -> bool,
    mut poll: impl FnMut(&mut [Interest], i32) -> io::Result<()>,
) -> io::Result<()> {
    let mut set = Vec::new();
    set.try_reserve_exact(limits.validate()?)?;
    let mut writers = Vec::<Publisher>::new();
    let mut clients = Vec::<Subscriber>::new();
    writers.try_reserve_exact(limits.publishers)?;
    clients.try_reserve_exact(limits.subscribers)?;
    incoming.set_nonblocking(true)?;
    outgoing.set_nonblocking(true)?;
    let mut workers = workers::Workers::start(limits)?;
    let mut scratch = Vec::new();
    scratch.try_reserve_exact(limits.frame)?;
    let mut snapshot: Option<SharedSnapshot> = None;
    let mut retry: [Option<Instant>; 2] = [None, None];
    let mut draining = None;
    let mut retry_delivery = false;
    let mut worker_timeout = 100;
    loop {
        if !running() && draining.is_none() {
            draining = Some(Instant::now());
            clients.clear();
            snapshot = None;
        }
        if let Some(start) = draining {
            writers.retain(|w| !w.ack.is_empty());
            if writers.is_empty() {
                return Ok(());
            }
            if start.elapsed() >= Duration::from_secs(5) {
                return Err(io::ErrorKind::TimedOut.into());
            }
        }
        if draining.is_none() {
            workers.reclaim(&mut clients);
            recovery::rejoin(&mut clients, &mut snapshot, topic);
        }
        set.clear();
        for (listener, failed) in [&incoming, &outgoing].into_iter().zip(retry.iter_mut()) {
            let mut item = watch(listener, READ);
            if draining.is_some()
                || failed.is_some_and(|t| t.elapsed() < Duration::from_millis(100))
            {
                item.fd = -1;
            } else {
                *failed = None;
            }
            set.push(item);
        }
        // Keep the poll order stable through dispatch. Serve readers before
        // new writes can overwrite pending ring bytes. Admit new sockets last.
        clients.retain_mut(|c| {
            let pending = match &c.position {
                Position::Resync => c.has_tail(),
                Position::Snapshot(offset) => snapshot.as_ref().is_some_and(|s| *offset < s.used),
                Position::Live(reader) => match topic.pending(reader) {
                    Ok(bytes) => c.has_tail() || !bytes.is_empty(),
                    Err(TopicError::Lagged) => {
                        if c.restart(&[], 0).is_err() {
                            return false;
                        }
                        true
                    }
                    Err(_) => return false,
                },
            };
            if !pending && !matches!(c.position, Position::Resync) {
                c.progress = Instant::now();
            } else if c.progress.elapsed() > Duration::from_secs(30) {
                return false;
            }
            set.push(watch(&c.socket, if pending { READ | WRITE } else { READ }));
            true
        });
        let boundary = set.len();
        writers.retain(|w| {
            if w.last.elapsed() > Duration::from_secs(60) {
                return false;
            }
            set.push(watch(
                &w.socket,
                if w.ack.is_empty() { READ } else { WRITE },
            ));
            true
        });
        let building = snapshot
            .as_ref()
            .is_some_and(|s| !s.subscription.is_ready());
        // Retry a full FIFO even if the publisher stops after the last batch.
        let timeout = if building {
            0
        } else if retry_delivery {
            1
        } else {
            100
        };
        if let Err(e) = poll(&mut set, timeout.min(worker_timeout)) {
            if e.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            if matches!(
                e.kind(),
                io::ErrorKind::OutOfMemory | io::ErrorKind::WouldBlock
            ) {
                // A transient kernel resource shortage must not drop the topic.
                std::thread::sleep(Duration::from_millis(10));
                continue;
            }
            return Err(e);
        }
        if draining.is_none() && !running() {
            continue;
        }
        match topic.advance(now()) {
            Ok(()) | Err(hermes_core::Error::TimeReversed) => {}
            Err(e) => return Err(io::Error::other(format!("advance failed: {e:?}"))),
        }
        let mut reads = set[2..boundary].iter();
        clients.retain_mut(|c| {
            match reads.next().map(|p| p.ready) {
                Some(0) => true,
                Some(WRITE) => {
                    keep(c.write_resumable(topic, snapshot.as_ref(), limits.budget, &mut scratch))
                }
                // Subscribers never send bytes. Input, hangup or error ends the stream.
                _ => false,
            }
        });
        if draining.is_none() {
            workers.handoff(&mut clients, topic);
        }
        let mut writes = set[boundary..].iter();
        writers.retain_mut(|w| {
            let Some(event) = writes.next() else {
                return false;
            };
            if event.ready == 0 {
                return true;
            }
            // An error or hangup alone is not permission to read a command.
            event.ready & event.events != 0 && w.service(topic, limits.frame, limits.budget)
        });
        retry_delivery = workers.distribute(topic);
        worker_timeout = workers.pump();
        if let Some(image) = &snapshot {
            if topic.has_pending(&image.subscription).is_err() {
                discard_snapshot(&mut clients, &mut snapshot);
            } else if image.created.elapsed() >= Duration::from_secs(30)
                && !clients
                    .iter()
                    .any(|c| matches!(c.position, Position::Snapshot(_)))
            {
                snapshot = None;
            }
        }
        // An exceptional listener event must not cause an accept spin.
        for (listener, failed) in set[..2].iter().zip(&mut retry) {
            if listener.ready != 0 && listener.ready & READ == 0 {
                *failed = Some(Instant::now());
            }
        }
        if set[0].ready & READ != 0 {
            admit(&incoming, &mut retry[0], |socket| {
                if writers.len() < limits.publishers
                    && let Ok(w) = Publisher::new(socket, limits.receive)
                {
                    writers.push(w)
                }
            });
        }
        if set[1].ready & READ != 0 {
            admit(&outgoing, &mut retry[1], |socket| {
                if clients.len() + workers.active() >= limits.subscribers
                    || socket.set_nonblocking(true).is_err()
                    || socket.set_nodelay(true).is_err()
                {
                    return;
                }
                if snapshot.is_none() {
                    match SharedSnapshot::new(topic) {
                        Ok(image) => snapshot = Some(image),
                        Err(e) => {
                            let _ = writeln!(io::stderr(), "snapshot unavailable: {e}");
                            return;
                        }
                    }
                }
                clients.push(Subscriber::new(socket, Position::Snapshot(0)));
            });
        }
        if let Some(image) = &mut snapshot
            && !image.subscription.is_ready()
            && image.step(topic).is_err()
        {
            discard_snapshot(&mut clients, &mut snapshot);
        }
    }
}

#[cfg(test)]
impl Limits {
    pub(super) fn test_workers(workers: usize) -> Self {
        Self {
            workers,
            ..Self::tiny()
        }
    }
    fn tiny() -> Self {
        Self {
            workers: 1,
            queue: 64,
            slots: 3,
            arena: 6,
            frame: HEADER + 2,
            ring: HEADER + 2,
            publishers: 1,
            subscribers: 2,
            receive: HEADER + 2,
            budget: 7,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hermes_core::Entry;

    #[test]
    fn startup_bounds() {
        let mut limits = Limits::tiny();
        assert_eq!(limits.validate().unwrap(), 5);
        for (key, value) in [
            ("--io-workers", "0"),
            ("--io-workers", "3"),
            ("--io-queue", "0"),
            ("--receive", "26"),
            ("--ring", "26"),
            ("--frame", "24"),
            ("--slots", "0"),
            ("--budget", "0"),
            ("--arena", "1"),
            ("--publishers", "0"),
            ("--subscribers", "0"),
        ] {
            limits = Limits::tiny();
            limits.set(key, value).unwrap();
            assert!(limits.validate().is_err());
        }
        let mut limits = Limits {
            receive: usize::MAX,
            ..Limits::default()
        };
        assert!(limits.validate().is_err());
        assert!(
            Limits {
                workers: 1,
                queue: usize::MAX,
                ..Limits::tiny()
            }
            .validate()
            .is_err()
        );
        assert!(limits.set("--unknown", "42").is_err());
        assert!(limits.set("--frame", "-1").is_err());
    }

    #[test]
    fn stalled_reader_and_excess_connections_do_not_block_delivery() {
        for workers in [1, 2] {
            stalled_reader(workers);
        }
    }

    fn stalled_reader(workers: usize) {
        let incoming = TcpListener::bind("127.0.0.1:0").unwrap();
        let outgoing = TcpListener::bind("127.0.0.1:0").unwrap();
        let connect = |listener: &TcpListener| {
            let socket = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            socket
                .set_write_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            socket
        };
        let mut writer = connect(&incoming);
        let mut extra_writer = connect(&incoming);
        let mut slow = connect(&outgoing);
        let mut fast = connect(&outgoing);
        let mut extra_reader = connect(&outgoing);
        let limits = Limits {
            slots: 1,
            workers,
            arena: MAX_FRAME,
            ring: MAX_FRAME,
            publishers: 1,
            subscribers: 2,
            ..Limits::default()
        };
        let mut slots = [Slot::default()];
        let mut arena = vec![0; limits.arena];
        let mut ring = vec![0; limits.ring];
        let mut topic = Topic::new(&mut slots, &mut arena, &mut ring, now()).unwrap();
        std::thread::scope(|scope| {
            let (stop, rx) = mpsc::channel::<()>();
            let server = scope.spawn(move || {
                serve_ready(incoming, outgoing, &mut topic, &limits, || {
                    matches!(rx.try_recv(), Err(TryRecvError::Empty))
                })
            });
            for socket in [&mut extra_reader, &mut extra_writer] {
                assert_eq!(socket.read(&mut [0]).unwrap(), 0);
            }
            for socket in [&mut slow, &mut fast] {
                let mut ready = [0; HEADER];
                socket.read_exact(&mut ready).unwrap();
                assert_eq!(
                    Frame::decode(&ready),
                    Ok(Some((Frame::Ready { head: 0 }, &[][..])))
                );
            }
            let value = vec![42; MAX_FRAME - HEADER];
            let mut wire = vec![0; MAX_FRAME];
            let frame = Frame::Put(Entry {
                seq: 0,
                key: b"",
                value: &value,
                expires_at: u64::MAX,
            });
            let batch = frame.encode(&mut [0; HEADER]).unwrap().concat();
            // The slow peer stops reading. Each full frame replaces the ring.
            for seq in 1..=256 {
                writer.write_all(&batch).unwrap();
                let mut ack = [1];
                writer.read_exact(&mut ack).unwrap();
                assert_eq!(ack, [0]);
                fast.read_exact(&mut wire).unwrap();
                assert!(
                    matches!(Frame::decode(&wire),Ok(Some((Frame::Put(e),[]))) if e.seq==seq && e.value==value)
                );
            }
            drop(stop);
            server.join().unwrap().unwrap();
        });
    }

    #[test]
    fn shutdown_drains_batched_accept_and_rejection() {
        let incoming = TcpListener::bind("127.0.0.1:0").unwrap();
        let outgoing = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut writer = TcpStream::connect(incoming.local_addr().unwrap()).unwrap();
        writer
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let mut slots = [Slot::default()];
        let mut arena = [0; 2];
        let mut ring = [0; HEADER + 2];
        let mut topic = Topic::new(&mut slots, &mut arena, &mut ring, now()).unwrap();
        let mut batch = Vec::new();
        for key in [b"a", b"b"] {
            let frame = Frame::Put(Entry {
                key,
                value: b"v",
                seq: 0,
                expires_at: u64::MAX,
            });
            for part in frame.encode(&mut [0; HEADER]).unwrap() {
                batch.extend(part);
            }
        }
        writer.write_all(&batch).unwrap();
        let limits = Limits {
            slots: 1,
            arena: 2,
            receive: batch.len(),
            budget: batch.len(),
            ..Limits::tiny()
        };
        // One turn to accept and one to read, then stop before flushing.
        let calls = std::cell::Cell::new(0);
        serve_ready(incoming, outgoing, &mut topic, &limits, || {
            calls.set(calls.get() + 1);
            calls.get() <= 4
        })
        .unwrap();
        let mut ack = Vec::new();
        writer.read_to_end(&mut ack).unwrap();
        assert_eq!(ack, [0, 1]);
    }

    #[test]
    fn failed_poll_never_dispatches_and_the_caller_keeps_acknowledged_data() {
        let incoming = TcpListener::bind("127.0.0.1:0").unwrap();
        let outgoing = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut writer = TcpStream::connect(incoming.local_addr().unwrap()).unwrap();
        writer
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let mut slots = [Slot::default()];
        let mut arena = [0; 2];
        let mut history = [0; HEADER + 2];
        let mut topic = Topic::new(&mut slots, &mut arena, &mut history, now()).unwrap();
        let entry = Entry {
            seq: 0,
            key: b"k",
            value: b"v",
            expires_at: u64::MAX,
        };
        let command = Frame::Put(entry).encode(&mut [0; HEADER]).unwrap().concat();
        writer.write_all(&command).unwrap();
        let mut faults = [
            io::ErrorKind::Interrupted,
            io::ErrorKind::WouldBlock,
            io::ErrorKind::OutOfMemory,
        ]
        .into_iter();
        let mut flushing = false;
        let start = Instant::now();
        let result = serve_with_poll(
            incoming,
            outgoing,
            &mut topic,
            &Limits::tiny(),
            || true,
            |set, timeout| {
                assert!(start.elapsed() < Duration::from_secs(3));
                if let Some(publisher) = set.get_mut(2) {
                    if publisher.events == WRITE {
                        flushing = true;
                        if let Some(fault) = faults.next() {
                            // Results of a failed wait are unusable even if bits are set.
                            publisher.ready = WRITE;
                            return Err(fault.into());
                        }
                    } else if flushing {
                        assert_eq!(faults.len(), 0);
                        publisher.ready = READ;
                        return Err(io::ErrorKind::InvalidInput.into());
                    }
                }
                linux::wait(set, timeout)
            },
        );
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::InvalidInput);
        let mut ack = Vec::new();
        writer.read_to_end(&mut ack).unwrap();
        assert_eq!(ack, [0]);
        let mut stream = topic.subscribe();
        let mut out = [0; HEADER + 2];
        let n = topic.read(&mut stream, &mut out).unwrap();
        assert_eq!(
            Frame::decode(&out[..n]),
            Ok(Some((Frame::Put(Entry { seq: 1, ..entry }), &[][..])))
        );
        let n = topic.read(&mut stream, &mut out).unwrap();
        assert_eq!(
            Frame::decode(&out[..n]),
            Ok(Some((Frame::Ready { head: 1 }, &[][..])))
        );
        topic.delete(b"k").unwrap();
        assert!(topic.has_pending(&stream).unwrap());
    }
}
