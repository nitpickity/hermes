//! Single-topic TCP broker with one writer and outbound workers.
mod recovery;
pub(crate) mod unix;
pub use recovery::offer_recovery;
mod workers;
use super::*;
use std::os::fd::AsRawFd;
use unix::{Interest, READ, WRITE};

pub(super) struct Limits {
    pub(super) transport: Transport,
    pub(super) generation: u128,
    workers: usize,
    queue: usize,
    slots: usize,
    arena: usize,
    ring: usize,
    delete_bytes: usize,
    frame: usize,
    publishers: usize,
    subscribers: usize,
    receive: usize,
    budget: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            transport: Transport::default(),
            generation: 0,
            workers: 1,
            queue: 64,
            slots: 100_000,
            arena: 64 << 20,
            ring: 16 << 20,
            delete_bytes: 4 << 20,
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
    fn snapshot_staging(&self) -> usize {
        if self.transport.compression == Compression::Off {
            0
        } else {
            self.frame.max(SNAPSHOT_CHUNK)
        }
    }

    fn set(&mut self, key: &str, value: &str) -> io::Result<()> {
        let field = match key {
            "--io-workers" => &mut self.workers,
            "--io-queue" => &mut self.queue,
            "--slots" => &mut self.slots,
            "--arena" => &mut self.arena,
            "--ring" => &mut self.ring,
            "--delete-bytes" => &mut self.delete_bytes,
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
            || self.frame < HEADER
            || self.frame - HEADER > self.arena
            || self.ring < 8
            || self.frame - HEADER + 4 > self.delete_bytes
            || self.frame > self.receive
            || self.publishers == 0
            || self.subscribers == 0
            || self.budget == 0
        {
            return Err(invalid(
                "invalid capacity or frame exceeds arena, removal key or receive capacity",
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
        let compression = self.transport.compression;
        // A nonempty snapshot chunk has at least HEADER bytes. Even at that
        // minimum Zstandard's compression bound is less than four times its input.
        let compressed = compression != Compression::Off;
        let snapshot = if compressed { 4 } else { 1 };
        let staging = self.snapshot_staging();
        let mut total = 0usize;
        for (n, size) in [
            (pool.batches, pool.bytes_per_batch),
            // Each reader holds at most one catch-up frame or evicted suffix.
            (self.subscribers, pool.bytes_per_batch),
            (self.publishers, compression.decoder_bytes()),
            (
                self.publishers + self.subscribers,
                self.transport.tls_output_bytes(),
            ),
            (1, staging),
            (
                usize::from(compressed),
                compression.bound(staging.max(self.budget))?,
            ),
            (pool.batches, 128),
            (self.slots, size_of::<Slot<&crate::Arena>>()),
            (1 + snapshot, self.arena),
            (1 + snapshot, self.ring),
            (1 + snapshot, self.delete_bytes),
            (self.slots, snapshot * HEADER),
            (snapshot, HEADER),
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
    let mut generation = None;
    let mut discovery_ms = None;
    let mut transfer_ms = None;
    #[cfg(feature = "tls")]
    let (mut cert, mut key_path) = (None, None);
    let mut args = std::env::args_os().skip(1);
    while let Some(key) = args.next() {
        if key == "--zstd" {
            #[cfg(feature = "zstd")]
            {
                limits.transport = limits.transport.zstd();
                continue;
            }
            #[cfg(not(feature = "zstd"))]
            return Err(invalid("rebuild with --features zstd"));
        }
        if key == "--help" {
            return writeln!(
                io::stdout(),
                "hermes-broker [--tls-cert PEM --tls-key PEM] [--zstd] [--publish IP:PORT] [--subscribe IP:PORT] [--slots N] [--arena BYTES] [--ring BYTES] [--delete-bytes BYTES] [--frame BYTES] [--publishers N] [--subscribers N] [--receive BYTES] [--budget BYTES] [--io-workers N] [--io-queue N] [--recover GENERATION_HEX [--discovery-ms N] [--transfer-ms N]]"
            );
        }
        let value = args
            .next()
            .and_then(|v| v.into_string().ok())
            .ok_or_else(|| invalid("missing or invalid option value"))?;
        match key.to_str().ok_or_else(|| invalid("invalid option"))? {
            #[cfg(feature = "tls")]
            "--tls-cert" => cert = Some(value),
            #[cfg(feature = "tls")]
            "--tls-key" => key_path = Some(value),
            #[cfg(not(feature = "tls"))]
            "--tls-cert" | "--tls-key" => return Err(invalid("rebuild with --features tls")),
            "--publish" => publish = value,
            "--subscribe" => subscribe = value,
            "--recover" => {
                generation = Some(
                    u128::from_str_radix(&value, 16)
                        .map_err(|_| invalid("expected hexadecimal generation"))?,
                )
            }
            "--discovery-ms" => {
                discovery_ms = Some(
                    value
                        .parse()
                        .map_err(|_| invalid("invalid discovery timeout"))?,
                )
            }
            "--transfer-ms" => {
                transfer_ms = Some(
                    value
                        .parse()
                        .map_err(|_| invalid("invalid transfer timeout"))?,
                )
            }
            name => limits.set(name, &value)?,
        }
    }
    #[cfg(feature = "tls")]
    match (cert, key_path) {
        (None, None) => {}
        (Some(cert), Some(key)) => {
            limits.transport = limits
                .transport
                .tls(&std::fs::read(cert)?, &std::fs::read(key)?)?;
        }
        _ => return Err(invalid("TLS requires both --tls-cert and --tls-key")),
    }
    if generation.is_none() && (discovery_ms.is_some() || transfer_ms.is_some()) {
        return Err(invalid("recovery options require --recover"));
    }
    let discovery_ms = discovery_ms.unwrap_or(1000);
    let transfer_ms = transfer_ms.unwrap_or(30000);
    limits.validate()?;
    let arena = crate::Arena::new(limits.arena)?;
    arena.check_frame(limits.frame - HEADER)?;
    let mut slots = buffer::<Slot<_>>(limits.slots)?;
    let mut ring = buffer(limits.ring)?;
    let mut removed = buffer(limits.delete_bytes)?;
    limits.generation = new_generation()?;
    let outgoing = TcpListener::bind(subscribe)?;
    let log = if let Some(generation) = generation {
        if discovery_ms == 0 || transfer_ms == 0 {
            return Err(invalid("recovery timeouts must be positive"));
        }
        recovery::Discovery {
            generation,
            window: Duration::from_millis(discovery_ms),
            transfer: Duration::from_millis(transfer_ms),
        }
        .restore(&outgoing, &limits, &mut slots, &arena)?
    } else {
        hermes_core::Log::new(&mut slots, &arena, limits.arena, now())
            .map_err(|_| invalid("invalid log storage"))?
    };
    let mut topic = Topic::from_log_with_history(log, &mut ring, &mut removed)
        .map_err(|_| invalid("invalid topic storage"))?;
    let incoming = TcpListener::bind(publish)?;
    let running = unix::shutdown_signals()?;
    // Keep the address line stable for tools that read only the first line.
    let startup = format!(
        "publish {} subscribe {}\ngeneration {:032x}\n",
        incoming.local_addr()?,
        outgoing.local_addr()?,
        limits.generation
    );
    io::stderr().write_all(startup.as_bytes())?;
    serve_ready(incoming, outgoing, &mut topic, &limits, running)
}

fn watch(socket: &impl AsRawFd, events: i16) -> Interest {
    Interest {
        fd: socket.as_raw_fd(),
        events,
        revents: 0,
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
    topic: &mut Topic<'_, impl core::alloc::Allocator + Copy>,
    limits: &Limits,
    running: impl Fn() -> bool,
) -> io::Result<()> {
    serve_with_poll(incoming, outgoing, topic, limits, running, unix::wait)
}

fn serve_with_poll(
    incoming: TcpListener,
    outgoing: TcpListener,
    topic: &mut Topic<'_, impl core::alloc::Allocator + Copy>,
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
    let compression = limits.transport.compression;
    let frame_storage = compression.bound(limits.frame)?;
    let mut scratch = buffer(limits.snapshot_staging())?;
    let mut workers = workers::Workers::start(limits)?;
    let mut snapshot: Option<SharedSnapshot> = None;
    let mut retry: [Option<Instant>; 2] = [None, None];
    let mut retry_delivery = false;
    let mut worker_timeout = 100;
    let mut welcome = [hermes_core::client::REPLICA_ACK; 17];
    welcome[1..].copy_from_slice(&limits.generation.to_be_bytes());
    while running() {
        workers.reclaim(&mut clients);
        // Transfer caught-up sockets before polling so the writer and inline
        // worker cannot both spend the same socket's budget this turn.
        workers.handoff(&mut clients, topic);
        set.clear();
        for (listener, failed) in [&incoming, &outgoing].into_iter().zip(retry.iter_mut()) {
            let mut item = watch(listener, READ);
            if failed.is_some_and(|t| t.elapsed() < Duration::from_millis(100)) {
                item.fd = -1;
            } else {
                *failed = None;
            }
            set.push(item);
        }
        // Keep the poll order stable through dispatch. Serve readers before
        // new writes can overwrite unread references. Admit new sockets last.
        let mut buffered = false;
        clients.retain_mut(|c| {
            let pending = match c
                .state
                .has_pending(topic, snapshot.as_ref().map(|s| &s.state))
            {
                Ok(pending) => pending || c.socket.replica.is_some_and(|sent| sent < welcome.len()),
                Err(_) => return false,
            };
            if !pending && !c.state.is_connecting() && !c.socket.flushing() {
                c.progress = Instant::now();
            } else if c.progress.elapsed() > Duration::from_secs(30) {
                return false;
            }
            let events = c.socket.interest(if pending { READ | WRITE } else { READ });
            buffered |= events & READ != 0 && c.socket.buffered();
            set.push(watch(&c.socket, events));
            true
        });
        let boundary = set.len();
        writers.retain(|w| {
            if w.last.elapsed() > Duration::from_secs(60)
                || (w.socket.handshaking() && w.last.elapsed() > Duration::from_secs(30))
                || (w.state.is_closed() && !w.draining())
            {
                return false;
            }
            let events = w.socket.interest(if w.state.pending().is_empty() {
                READ
            } else {
                WRITE
            });
            buffered |= events == READ && (w.decoder.buffered() || w.socket.buffered());
            set.push(watch(&w.socket, events));
            true
        });
        let building = snapshot.as_ref().is_some_and(|s| !s.state.is_ready());
        // Retry a full FIFO even if the publisher stops after the last batch.
        let timeout = if building || buffered {
            0
        } else if retry_delivery {
            1
        } else {
            100
        };
        if !poll_ready(&mut poll, &mut set, timeout.min(worker_timeout))? {
            continue;
        }
        if !running() {
            break;
        }
        match topic.advance(now()) {
            Ok(()) | Err(hermes_core::Error::TimeReversed) => {}
            Err(e) => return Err(io::Error::other(format!("advance failed: {e:?}"))),
        }
        let mut reads = set[2..boundary].iter();
        clients.retain_mut(|c| {
            let Some(p) = reads.next() else { return false };
            match c.socket.ready(p.events, p.revents) {
                Ok(0) => true,
                Ok(WRITE) => {
                    let budget = limits.budget.min(SNAPSHOT_CHUNK);
                    // Finish the uncompressed generation reply before sending the shared image.
                    if let Some(sent) = c.socket.replica
                        && sent < welcome.len()
                    {
                        let written =
                            write_chunk(&mut c.socket, &welcome[sent..], budget, &mut c.progress);
                        return keep(written.map(|n| c.socket.replica = Some(sent + n)));
                    }
                    keep(c.write_encoded(topic, snapshot.as_ref(), budget, &mut workers.encoder))
                }
                Ok(READ) if c.state.is_connecting() => keep(c.read_request(topic, &mut snapshot)),
                Err(e) => keep::<()>(Err(e)),
                _ => false,
            }
        });
        let mut writes = set[boundary..].iter();
        writers.retain_mut(|w| {
            let Some(event) = writes.next() else {
                return false;
            };
            let bits = if event.events == READ && w.decoder.buffered() {
                // Exhaust previously accepted compressed input before another read.
                READ
            } else {
                match w.socket.ready(event.events, event.revents) {
                    Ok(bits) => bits,
                    Err(e) => return keep::<()>(Err(e)),
                }
            };
            if bits == 0 {
                return true;
            }
            bits & event.events != 0
                && (w.service(topic, limits.budget) || (w.state.is_closed() && w.socket.flushing()))
        });
        retry_delivery = workers.distribute(topic);
        worker_timeout = workers.pump();
        if let Some(image) = &snapshot {
            if image.state.check(topic).is_err() {
                discard_snapshot(&mut clients, &mut snapshot);
            } else if image.created.elapsed() >= Duration::from_secs(30)
                && !clients.iter().any(|c| c.state.joining())
            {
                snapshot = None;
            }
        }
        // An exceptional listener event must not cause an accept spin.
        for (listener, failed) in set[..2].iter().zip(&mut retry) {
            if listener.revents != 0 && listener.revents & READ == 0 {
                *failed = Some(Instant::now());
            }
        }
        if set[0].revents & READ != 0 {
            admit(&incoming, &mut retry[0], |socket| {
                if writers.len() < limits.publishers
                    && let Ok(w) =
                        Publisher::new(socket, limits.receive, limits.frame, &limits.transport)
                {
                    writers.push(w)
                }
            });
        }
        if set[1].revents & READ != 0 {
            admit(&outgoing, &mut retry[1], |socket| {
                if clients.len() + workers.active() < limits.subscribers
                    && let Ok(socket) = limits.transport.accept(socket)
                    && let Ok(c) = Subscriber::connecting(socket, frame_storage)
                {
                    clients.push(c);
                }
            });
        }
        if let Some(image) = &mut snapshot
            && !image.state.is_ready()
            && image
                .build(topic, &mut scratch, &mut workers.encoder)
                .is_err()
        {
            discard_snapshot(&mut clients, &mut snapshot);
        }
    }
    let stopped = Instant::now();
    drop(incoming);
    drop(outgoing);
    drop(clients);
    drop(snapshot);
    drain_replies(writers, set, poll, || stopped.elapsed())
}

// A failed poll never supplies usable readiness bits.
fn poll_ready(
    poll: &mut impl FnMut(&mut [Interest], i32) -> io::Result<()>,
    set: &mut [Interest],
    timeout: i32,
) -> io::Result<bool> {
    match poll(set, timeout) {
        Ok(()) => Ok(true),
        Err(e) => match e.kind() {
            io::ErrorKind::Interrupted => Ok(false),
            io::ErrorKind::OutOfMemory | io::ErrorKind::WouldBlock => {
                std::thread::sleep(Duration::from_millis(10));
                Ok(false)
            }
            _ => Err(e),
        },
    }
}

// Shutdown is terminal. Only the drain deadline applies, regardless of
// publisher age. No topic or listeners are needed to finish queued replies.
fn drain_replies(
    mut writers: Vec<Publisher>,
    mut set: Vec<Interest>,
    mut poll: impl FnMut(&mut [Interest], i32) -> io::Result<()>,
    elapsed: impl Fn() -> Duration,
) -> io::Result<()> {
    writers.retain(|w| w.draining() && !w.socket.handshaking());
    while !writers.is_empty() {
        if elapsed() >= Duration::from_secs(5) {
            return Err(io::ErrorKind::TimedOut.into());
        }
        set.clear();
        set.extend(writers.iter().map(|w| watch(&w.socket, WRITE)));
        if !poll_ready(&mut poll, &mut set, 100)? {
            continue;
        }
        if elapsed() >= Duration::from_secs(5) {
            return Err(io::ErrorKind::TimedOut.into());
        }
        let mut events = set.iter();
        writers.retain_mut(|w| {
            let Some(event) = events.next() else {
                return false;
            };
            match w.socket.ready(WRITE, event.revents) {
                Ok(0) => w.draining(),
                Ok(bits) if bits & WRITE != 0 => keep(w.flush_ack()) && w.draining(),
                Err(e) => keep::<()>(Err(e)),
                _ => false,
            }
        });
    }
    Ok(())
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
            transport: Transport::default(),
            generation: 1,
            workers: 1,
            queue: 64,
            slots: 3,
            arena: 6,
            frame: HEADER + 2,
            ring: HEADER + 2,
            delete_bytes: 6,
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
            ("--ring", "7"),
            ("--delete-bytes", "5"),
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

        #[cfg(feature = "zstd")]
        {
            let mut limits = Limits {
                arena: isize::MAX as usize / 4,
                ..Limits::tiny()
            };
            assert!(limits.validate().is_ok());
            limits.transport = limits.transport.zstd();
            assert!(limits.validate().is_err());
        }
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
        slow.write_all(&[0; 8]).unwrap();
        fast.write_all(&[0; 8]).unwrap();
        let limits = Limits {
            slots: 1,
            workers,
            arena: MAX_FRAME,
            ring: MAX_FRAME,
            publishers: 1,
            subscribers: 2,
            ..Limits::default()
        };
        let mut slots = [Slot::EMPTY];
        let mut ring = vec![0; limits.ring];
        let mut topic = Topic::new(
            &mut slots,
            std::alloc::System,
            limits.arena,
            &mut ring,
            now(),
        )
        .unwrap();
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
            // The slow peer stops reading. The fast peer must still get each acknowledged update.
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
    fn stop_after_poll_discards_ready_commands_even_if_signal_is_consumed() {
        let incoming = TcpListener::bind("127.0.0.1:0").unwrap();
        let outgoing = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut writer = TcpStream::connect(incoming.local_addr().unwrap()).unwrap();
        let mut slots = [Slot::EMPTY];
        let mut ring = [0; HEADER + 2];
        let mut topic = Topic::new(&mut slots, std::alloc::System, 2, &mut ring, now()).unwrap();
        topic.put(b"k", b"v", u64::MAX).unwrap();
        let delete = Frame::Delete { seq: 0, key: b"k" };
        writer
            .write_all(&delete.encode(&mut [0; HEADER]).unwrap().concat())
            .unwrap();

        let stop = std::cell::Cell::new(false);
        let mut polls = 0;
        serve_with_poll(
            incoming,
            outgoing,
            &mut topic,
            &Limits::tiny(),
            || !stop.replace(false),
            |set, _| {
                polls += 1;
                match polls {
                    1 => set[0].revents = READ,
                    2 => {
                        set[2].revents = READ;
                        stop.set(true);
                    }
                    _ => panic!("resumed polling after stop"),
                }
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(polls, 2);
        let mut sub = topic.subscribe();
        let mut bytes = [0; HEADER + 2];
        assert_eq!(topic.read(&mut sub, &mut bytes), Ok(bytes.len()));
        assert!(matches!(
            Frame::decode(&bytes),
            Ok(Some((Frame::Put(Entry { key: b"k", .. }), [])))
        ));
    }

    #[test]
    fn old_replies_get_the_full_drain_window_or_report_timeout() {
        for writable in [true, false] {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let mut socket = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
            let mut writer = Publisher::new(
                listener.accept().unwrap().0,
                2 * (HEADER + 1),
                HEADER + 1,
                &Transport::default(),
            )
            .unwrap();
            let mut slots = [Slot::EMPTY];
            let mut ring = [0; HEADER + 1];
            let mut topic = Topic::new(&mut slots, std::alloc::System, 1, &mut ring, 0).unwrap();
            for (buf, key) in writer
                .state
                .input()
                .chunks_mut(HEADER + 1)
                .zip([b"a", b"b"])
            {
                Frame::Put(Entry {
                    seq: 0,
                    key,
                    value: b"",
                    expires_at: 1,
                })
                .encode_into(buf)
                .unwrap();
            }
            writer.state.received(&mut topic, 2 * (HEADER + 1)).unwrap();
            writer.last -= Duration::from_secs(59);
            let seconds = std::cell::Cell::new(0);
            let result = drain_replies(
                vec![writer],
                Vec::with_capacity(1),
                |set, _| {
                    assert_eq!(set[0].events, WRITE);
                    seconds.set(seconds.get() + 1);
                    assert!(seconds.get() <= 5);
                    if writable && seconds.get() >= 2 {
                        set[0].revents = WRITE;
                    }
                    Ok(())
                },
                || Duration::from_secs(seconds.get()),
            );
            if writable {
                result.unwrap();
                let mut replies = Vec::new();
                socket.read_to_end(&mut replies).unwrap();
                assert_eq!(replies, [0, 1]);
            } else {
                assert_eq!(result.unwrap_err().kind(), io::ErrorKind::TimedOut);
                assert_eq!(seconds.get(), 5);
            }
        }
    }

    #[test]
    fn ready_spends_the_turn_budget_before_shutdown_drains_the_publish_reply() {
        let incoming = TcpListener::bind("127.0.0.1:0").unwrap();
        let outgoing = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut writer = TcpStream::connect(incoming.local_addr().unwrap()).unwrap();
        let mut reader = TcpStream::connect(outgoing.local_addr().unwrap()).unwrap();
        reader.write_all(&[0; 8]).unwrap();
        let mut slots = [Slot::EMPTY];
        let mut ring = [0; HEADER + 2];
        let mut topic = Topic::new(&mut slots, std::alloc::System, 2, &mut ring, now()).unwrap();
        let put = Frame::Put(Entry {
            seq: 0,
            key: b"",
            value: b"",
            expires_at: u64::MAX,
        });
        let command = put.encode(&mut [0; HEADER]).unwrap().concat();
        writer.write_all(&command[..HEADER - 1]).unwrap();
        let limits = Limits {
            budget: HEADER,
            ..Limits::tiny()
        };
        let stop = std::cell::Cell::new(false);
        let mut sent = false;
        let start = Instant::now();
        serve_with_poll(
            incoming,
            outgoing,
            &mut topic,
            &limits,
            || !stop.replace(false),
            |set, timeout| {
                assert!(start.elapsed() < Duration::from_secs(3));
                if set.len() == 2 {
                    set[0].revents = READ;
                    set[1].revents = READ;
                    return Ok(());
                }
                if set.len() == 4 && set[2].events == READ {
                    set[2].revents = READ;
                    return Ok(());
                }
                if !sent {
                    // Drain the partial command with Ready withheld, then
                    // release Ready and the last byte in the same turn.
                    unix::wait(&mut set[3..], 0)?;
                    if set[3].revents != 0 {
                        return Ok(());
                    }
                    writer.write_all(&command[HEADER - 1..])?;
                    sent = true;
                    unix::wait(&mut set[3..], 1000)?;
                    assert_eq!(set[3].revents, READ);
                    set[2].revents = WRITE;
                    return Ok(());
                }
                if set.len() > 1 && set.last().unwrap().events == WRITE {
                    stop.set(true);
                    return Ok(());
                }
                unix::wait(set, timeout)
            },
        )
        .unwrap();
        let mut replies = Vec::new();
        writer.read_to_end(&mut replies).unwrap();
        assert_eq!(replies, [0]);
        let mut bytes = Vec::new();
        reader.read_to_end(&mut bytes).unwrap();
        assert_eq!(
            Frame::decode(&bytes),
            Ok(Some((Frame::Ready { head: 0 }, &[][..])))
        );
    }

    #[test]
    fn failed_poll_never_dispatches_and_the_caller_keeps_acknowledged_data() {
        let incoming = TcpListener::bind("127.0.0.1:0").unwrap();
        let outgoing = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut writer = TcpStream::connect(incoming.local_addr().unwrap()).unwrap();
        writer
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let mut slots = [Slot::EMPTY];
        let mut history = [0; HEADER + 2];
        let mut topic = Topic::new(&mut slots, std::alloc::System, 2, &mut history, now()).unwrap();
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
                            publisher.revents = WRITE;
                            return Err(fault.into());
                        }
                    } else if flushing {
                        assert_eq!(faults.len(), 0);
                        publisher.revents = READ;
                        return Err(io::ErrorKind::InvalidInput.into());
                    }
                }
                unix::wait(set, timeout)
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
