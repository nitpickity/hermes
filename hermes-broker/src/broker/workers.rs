//! The writer hands off sockets only at the ring head. A worker's FIFO
//! orders those handoffs relative to subsequent immutable byte batches.
use super::*;
use std::collections::VecDeque;
use std::io::IoSlice;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::thread::{self, JoinHandle};

const MAX_SLICES: usize = 32;

type Batch = Arc<Vec<u8>>;
enum Message {
    Join(Socket),
    Data(Batch, Subscription),
}

#[derive(Default)]
struct State {
    // Includes sockets queued for handoff.
    active: AtomicUsize,
    // The writer sets this before sending data. Only the worker that
    // consumed that message can return the credit.
    busy: AtomicBool,
    // Stop sending until the worker has discarded the discontinuous stream.
    lost: AtomicBool,
}

struct Worker {
    returned: mpsc::Receiver<Subscriber>,
    // Sequence cursor after the last queued batch or skipped reference.
    cursor: Option<Subscription>,
    state: Arc<State>,
    capacity: usize,
    send: mpsc::SyncSender<Message>,
    runner: Runner,
}

enum Runner {
    Inline(Output, mpsc::Receiver<Message>),
    Thread(JoinHandle<()>),
}

pub(super) struct Workers {
    workers: Vec<Worker>,
    pool: Vec<Batch>,
    next: usize,
    pub(super) encoder: Encoder,
    chunk: usize,
}

pub(super) struct PoolLayout {
    pub(super) batches: usize,
    pub(super) bytes_per_batch: usize,
}

pub(super) fn pool_layout(limits: &Limits) -> io::Result<PoolLayout> {
    if limits.workers == 0 || limits.workers > limits.subscribers || limits.queue == 0 {
        return Err(invalid("invalid worker count or queue length"));
    }
    // Each worker can hold a history and one outstanding data message.
    // One further slot is always exclusively available to the writer.
    let batches = limits
        .queue
        .checked_add(1)
        .and_then(|n| n.checked_mul(limits.workers))
        .and_then(|n| n.checked_add(1))
        .ok_or_else(|| invalid("worker queue overflow"))?;
    Ok(PoolLayout {
        batches,
        bytes_per_batch: limits
            .transport
            .compression
            .bound(limits.budget.max(limits.frame))?,
    })
}

impl Workers {
    fn new(chunk: usize, encoder: Encoder) -> Self {
        Self {
            chunk,
            encoder,
            workers: Vec::new(),
            pool: Vec::new(),
            next: 0,
        }
    }

    pub(super) fn start(limits: &Limits) -> io::Result<Self> {
        let compression = limits.transport.compression;
        let mut group = Self::new(limits.budget.max(limits.frame), compression.encoder()?);
        let layout = pool_layout(limits)?;
        group.pool.try_reserve_exact(layout.batches)?;
        for _ in 0..layout.batches {
            let mut bytes = Vec::new();
            bytes.try_reserve_exact(layout.bytes_per_batch)?;
            group.pool.push(Arc::new(bytes));
        }
        group.workers.try_reserve_exact(limits.workers)?;
        for i in 0..limits.workers {
            let capacity = limits.subscribers / limits.workers
                + usize::from(i < limits.subscribers % limits.workers);
            let (mut output, returned) = Output::new(
                capacity,
                limits.queue,
                limits.budget,
                compression.bound(limits.frame)?,
            )?;
            let state = Arc::new(State::default());
            let (send, recv) = mpsc::sync_channel(limits.queue);
            let runner = if limits.workers == 1 {
                Runner::Inline(output, recv)
            } else {
                let shared = state.clone();
                Runner::Thread(thread::Builder::new().spawn(move || output.run(recv, &shared))?)
            };
            group.workers.push(Worker {
                returned,
                cursor: None,
                state,
                capacity,
                send,
                runner,
            });
        }
        Ok(group)
    }

    // Returning sockets keep their admission slot until the writer takes
    // ownership, including while they are queued for the writer.
    pub(super) fn reclaim(&self, clients: &mut Vec<Subscriber>) {
        for w in &self.workers {
            while let Ok(client) = w.returned.try_recv() {
                clients.push(client);
                w.state.active.fetch_sub(1, Ordering::AcqRel);
            }
        }
    }

    pub(super) fn active(&self) -> usize {
        self.workers
            .iter()
            .map(|w| w.state.active.load(Ordering::Acquire))
            .sum()
    }

    pub(super) fn handoff(
        &mut self,
        clients: &mut Vec<Subscriber>,
        topic: &Topic<'_, impl core::alloc::Allocator + Copy>,
    ) {
        let mut i = 0;
        'handoff: while i < clients.len() {
            let Some(reader) = clients[i].state.continuation() else {
                i += 1;
                continue;
            };
            if topic.has_pending(&reader) != Ok(false) {
                i += 1;
                continue;
            }
            // A full handoff queue leaves this socket on the writer until the
            // next time it catches up. No change of owner mid-batch.
            let mut client = clients.swap_remove(i);

            for _ in 0..self.workers.len() {
                let index = self.next;
                self.next = (self.next + 1) % self.workers.len();
                let worker = &mut self.workers[index];
                if worker.state.lost.load(Ordering::Acquire)
                    || worker.cursor.is_some_and(|position| position != reader)
                    || worker.state.active.load(Ordering::Acquire) >= worker.capacity
                {
                    continue;
                }
                worker.state.active.fetch_add(1, Ordering::AcqRel);
                match worker.send.try_send(Message::Join(client.socket)) {
                    Ok(()) => {
                        worker.cursor = Some(reader);
                        continue 'handoff;
                    }
                    Err(e) => {
                        worker.state.active.fetch_sub(1, Ordering::AcqRel);
                        let msg = match e {
                            mpsc::TrySendError::Full(m) | mpsc::TrySendError::Disconnected(m) => m,
                        };
                        if let Message::Join(socket) = msg {
                            client.socket = socket
                        } else {
                            return;
                        }
                    }
                }
            }
            clients.push(client);
            break;
        }
    }

    // The writer schedules an inline worker without waiting on its inbox.
    // The returned delay bounds the next poll when a socket needs more work.
    pub(super) fn pump(&mut self) -> i32 {
        if let [worker] = self.workers.as_mut_slice()
            && let Runner::Inline(output, recv) = &mut worker.runner
        {
            return output
                .turn(recv, &worker.state, Duration::ZERO)
                .map_or(100, |delay| delay.as_millis() as i32);
        }
        100
    }

    pub(super) fn distribute(
        &mut self,
        topic: &Topic<'_, impl core::alloc::Allocator + Copy>,
    ) -> bool {
        // Keep a busy worker's cursor in place. Stage one batch for all
        // available workers at the same position.
        for i in 0..self.workers.len() {
            let worker = &mut self.workers[i];
            let Some(start) = worker.cursor else { continue };
            if worker.state.active.load(Ordering::Acquire) == 0 {
                worker.cursor = None;
                continue;
            }
            match topic.has_pending(&start) {
                Err(_) => {
                    worker.invalidate();
                    continue;
                }
                Ok(pending) if !pending || worker.state.busy.load(Ordering::Acquire) => {
                    continue;
                }
                Ok(_) => {}
            }
            let mut end = start;
            let Some(batch) = stage(
                &mut self.pool,
                topic,
                &mut end,
                &mut self.encoder,
                self.chunk,
            ) else {
                worker.invalidate();
                continue;
            };
            for worker in &mut self.workers[i..] {
                if worker.cursor != Some(start) || worker.state.busy.load(Ordering::Acquire) {
                    continue;
                }
                if batch.is_empty() {
                    // Only superseded references were examined.
                    worker.cursor = Some(end);
                    continue;
                }
                worker.state.busy.store(true, Ordering::Release);
                match worker.send.try_send(Message::Data(batch.clone(), end)) {
                    Ok(()) => worker.cursor = Some(end),
                    Err(mpsc::TrySendError::Full(_)) => {
                        worker.state.busy.store(false, Ordering::Release)
                    }
                    Err(mpsc::TrySendError::Disconnected(_)) => worker.invalidate(),
                }
            }
        }
        self.workers
            .iter()
            .any(|w| w.cursor.is_some_and(|r| topic.has_pending(&r) == Ok(true)))
    }
}

impl Worker {
    fn invalidate(&mut self) {
        self.cursor = None;
        self.state.lost.store(true, Ordering::Release);
    }
}

#[cfg(all(test, feature = "zstd"))]
thread_local! {
    static STAGED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn stage<'a>(
    pool: &'a mut [Batch],
    topic: &Topic<'_, impl core::alloc::Allocator + Copy>,
    reader: &mut Subscription,
    encoder: &mut Encoder,
    chunk: usize,
) -> Option<&'a Batch> {
    let batch = pool.iter_mut().find(|b| Arc::strong_count(b) == 1)?;
    let buf = Arc::get_mut(batch)?;
    // Encode once for workers at the same sequence. Publish only complete
    // frames. A short write is resumed from this immutable batch.
    buf.resize(buf.capacity(), 0);
    let mut used = 0;
    for _ in 0..SCAN_STEPS {
        match topic.read(reader, buf.get_mut(used..chunk)?) {
            Ok(0) => break,
            Ok(n) => used += n,
            Err(TopicError::FrameTooLarge) if used != 0 => break,
            Err(_) => return None,
        }
    }
    if used != 0 {
        #[cfg(all(test, feature = "zstd"))]
        STAGED.set(STAGED.get() + 1);
        used = encoder.encode_in_place(buf, used).ok()?;
    }
    buf.truncate(used);
    Some(batch)
}

impl Drop for Workers {
    fn drop(&mut self) {
        for w in self.workers.drain(..) {
            drop(w.send);
            if let Runner::Thread(thread) = w.runner
                && thread.join().is_err()
            {
                let _ = writeln!(io::stderr(), "outbound worker failed");
            }
        }
    }
}

struct Peer {
    socket: Socket,
    batch: u128,
    offset: usize,
    progress: Instant,
}

impl Peer {
    // Combine queued batches without copying. A short write may stop anywhere,
    // including inside the first or last frame of a wrapped ring.
    fn write(
        &mut self,
        history: &VecDeque<(Batch, Subscription)>,
        start: u128,
        budget: usize,
    ) -> io::Result<()> {
        // send_ready retains only peers at or after start. Each join starts
        // at end and writes stop there, so the distance fits history.len().
        let index = (self.batch - start) as usize;
        let mut slices = [IoSlice::new(&[]); MAX_SLICES];
        let mut used = 0;
        let mut left = budget;
        for (data, _) in history.iter().skip(index).take(slices.len()) {
            let offset = if used == 0 { self.offset } else { 0 };
            let rest = data.get(offset..).ok_or(io::ErrorKind::InvalidData)?;
            let n = left.min(rest.len());
            slices[used] = IoSlice::new(&rest[..n]);
            used += 1;
            left -= n;
            if left == 0 {
                break;
            }
        }
        let mut n = if used == 1 {
            self.socket.write(&slices[0])?
        } else {
            self.socket.write_vectored(&slices[..used])?
        };
        if n == 0 {
            return Err(io::ErrorKind::WriteZero.into());
        }
        // The socket accepted a prefix of exactly these slices. The first
        // offset was checked above and all subsequent batches start at zero.
        for (data, _) in history.iter().skip(index) {
            let available = data.len() - self.offset;
            if n < available {
                self.offset += n;
                break;
            }
            n -= available;
            self.offset = 0;
            self.batch += 1;
            if n == 0 {
                break;
            }
        }
        Ok(())
    }
}

impl Peer {
    // The writer resumes at the end of this batch after sending its suffix.
    // Preserve the last progress time so handoff cannot reset a stall timeout.
    fn resume(self, batch: &[u8], end: Subscription, frame: usize) -> io::Result<Subscriber> {
        let rest = batch.get(self.offset..).ok_or(io::ErrorKind::InvalidData)?;
        let mut bytes = buffer(frame.max(rest.len()))?;
        bytes[..rest.len()].copy_from_slice(rest);
        Ok(Subscriber {
            socket: self.socket,
            progress: self.progress,
            state: hermes_core::broker::Subscriber::resume(bytes, end, rest.len())
                .map_err(protocol)?,
        })
    }
}

struct Output {
    delivering: bool,
    return_to: mpsc::SyncSender<Subscriber>,
    peers: Vec<Peer>,
    set: Vec<Interest>,
    history: VecDeque<(Batch, Subscription)>,
    // At most u64::MAX published frames, each shorter than 2^34 bytes.
    end: u128,
    depth: usize,
    budget: usize,
    frame: usize,
}

impl Output {
    fn new(
        capacity: usize,
        depth: usize,
        budget: usize,
        frame: usize,
    ) -> io::Result<(Self, mpsc::Receiver<Subscriber>)> {
        let mut peers = Vec::new();
        let mut set = Vec::new();
        let mut history = VecDeque::new();
        peers.try_reserve_exact(capacity)?;
        set.try_reserve_exact(capacity)?;
        history.try_reserve_exact(depth)?;
        let (return_to, returned) = mpsc::sync_channel(capacity);
        Ok((
            Self {
                delivering: false,
                return_to,
                peers,
                set,
                history,
                end: 0,
                depth,
                budget,
                frame,
            },
            returned,
        ))
    }
    fn receive(&mut self, msg: Message, state: &State) {
        match msg {
            Message::Join(socket) => self.peers.push(Peer {
                socket,
                batch: self.end,
                offset: 0,
                progress: Instant::now(),
            }),
            Message::Data(bytes, end) => {
                self.delivering = true;
                if self.history.len() == self.depth {
                    let start = self.end - self.history.len() as u128;
                    if let Some((old, cursor)) = self.history.pop_front() {
                        for peer in self.peers.extract_if(.., |p| p.batch == start) {
                            if !peer
                                .resume(&old, cursor, self.frame)
                                .is_ok_and(|c| self.return_to.try_send(c).is_ok())
                            {
                                state.active.fetch_sub(1, Ordering::AcqRel);
                            }
                        }
                    }
                }
                self.history.push_back((bytes, end));
                self.end += 1;
            }
        }
    }

    fn run(&mut self, recv: mpsc::Receiver<Message>, state: &State) {
        let mut timeout = Duration::from_millis(100);
        while let Some(next) = self.turn(&recv, state, timeout) {
            timeout = next;
        }
    }

    fn turn(
        &mut self,
        recv: &mpsc::Receiver<Message>,
        state: &State,
        timeout: Duration,
    ) -> Option<Duration> {
        if state.lost.load(Ordering::Acquire) {
            // The writer cannot enqueue more until this flag clears.
            // The writer cannot continue this group's stream from its cursor.
            // Close the group before accepting new handoffs.
            // Returned peers still own their slots until writer reclamation.
            let mut closed = self.peers.len();
            self.peers.clear();
            self.history.clear();
            self.delivering = false;
            while let Ok(message) = recv.try_recv() {
                closed += usize::from(matches!(message, Message::Join(_)));
            }
            state.active.fetch_sub(closed, Ordering::AcqRel);
            state.busy.store(false, Ordering::Release);
            state.lost.store(false, Ordering::Release);
        }
        match recv.recv_timeout(timeout) {
            Ok(msg) => {
                self.receive(msg, state);
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => return None,
            Err(mpsc::RecvTimeoutError::Timeout) => {}
        }
        for _ in 1..self.depth {
            let Ok(msg) = recv.try_recv() else { break };

            self.receive(msg, state);
        }
        let before = self.peers.len();
        let delay = self.send_ready();
        state
            .active
            .fetch_sub(before - self.peers.len(), Ordering::AcqRel);
        // Do not rotate history past every socket under backpressure.
        // One caught-up peer suffices, so a slow peer cannot hold up others.
        if self.delivering
            && (self.peers.is_empty() || self.peers.iter().any(|p| p.batch == self.end))
        {
            self.delivering = false;
            state.busy.store(false, Ordering::Release);
        }
        Some(delay)
    }

    fn send_ready(&mut self) -> Duration {
        let idle = Duration::from_millis(100);
        let retry = Duration::from_millis(1);
        let start = self.end - self.history.len() as u128;
        self.peers.retain(|p| p.batch >= start);
        self.set.clear();
        let now = Instant::now();
        for p in &mut self.peers {
            let events = if p.batch == self.end && !p.socket.flushing() {
                p.progress = now;
                READ
            } else {
                READ | WRITE
            };
            self.set.push(watch(&p.socket, p.socket.interest(events)));
        }
        if self.set.is_empty() {
            self.history.clear();
            return idle;
        }
        if let Err(e) = unix::wait(&mut self.set, 0) {
            if matches!(
                e.kind(),
                io::ErrorKind::Interrupted | io::ErrorKind::WouldBlock | io::ErrorKind::OutOfMemory
            ) {
                return retry;
            }
            // A permanent poll failure affects just this worker's sockets.
            self.peers.clear();
            self.history.clear();
            return idle;
        }
        let mut ready = self.set.iter();
        let mut min = self.end;
        let mut progress = false;
        let mut flushing = false;
        self.peers.retain_mut(|p| {
            let Some(event) = ready.next() else {
                return false;
            };
            if now.duration_since(p.progress) >= Duration::from_secs(30) {
                return false;
            }
            let was_flushing = p.socket.flushing();
            let ready = match p.socket.ready(event.events, event.revents) {
                Ok(bits) => bits,
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                    ) =>
                {
                    0
                }
                Err(_) => return false,
            };
            if was_flushing && !p.socket.flushing() {
                p.progress = now;
                progress = true;
            }
            if ready & !WRITE != 0 {
                return false;
            }
            if p.batch != self.end && ready == WRITE {
                match p.write(&self.history, start, self.budget) {
                    Ok(()) => {
                        p.progress = now;
                        progress = true;
                    }
                    Err(e)
                        if matches!(
                            e.kind(),
                            io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                        ) => {}
                    Err(_) => return false,
                }
            }
            flushing |= p.socket.flushing();
            min = min.min(p.batch);
            true
        });
        // min is in [start, end], including when the last peer disconnected.
        self.history.drain(..(min - start) as usize);
        if min == self.end && !flushing {
            idle
        } else if progress {
            Duration::ZERO
        } else {
            retry
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    impl Subscriber {
        pub(super) fn live(
            socket: Socket,
            topic: &Topic<'_, impl core::alloc::Allocator + Copy>,
        ) -> Self {
            let mut image = SharedSnapshot::new(topic).unwrap();
            while !image.state.is_ready() {
                image.step(topic).unwrap();
            }
            let mut client = Self::new(socket, HEADER + 2).unwrap();
            let data = image.state.image(&image.bytes).unwrap();
            let Action::Send(output) = client.state.poll(topic, Some(data)).unwrap() else {
                panic!("expected initial snapshot")
            };
            let n = output.bytes().len();
            output.written(n).unwrap();
            client
        }
    }

    fn pair() -> (Socket, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let receiver = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        receiver
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let (sender, _) = listener.accept().unwrap();
        (Transport::default().accept(sender).unwrap(), receiver)
    }

    #[test]
    fn handoff_at_each_byte_drains_the_exact_suffix_before_catch_up() {
        let frame = HEADER + 8;
        let mut slots = [Slot::EMPTY; 2];
        let mut history = [0; 512];
        let mut topic = Topic::new(&mut slots, std::alloc::System, 32, &mut history, 0).unwrap();
        let mut cursor = topic.subscribe();
        topic.read(&mut cursor, &mut [0; HEADER]).unwrap();
        topic.put(b"k", b"payload", 9).unwrap();
        let mut first = vec![0; frame];
        let n = topic.read(&mut cursor, &mut first).unwrap();
        first.truncate(n);
        let mut end = cursor;
        topic.delete(b"k").unwrap();
        let mut next = vec![0; frame];
        let n = topic.read(&mut end, &mut next).unwrap();
        next.truncate(n);
        let modes = [
            Compression::Off,
            #[cfg(feature = "zstd")]
            Compression::Zstd,
        ];
        for mode in modes {
            let mut encoder = mode.encoder().unwrap();
            let first = encoder.encode(&first).unwrap().to_vec();
            let next = encoder.encode(&next).unwrap().to_vec();
            let expected = [&first[..], &next].concat();
            for tls in [false, true] {
                if tls && !cfg!(feature = "tls") {
                    continue;
                }
                for offset in 0..=first.len() {
                    let (socket, receiver) = pair();
                    let (mut socket, mut receiver): (Socket, Box<dyn Read>) = {
                        #[cfg(feature = "tls")]
                        if tls {
                            let (s, r) = socket.test_pair(receiver);
                            (s, Box::new(r))
                        } else {
                            (socket, Box::new(receiver))
                        }
                        #[cfg(not(feature = "tls"))]
                        {
                            (socket, Box::new(receiver))
                        }
                    };
                    socket.write_all(&first[..offset]).unwrap();
                    assert_eq!(socket.flushing(), tls && offset != 0);
                    let progress = Instant::now();
                    let peer = Peer {
                        socket,
                        batch: 0,
                        offset,
                        progress,
                    };
                    let mut reader = peer
                        .resume(&first, cursor, mode.bound(frame).unwrap())
                        .unwrap();
                    assert_eq!(reader.progress, progress);
                    for i in offset..expected.len() {
                        if i < first.len() {
                            assert!(reader.state.continuation().is_none());
                        }
                        if i == first.len() {
                            assert!(reader.state.continuation() == Some(cursor));
                        }
                        while reader.socket.flushing() {
                            reader.socket.ready(WRITE, WRITE).unwrap();
                        }
                        reader.write_encoded(&topic, None, 1, &mut encoder).unwrap();
                    }
                    assert!(reader.state.continuation() == Some(end));
                    while reader.socket.flushing() {
                        reader.socket.ready(WRITE, WRITE).unwrap();
                    }
                    let mut received = vec![0; expected.len()];
                    receiver.read_exact(&mut received).unwrap();
                    assert_eq!(received, expected, "offset {offset} TLS {tls} {mode:?}");
                }
            }
        }
    }

    #[test]
    fn repeated_evictions_leave_an_aligned_peer_live() {
        let frame = HEADER + 2;
        let mut slots = [Slot::EMPTY];
        let mut history = [0; 512];
        let mut topic = Topic::new(&mut slots, std::alloc::System, 2, &mut history, 0).unwrap();
        let mut cursor = topic.subscribe();
        topic.read(&mut cursor, &mut [0; HEADER]).unwrap();
        let (mut output, returned) = Output::new(2, 1, frame, frame).unwrap();
        let state = State::default();
        state.active.store(2, Ordering::Release);
        let (fast, mut healthy) = pair();
        let (slow, mut lagging) = pair();
        output.receive(Message::Join(fast), &state);
        output.receive(Message::Join(slow), &state);
        let mut expected = Vec::new();
        for round in 0..8 {
            for i in 0..2 {
                topic.put(b"k", &[2 * round + i], 10).unwrap();
                let mut bytes = vec![0; frame];
                assert_eq!(topic.read(&mut cursor, &mut bytes).unwrap(), frame);
                expected.extend_from_slice(&bytes);
                output.receive(Message::Data(Arc::new(bytes), cursor), &state);
                let start = output.end - 1;
                // The fast socket drains the new batch each turn. The slow
                // one always falls behind inside the first frame of a pair.
                output.peers[0]
                    .write(&output.history, start, frame)
                    .unwrap();
                if i == 0 {
                    output.peers[1]
                        .write(&output.history, start, round as usize + 1)
                        .unwrap();
                }
            }
            assert_eq!(output.peers.len(), 1);
            let mut reader = returned.try_recv().unwrap();
            assert!(reader.state.continuation().is_none());
            while reader.state.has_pending(&topic, None).unwrap() {
                reader.write_resumable(&topic, None, 3).unwrap();
            }
            assert!(reader.state.continuation() == Some(cursor));
            output.receive(Message::Join(reader.socket), &state);
        }
        drop(output);
        for socket in [&mut healthy, &mut lagging] {
            let mut received = Vec::new();
            socket.read_to_end(&mut received).unwrap();
            assert_eq!(received, expected);
        }
    }

    #[cfg(feature = "zstd")]
    #[test]
    fn aligned_workers_compress_once_per_live_batch() {
        for count in [1, 4, 16] {
            let mut slots = [Slot::EMPTY];
            let mut history = [0; 512];
            let mut topic = Topic::new(&mut slots, std::alloc::System, 2, &mut history, 0).unwrap();
            let mut cursor = topic.subscribe();
            topic.read(&mut cursor, &mut [0; HEADER]).unwrap();
            let mut group = Workers::new(HEADER + 2, Compression::Zstd.encoder().unwrap());
            let bound = Compression::Zstd.bound(HEADER + 2).unwrap();
            for _ in 0..count {
                let (send, recv) = mpsc::sync_channel(1);
                let (output, returned) = Output::new(1, 1, 1, bound).unwrap();
                let state = Arc::new(State::default());
                state.active.store(1, Ordering::Release);
                group.workers.push(Worker {
                    returned,
                    cursor: Some(cursor),
                    state,
                    capacity: 1,
                    send,
                    runner: Runner::Inline(output, recv),
                });
                group.pool.push(Arc::new(Vec::with_capacity(bound)));
            }
            topic.put(b"k", b"v", 9).unwrap();
            STAGED.set(0);
            assert!(!group.distribute(&topic));
            assert_eq!(STAGED.get(), 1);
            assert_eq!(Arc::strong_count(&group.pool[0]), count + 1);
            eprintln!("{count} aligned workers, {} compression call", STAGED.get());
        }
    }

    #[test]
    fn short_writes_and_join_between_chunks() {
        let (mut output, _) = Output::new(2, 4, 4, HEADER + 2).unwrap();
        let state = State::default();
        let mut slots = [Slot::EMPTY];
        let mut ring = [0; HEADER];
        let topic = Topic::new(&mut slots, std::alloc::System, 0, &mut ring, 0).unwrap();
        let mut end = topic.subscribe();
        topic.read(&mut end, &mut [0; HEADER]).unwrap();
        let (a, mut first) = pair();
        let (b, mut second) = pair();
        output.receive(Message::Join(a), &state);
        output.receive(Message::Data(Arc::new(b"abc".to_vec()), end), &state);
        output.receive(Message::Join(b), &state);
        output.receive(Message::Data(Arc::new(b"defghi".to_vec()), end), &state);
        output.receive(Message::Data(Arc::new(b"j".to_vec()), end), &state);
        for _ in 0..3 {
            output.send_ready();
        }
        let mut buf = [0; 10];
        first.read_exact(&mut buf).unwrap();
        assert_eq!(&buf, b"abcdefghij");
        second.read_exact(&mut buf[..7]).unwrap();
        assert_eq!(&buf[..7], b"defghij");
        assert!(output.history.is_empty());
    }

    #[test]
    fn queue_overrun_resumes_mid_frame_from_history_without_another_snapshot() {
        let (mut output, recv) = Output::new(2, 1, 5, HEADER + 2).unwrap();
        let state = State::default();
        state.active.store(2, Ordering::Release);
        let (slow, mut client) = pair();
        let (fast, mut healthy) = pair();
        let mut slots = [Slot::EMPTY];
        let mut ring = [0; 2 * (HEADER + 2)];
        let mut topic = Topic::new(&mut slots, std::alloc::System, 2, &mut ring, 0).unwrap();
        let mut cursor = topic.subscribe();
        topic.read(&mut cursor, &mut [0; HEADER]).unwrap();
        let mut pool = [Arc::new(Vec::with_capacity(HEADER + 2))];
        output.receive(Message::Join(slow), &state);
        topic.put(b"k", b"v", 9).unwrap();
        let first = stage(
            &mut pool,
            &topic,
            &mut cursor,
            &mut Encoder::default(),
            HEADER + 2,
        )
        .unwrap()
        .clone();
        output.receive(Message::Data(first.clone(), cursor), &state);
        output.send_ready();
        assert_eq!(output.peers[0].offset, 5);
        output.receive(Message::Join(fast), &state);
        topic.delete(b"k").unwrap();
        let mut bytes = vec![0; HEADER + 2];
        let n = topic.read(&mut cursor, &mut bytes).unwrap();
        bytes.truncate(n);
        let second = Arc::new(bytes);
        output.receive(Message::Data(second.clone(), cursor), &state);
        assert_eq!(output.peers.len(), 1);
        for _ in 0..20 {
            output.send_ready();
        }
        // Losing the worker cannot release the returned socket's admission slot.
        let (_tx, rx) = mpsc::sync_channel(1);
        state.lost.store(true, Ordering::Release);
        output.turn(&rx, &state, Duration::ZERO).unwrap();
        assert_eq!(state.active.load(Ordering::Acquire), 1);
        let mut lagging = recv.try_recv().unwrap();
        for _ in 0..20 {
            if lagging.state.has_pending(&topic, None).unwrap() {
                lagging.write_resumable(&topic, None, 5).unwrap();
            }
        }
        assert!(lagging.state.continuation() == Some(cursor));
        let expected = [first.as_slice(), second.as_slice()].concat();
        let mut actual = vec![0; expected.len()];
        client.read_exact(&mut actual).unwrap();
        assert_eq!(actual, expected);
        healthy.read_exact(&mut actual[..second.len()]).unwrap();
        assert_eq!(&actual[..second.len()], second.as_slice());
    }

    #[test]
    fn default_worker_runs_inline_and_multiple_workers_get_threads() {
        assert_eq!(Limits::default().workers, 1);
        let single = Workers::start(&Limits::test_workers(1)).unwrap();
        assert!(matches!(
            single.workers.as_slice(),
            [Worker {
                runner: Runner::Inline(..),
                ..
            }]
        ));
        let multiple = Workers::start(&Limits::test_workers(2)).unwrap();
        assert_eq!(multiple.workers.len(), 2);
        assert!(
            multiple
                .workers
                .iter()
                .all(|w| matches!(w.runner, Runner::Thread(_)))
        );
    }

    #[test]
    fn workers_share_one_batch_even_across_a_ring_wrap() {
        let mut slots = [Slot::EMPTY];
        let mut ring = [0; HEADER + 5];
        let mut topic = Topic::new(&mut slots, std::alloc::System, 2, &mut ring, 0).unwrap();
        topic.put(b"k", b"a", 9).unwrap();
        let mut join = topic.subscribe();
        while !join.is_ready() {
            topic.read(&mut join, &mut [0; HEADER + 2]).unwrap();
        }
        let mut workers = Workers::new(HEADER + 2, Encoder::default());

        workers.pool.push(Arc::new(Vec::with_capacity(HEADER + 2)));
        let mut inboxes = Vec::new();
        for _ in 0..2 {
            let state = Arc::new(State::default());
            state.active.store(1, Ordering::Release);
            let (send, recv) = mpsc::sync_channel(1);
            inboxes.push(recv);
            workers.workers.push(Worker {
                returned: mpsc::sync_channel(1).1,
                cursor: Some(join),
                state,
                capacity: 1,
                send,
                runner: Runner::Thread(thread::spawn(|| {})),
            });
        }
        topic.put(b"k", b"b", 9).unwrap();
        workers.distribute(&topic);
        let batches: Vec<_> = inboxes
            .iter()
            .map(|inbox| {
                let Message::Data(batch, _) = inbox.try_recv().unwrap() else {
                    panic!("expected data")
                };
                batch
            })
            .collect();
        assert!(Arc::ptr_eq(&batches[0], &batches[1]));
        assert!(
            matches!(Frame::decode(&batches[0]).unwrap(),Some((Frame::Put(e),[])) if e.seq==2 && e.value==b"b")
        );
        drop(batches);
        for w in &workers.workers {
            w.state.busy.store(false, Ordering::Release);
        }
        topic.delete(b"k").unwrap();
        workers.distribute(&topic);
        for inbox in inboxes {
            let Message::Data(batch, _) = inbox.try_recv().unwrap() else {
                panic!("expected data")
            };
            assert_eq!(
                Frame::decode(&batch).unwrap(),
                Some((Frame::Delete { seq: 3, key: b"k" }, &[][..]))
            );
        }
    }

    #[test]
    fn full_fifo_and_busy_worker_resume_in_order_without_another_publish() {
        let mut slots = [Slot::EMPTY];
        let mut ring = [0; 2 * (HEADER + 2)];
        let mut topic = Topic::new(&mut slots, std::alloc::System, 2, &mut ring, 0).unwrap();
        let mut join = topic.subscribe();
        topic.read(&mut join, &mut [0; HEADER]).unwrap();
        let mut workers = Workers::new(HEADER + 2, Encoder::default());
        for _ in 0..3 {
            workers.pool.push(Arc::new(Vec::with_capacity(HEADER + 2)));
        }
        let mut inboxes = Vec::new();
        for _ in 0..2 {
            let state = Arc::new(State::default());
            state.active.store(1, Ordering::Release);
            let (send, recv) = mpsc::sync_channel(1);
            inboxes.push(recv);
            workers.workers.push(Worker {
                returned: mpsc::sync_channel(1).1,
                cursor: Some(join),
                state,
                capacity: 2,
                send,
                runner: Runner::Thread(thread::spawn(|| {})),
            });
        }
        let (socket, _client) = pair();
        workers.workers[0]
            .send
            .try_send(Message::Join(socket))
            .unwrap();
        let read = |index: usize, seq: u64| {
            let Message::Data(batch, _) = inboxes[index].try_recv().unwrap() else {
                panic!("expected data")
            };
            assert!(
                matches!(Frame::decode(&batch).unwrap(),Some((Frame::Put(e),[])) if e.seq==seq)
            );
        };
        topic.put(b"k", b"a", 9).unwrap();
        assert!(workers.distribute(&topic));
        assert!(matches!(inboxes[0].try_recv(), Ok(Message::Join(_))));
        read(1, 1);
        workers.workers[1]
            .state
            .busy
            .store(false, Ordering::Release);
        topic.put(b"k", b"b", 9).unwrap();
        assert!(!workers.distribute(&topic));
        read(1, 2);
        // The slow worker coalesces both writes into the newer value.
        // The late socket still joins only at the current head.
        let (socket, _client) = pair();
        let mut clients = vec![Subscriber::live(socket, &topic)];
        workers.handoff(&mut clients, &topic);
        assert!(clients.is_empty());
        assert!(matches!(inboxes[1].try_recv(), Ok(Message::Join(_))));
        read(0, 2);
        assert!(!workers.distribute(&topic));
        assert!(inboxes.iter().all(|rx| rx.try_recv().is_err()));
        assert!(
            workers
                .workers
                .iter()
                .all(|w| !w.state.lost.load(Ordering::Acquire))
        );
    }

    #[test]
    fn bounded_handoff_delivery_and_lag_schedules() {
        #[derive(Clone, Copy, Debug)]
        enum Action {
            Publish,
            Distribute,
            Pump,
            Reclaim,
        }
        let actions = [
            Action::Publish,
            Action::Distribute,
            Action::Pump,
            Action::Reclaim,
        ];
        // One frame of retention, one FIFO slot and a write budget smaller
        // than a frame force loss while a peer or a message is in flight.
        let limits = Limits {
            queue: 1,
            subscribers: 1,
            ..Limits::tiny()
        };
        for mut code in 0..actions.len().pow(5) {
            let trace: [_; 5] = std::array::from_fn(|_| {
                let action = actions[code % actions.len()];
                code /= actions.len();
                action
            });
            let mut slots = [Slot::EMPTY];
            let mut history = [0; HEADER + 2];
            let mut topic = Topic::new(&mut slots, std::alloc::System, 2, &mut history, 0).unwrap();
            let (socket, mut reader) = pair();
            let mut clients = vec![Subscriber::live(socket, &topic)];
            let mut workers = Workers::start(&limits).unwrap();
            workers.handoff(&mut clients, &topic);
            assert!(clients.is_empty());
            let mut published = 0u64;
            for action in trace {
                match action {
                    Action::Publish => {
                        published += 1;
                        topic.put(b"k", &[published as u8], 9).unwrap();
                    }
                    Action::Distribute => {
                        workers.distribute(&topic);
                    }
                    Action::Pump => {
                        workers.pump();
                    }
                    Action::Reclaim => workers.reclaim(&mut clients),
                }
                assert!(workers.active() + clients.len() <= 1, "{trace:?}");
            }

            // Finish outstanding work without any more publications.
            let started = Instant::now();
            loop {
                let retry = workers.distribute(&topic);
                workers.pump();
                workers.reclaim(&mut clients);
                assert!(workers.active() + clients.len() <= 1, "{trace:?}");
                let state = &workers.workers[0].state;
                if !retry
                    && !state.busy.load(Ordering::Acquire)
                    && !state.lost.load(Ordering::Acquire)
                {
                    break;
                }
                assert!(started.elapsed() < Duration::from_secs(2), "{trace:?}");
            }
            if let Some(c) = clients.first_mut() {
                while let Ok(true) = c.state.has_pending(&topic, None) {
                    c.write_resumable(&topic, None, limits.budget).unwrap();
                }
            }
            let lost = workers.active() == 0
                && clients
                    .first()
                    .is_none_or(|c| c.state.has_pending(&topic, None).is_err());
            drop(workers);
            drop(clients);
            let mut bytes = Vec::new();
            reader.read_to_end(&mut bytes).unwrap();
            let mut input = bytes.as_slice();
            let mut delivered = 0;
            while let Some((frame, rest)) = Frame::decode(input).unwrap() {
                input = rest;
                let Frame::Put(e) = frame else { panic!() };
                assert!(e.seq > delivered);
                delivered = e.seq;
                assert_eq!(
                    frame,
                    Frame::Put(hermes_core::Entry {
                        seq: delivered,
                        key: b"k",
                        value: &[delivered as u8],
                        expires_at: 9,
                    }),
                    "{trace:?}"
                );
            }
            assert!(delivered <= published);
            if !lost {
                assert!(input.is_empty(), "{trace:?}");
                assert_eq!(delivered, published, "{trace:?}");
            }
        }
    }

    #[test]
    fn ring_overrun_closes_the_gap_and_admits_a_fresh_reader() {
        let state = Arc::new(State::default());
        let (send, recv) = mpsc::sync_channel(2);
        let (old, mut old_client) = pair();
        state.active.store(1, Ordering::Release);
        send.try_send(Message::Join(old)).unwrap();
        state.busy.store(true, Ordering::Release);
        // Suspend the worker until an actual overflow occurs.
        let mut slots = [Slot::EMPTY; 1];
        let mut ring = [0; HEADER + 2];
        let mut topic = Topic::new(&mut slots, std::alloc::System, 2, &mut ring, 0).unwrap();
        let mut join = topic.subscribe();
        topic.read(&mut join, &mut [0; HEADER]).unwrap();
        let mut workers = Workers::new(HEADER + 2, Encoder::default());
        workers.pool.push(Arc::new(Vec::with_capacity(HEADER + 2)));
        let shared = state.clone();
        let (start, wait) = mpsc::channel();
        let (mut output, returned) = Output::new(1, 2, HEADER + 2, HEADER + 2).unwrap();
        let thread = thread::spawn(move || {
            if wait.recv().is_ok() {
                output.run(recv, &shared);
            }
        });
        workers.workers.push(Worker {
            returned,
            cursor: Some(join),
            state: state.clone(),
            capacity: 1,
            send,
            runner: Runner::Thread(thread),
        });
        topic.put(b"k", b"a", 9).unwrap();
        workers.distribute(&topic);
        assert!(!state.lost.load(Ordering::Acquire));
        // The outstanding batch fills the ring exactly.
        assert!(workers.distribute(&topic));
        assert!(!state.lost.load(Ordering::Acquire));
        topic.put(b"k", b"d", 9).unwrap();
        workers.distribute(&topic);
        assert!(state.lost.load(Ordering::Acquire));
        start.send(()).unwrap();

        let start = Instant::now();
        while state.lost.load(Ordering::Acquire) {
            assert!(start.elapsed() < Duration::from_secs(2));
            thread::yield_now();
        }
        let mut clients = Vec::new();
        workers.reclaim(&mut clients);
        assert!(clients.is_empty());
        assert_eq!(workers.active(), 0);
        assert_eq!(old_client.read(&mut [0]).unwrap(), 0);
        let (socket, mut old_client) = pair();
        clients.push(Subscriber::new(socket, HEADER + 2).unwrap());
        let mut snapshot = Some(SharedSnapshot::new(&topic).unwrap());
        snapshot.as_mut().unwrap().step(&topic).unwrap();
        clients[0]
            .write_resumable(&topic, snapshot.as_ref(), 128)
            .unwrap();
        let mut image = [0; 2 * HEADER + 2];
        old_client.read_exact(&mut image).unwrap();
        let (put, rest) = Frame::decode(&image).unwrap().unwrap();
        assert!(matches!(put,Frame::Put(e) if e.seq==2 && e.value==b"d"));
        assert_eq!(
            Frame::decode(rest),
            Ok(Some((Frame::Ready { head: 2 }, &[][..])))
        );
        workers.handoff(&mut clients, &topic);
        assert!(clients.is_empty());
        // A no-op and a rejected write generate no bytes.
        topic.delete(b"x").unwrap();
        assert!(topic.put(b"x", b"b", 9).is_err());
        workers.distribute(&topic);
        assert!(!state.lost.load(Ordering::Acquire));
        topic.put(b"k", b"b", 9).unwrap();
        workers.distribute(&topic);
        let mut buf = [0; HEADER + 2];
        old_client.read_exact(&mut buf).unwrap();
        assert!(
            matches!(Frame::decode(&buf).unwrap(), Some((Frame::Put(e), [])) if e.seq==3 && e.value==b"b")
        );
        // Disconnecting the client must release the admission slot.
        old_client.shutdown(std::net::Shutdown::Both).unwrap();
        assert_eq!(old_client.read(&mut [0]).unwrap(), 0);
        let start = Instant::now();
        while workers.active() != 0 {
            assert!(start.elapsed() < Duration::from_secs(2));
            thread::yield_now();
        }
    }
}
