use super::*;

#[derive(Default)]
pub(crate) struct Recovery {
    pub(super) last: Option<Instant>,
    pending: Vec<u8>,
    sent: usize,
}

// Both the writer and workers start each recoverable chunk at a frame
// boundary. Return how far through the chunk to advance, including the
// unsent suffix of the frame containing the last byte accepted by TCP.
fn boundary(bytes: &[u8], sent: usize) -> io::Result<usize> {
    if sent > bytes.len() {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let mut through = 0;
    while through < sent {
        let (_, rest) = Frame::decode(&bytes[through..])
            .map_err(|_| io::ErrorKind::InvalidData)?
            .ok_or(io::ErrorKind::InvalidData)?;
        through = bytes.len() - rest.len();
    }
    Ok(through)
}

fn advance(topic: &Topic<'_>, reader: &mut Subscription, mut n: usize) -> io::Result<()> {
    while n > 0 {
        let part = topic
            .pending(reader)
            .map_err(|_| io::ErrorKind::InvalidData)?;
        let step = n.min(part.len());
        if step == 0 {
            return Err(io::ErrorKind::InvalidData.into());
        }
        topic
            .written(reader, step)
            .map_err(|_| io::ErrorKind::InvalidData)?;
        n -= step;
    }
    Ok(())
}

// The scratch buffer fits the largest frame. Copy through ring wrap, but
// leave an incomplete final frame for the next chunk.
pub(super) fn stage(
    topic: &Topic<'_>,
    reader: &mut Subscription,
    out: &mut Vec<u8>,
) -> io::Result<()> {
    out.clear();
    let mut pos = *reader;
    while out.len() < out.capacity() {
        let bytes = topic
            .pending(&pos)
            .map_err(|_| io::ErrorKind::InvalidData)?;
        if bytes.is_empty() {
            break;
        }
        let n = bytes.len().min(out.capacity() - out.len());
        out.extend_from_slice(&bytes[..n]);
        topic
            .written(&mut pos, n)
            .map_err(|_| io::ErrorKind::InvalidData)?;
    }
    let mut input = &out[..];
    while let Some((_, rest)) = Frame::decode(input).map_err(|_| io::ErrorKind::InvalidData)? {
        input = rest;
    }
    let complete = out.len() - input.len();
    if complete == 0 {
        return Err(io::ErrorKind::InvalidData.into());
    }
    out.truncate(complete);
    advance(topic, reader, complete)
}

impl Subscriber {
    pub(super) fn has_tail(&self) -> bool {
        self.recovery.sent < self.recovery.pending.len()
    }

    pub(super) fn restart(&mut self, chunk: &[u8], offset: usize) -> io::Result<()> {
        if self
            .recovery
            .last
            .is_some_and(|t| t.elapsed() < Duration::from_secs(30))
        {
            return Err(io::ErrorKind::TimedOut.into());
        }
        let end = boundary(chunk, offset)?;
        let tail = &chunk[offset..end];
        let mut header = [0; HEADER];
        Frame::Resync
            .encode(&mut header)
            .map_err(|_| io::ErrorKind::InvalidData)?;
        // tail is a subslice of a single batch (at most isize::MAX bytes).
        self.recovery
            .pending
            .try_reserve_exact(tail.len() + HEADER)?;
        self.recovery.pending.extend_from_slice(tail);
        self.recovery.pending.extend_from_slice(&header);
        self.recovery.last = Some(Instant::now());
        self.position = Position::Resync;
        Ok(())
    }

    pub(crate) fn write_resumable(
        &mut self,
        topic: &Topic<'_>,
        image: Option<&SharedSnapshot>,
        budget: usize,
        scratch: &mut Vec<u8>,
    ) -> io::Result<()> {
        if self.has_tail() {
            let r = &mut self.recovery;
            let rest = &r.pending[r.sent..];
            r.sent += write_chunk(&mut self.socket, rest, budget, &mut self.progress)?;
            if r.sent == r.pending.len() {
                r.pending.clear();
                r.sent = 0;
            }
            return Ok(());
        }
        let Position::Live(reader) = &mut self.position else {
            return self.write_snapshot(image, budget);
        };
        let mut end = *reader;
        stage(topic, &mut end, scratch)?;
        let n = write_chunk(&mut self.socket, scratch, budget, &mut self.progress)?;
        if n == scratch.len() {
            *reader = end;
            return Ok(());
        }
        let through = boundary(scratch, n)?;
        self.recovery.pending.try_reserve_exact(through - n)?;
        self.recovery
            .pending
            .extend_from_slice(&scratch[n..through]);
        advance(topic, reader, through)
    }
}

// Don't replay an old Ready from the join cache over a newer visible map.
// Readers that finished Resync together share a newly captured snapshot.
pub(super) fn rejoin(
    clients: &mut Vec<Subscriber>,
    snapshot: &mut Option<SharedSnapshot>,
    topic: &Topic<'_>,
) {
    let waiting = |c: &Subscriber| matches!(c.position, Position::Resync) && !c.has_tail();
    if !clients.iter().any(waiting)
        || clients
            .iter()
            .any(|c| matches!(c.position, Position::Snapshot(_)))
    {
        return;
    }
    // Establish freshness by writer order, never by comparing timestamps
    // taken on different threads. Release the old buffer before reserving.
    *snapshot = None;
    match SharedSnapshot::new(topic) {
        Ok(image) => *snapshot = Some(image),
        Err(_) => {
            clients.retain(|c| !waiting(c));
            return;
        }
    }
    for client in clients.iter_mut().filter(|c| waiting(c)) {
        client.position = Position::Snapshot(0);
        client.progress = Instant::now();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use hermes_core::Entry;

    fn put(seq: u64, key: &[u8]) -> Frame<'_> {
        Frame::Put(Entry {
            seq,
            key,
            value: b"v",
            expires_at: u64::MAX,
        })
    }
    fn wire(frame: Frame<'_>) -> Vec<u8> {
        frame.encode(&mut [0; HEADER]).unwrap().concat()
    }
    fn read(socket: &mut TcpStream, expected: Frame<'_>) {
        let size = wire(expected).len();
        let mut bytes = vec![0; size];
        socket.read_exact(&mut bytes).unwrap();
        assert_eq!(Frame::decode(&bytes), Ok(Some((expected, &[][..]))));
    }

    #[test]
    fn worker_overrun_rebuild_then_continue_on_same_connection() {
        for workers in [1, 2] {
            let incoming = TcpListener::bind("127.0.0.1:0").unwrap();
            let outgoing = TcpListener::bind("127.0.0.1:0").unwrap();
            let mut writer = TcpStream::connect(incoming.local_addr().unwrap()).unwrap();
            let mut reader = TcpStream::connect(outgoing.local_addr().unwrap()).unwrap();
            for s in [&writer, &reader] {
                s.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
            }
            let limits = Limits {
                workers,
                budget: 128,
                receive: 128,
                ..Limits::tiny()
            };
            let mut slots = [Slot::default(); 3];
            let mut arena = [0; 6];
            let mut ring = [0; HEADER + 2];
            let mut topic = Topic::new(&mut slots, &mut arena, &mut ring, now()).unwrap();
            std::thread::scope(|scope| {
                let (stop, rx) = mpsc::channel::<()>();
                let server = scope.spawn(move || {
                    serve_ready(incoming, outgoing, &mut topic, &limits, || {
                        matches!(rx.try_recv(), Err(TryRecvError::Empty))
                    })
                });
                let mut subscriber_slots = [Slot::default(); 6];
                let mut bytes = [0; 12];
                let mut subscriber =
                    hermes_client::Subscriber::new(&mut subscriber_slots, &mut bytes, 0).unwrap();
                let mut receive = |subscriber: &mut hermes_client::Subscriber<'_>,
                                   expected: Frame<'_>| {
                    read(&mut reader, expected);
                    subscriber.apply(expected).unwrap();
                };
                receive(&mut subscriber, Frame::Ready { head: 0 });
                let mut publish = |frames: &[Frame<'_>]| {
                    let bytes: Vec<_> = frames.iter().flat_map(|f| wire(*f)).collect();
                    writer.write_all(&bytes).unwrap();
                    let mut acks = vec![1; frames.len()];
                    writer.read_exact(&mut acks).unwrap();
                    assert_eq!(acks, vec![0; frames.len()]);
                };
                publish(&[put(0, b"a")]);
                receive(&mut subscriber, put(1, b"a"));
                // Two frames in one read exceed retention. The old key
                // disappears during the gap and must not survive rebuilding.
                publish(&[Frame::Delete { seq: 0, key: b"a" }, put(0, b"b")]);
                receive(&mut subscriber, Frame::Resync);
                receive(&mut subscriber, put(3, b"b"));
                assert_eq!(subscriber.get(b"a"), Some(&b"v"[..]));
                assert_eq!(subscriber.get(b"b"), None);
                receive(&mut subscriber, Frame::Ready { head: 3 });
                assert_eq!(subscriber.get(b"a"), None);
                assert_eq!(subscriber.get(b"b"), Some(&b"v"[..]));
                publish(&[put(0, b"c")]);
                receive(&mut subscriber, put(4, b"c"));
                // A second immediate overrun cannot spin on snapshot builds.
                publish(&[put(0, b"a"), put(0, b"b")]);
                assert_eq!(reader.read(&mut [0]).unwrap(), 0);
                drop(stop);
                server.join().unwrap().unwrap();
            });
        }
    }

    #[test]
    fn inline_finishes_partial_frame_before_resync_even_after_ring_wrap() {
        let mut slots = [Slot::default()];
        let mut arena = [0; 2];
        let mut ring = [0; HEADER + 3];
        let mut topic = Topic::new(&mut slots, &mut arena, &mut ring, 0).unwrap();
        topic.put(b"k", b"v", u64::MAX).unwrap();
        let mut image = SharedSnapshot::new(&topic).unwrap();
        image.step(&topic).unwrap();
        let mut cache = Some(image);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut reader = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        reader
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let mut c = Subscriber::new(
            listener.accept().unwrap().0,
            Position::Live(cache.as_ref().unwrap().subscription),
        );
        topic.put(b"k", b"v", u64::MAX).unwrap();
        let mut scratch = Vec::with_capacity(HEADER + 2);
        c.write_resumable(&topic, None, 3, &mut scratch).unwrap();
        c.write_resumable(&topic, None, 3, &mut scratch).unwrap();
        topic.put(b"k", b"v", u64::MAX).unwrap();
        topic.put(b"k", b"v", u64::MAX).unwrap();
        c.restart(&[], 0).unwrap();
        while c.has_tail() {
            c.write_resumable(&topic, None, 3, &mut scratch).unwrap();
        }
        read(&mut reader, put(2, b"k"));
        read(&mut reader, Frame::Resync);
        let mut clients = vec![c];
        rejoin(&mut clients, &mut cache, &topic);
        cache.as_mut().unwrap().step(&topic).unwrap();
        clients[0]
            .write_resumable(&topic, cache.as_ref(), 128, &mut scratch)
            .unwrap();
        read(&mut reader, put(4, b"k"));
        read(&mut reader, Frame::Ready { head: 4 });
    }

    #[test]
    fn staging_across_every_wrap_consumes_only_complete_frames() {
        const PUT: usize = HEADER + 2;
        const BOTH: usize = PUT + HEADER + 1;
        for rotation in 0..BOTH {
            let mut slots = [Slot::default()];
            let mut arena = [0; 2];
            let mut history = [0; BOTH];
            let mut topic = Topic::new(&mut slots, &mut arena, &mut history, 0).unwrap();
            // The two frame lengths are consecutive, so steps of PUT visit
            // every byte offset modulo BOTH.
            for _ in 0..rotation {
                topic.put(b"k", b"v", 0).unwrap();
            }
            let mut start = topic.subscribe();
            topic.read(&mut start, &mut [0; HEADER]).unwrap();
            topic.put(b"k", b"v", u64::MAX).unwrap();
            topic.delete(b"k").unwrap();
            let seq = rotation as u64 + 1;
            let expected = [
                wire(put(seq, b"k")),
                wire(Frame::Delete {
                    seq: seq + 1,
                    key: b"k",
                }),
            ]
            .concat();
            for capacity in 0..=BOTH {
                let mut out = Vec::with_capacity(capacity);
                let mut reader = start;
                let result = stage(&topic, &mut reader, &mut out);
                if capacity < PUT {
                    assert!(result.is_err());
                    assert!(reader == start);
                } else {
                    result.unwrap();
                    let n = if capacity == BOTH { BOTH } else { PUT };
                    assert_eq!(out, &expected[..n]);
                    if n < BOTH {
                        stage(&topic, &mut reader, &mut out).unwrap();
                        assert_eq!(out, &expected[n..]);
                    }
                    assert!(!topic.has_pending(&reader).unwrap());
                }
            }
        }
    }

    #[test]
    fn recovery_finishes_exactly_the_started_frame_at_every_byte_offset() {
        let frames = [
            wire(put(1, b"a")),
            wire(Frame::Delete { seq: 2, key: b"a" }),
            wire(put(3, b"")),
        ];
        let bytes = frames.concat();
        let mut start = 0;
        for frame in frames {
            let end = start + frame.len();
            assert_eq!(boundary(&bytes, start).unwrap(), start);
            for sent in start + 1..=end {
                assert_eq!(boundary(&bytes, sent).unwrap(), end);
                assert!(boundary(&bytes[..end - 1], sent).is_err());
            }
            start = end;
        }
        assert!(boundary(&bytes, usize::MAX).is_err());
    }

    #[test]
    fn rejoin_waits_for_existing_readers_then_shares_a_fresh_view() {
        let mut slots = [Slot::default()];
        let mut arena = [0; 2];
        let mut history = [0; HEADER + 2];
        let mut topic = Topic::new(&mut slots, &mut arena, &mut history, 0).unwrap();
        let mut old = SharedSnapshot::new(&topic).unwrap();
        old.step(&topic).unwrap();
        // Even a misleading creation time cannot make Ready(0) eligible.
        old.created = Instant::now() + Duration::from_secs(1);
        let mut snapshot = Some(old);
        topic.put(b"k", b"v", u64::MAX).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut clients = Vec::new();
        for position in [Position::Snapshot(0), Position::Resync, Position::Resync] {
            let _peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
            let mut client = Subscriber::new(listener.accept().unwrap().0, position);
            client.recovery.last = Some(Instant::now());
            clients.push(client);
        }
        rejoin(&mut clients, &mut snapshot, &topic);
        assert!(
            clients[1..]
                .iter()
                .all(|c| matches!(c.position, Position::Resync))
        );
        clients.remove(0);
        rejoin(&mut clients, &mut snapshot, &topic);
        assert!(
            clients
                .iter()
                .all(|c| matches!(c.position, Position::Snapshot(0)))
        );
        let image = snapshot.as_mut().unwrap();
        image.step(&topic).unwrap();
        assert_eq!(
            &image.bytes[..image.used],
            [wire(put(1, b"k")), wire(Frame::Ready { head: 1 })].concat()
        );
    }
}
