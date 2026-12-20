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
    let mut through = 0;
    while through < sent {
        let (_, rest) = Frame::decode(&bytes[through..])
            .map_err(|_| io::ErrorKind::InvalidData)?
            .ok_or(io::ErrorKind::InvalidData)?;
        through = bytes.len() - rest.len();
    }
    Ok(through)
}

fn advance(tx: &Fanout<'_>, reader: &mut Reader, mut n: usize) -> io::Result<()> {
    while n > 0 {
        let part = tx.pending(reader).map_err(|_| io::ErrorKind::InvalidData)?;
        let step = n.min(part.len());
        if step == 0 {
            return Err(io::ErrorKind::InvalidData.into());
        }
        tx.written(reader, step)
            .map_err(|_| io::ErrorKind::InvalidData)?;
        n -= step;
    }
    Ok(())
}

// The scratch buffer fits the largest frame. Copy through ring wrap, but
// leave an incomplete final frame for the next chunk.
pub(super) fn stage(tx: &Fanout<'_>, reader: &mut Reader, out: &mut Vec<u8>) -> io::Result<()> {
    out.clear();
    let mut pos = *reader;
    while out.len() < out.capacity() {
        let bytes = tx.pending(&pos).map_err(|_| io::ErrorKind::InvalidData)?;
        if bytes.is_empty() {
            break;
        }
        let n = bytes.len().min(out.capacity() - out.len());
        out.extend_from_slice(&bytes[..n]);
        tx.written(&mut pos, n)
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
    advance(tx, reader, complete)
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
        self.recovery
            .pending
            .try_reserve_exact(tail.len() + HEADER)?;
        self.recovery.pending.extend_from_slice(tail);
        let mut header = [0; HEADER];
        Frame::Reset
            .encode(&mut header)
            .map_err(|_| io::ErrorKind::InvalidData)?;
        self.recovery.pending.extend_from_slice(&header);
        self.recovery.last = Some(Instant::now());
        self.position = Position::Reset;
        Ok(())
    }

    pub(crate) fn write_resumable(
        &mut self,
        tx: &Fanout<'_>,
        image: Option<&Snapshot>,
        budget: usize,
        scratch: &mut Vec<u8>,
    ) -> io::Result<()> {
        if self.has_tail() {
            let r = &mut self.recovery;
            let rest = &r.pending[r.sent..];
            let n = self.socket.write(&rest[..rest.len().min(budget)])?;
            if n == 0 {
                return Err(io::ErrorKind::WriteZero.into());
            }
            r.sent += n;
            self.progress = Instant::now();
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
        stage(tx, &mut end, scratch)?;
        let n = self.socket.write(&scratch[..budget.min(scratch.len())])?;
        if n == 0 {
            return Err(io::ErrorKind::WriteZero.into());
        }
        self.progress = Instant::now();
        if n == scratch.len() {
            *reader = end;
            return Ok(());
        }
        let through = boundary(scratch, n)?;
        self.recovery.pending.try_reserve_exact(through - n)?;
        self.recovery
            .pending
            .extend_from_slice(&scratch[n..through]);
        advance(tx, reader, through)
    }
}

// Don't replay an old Ready from the join cache over a newer visible map.
// Readers that finished Reset together share a newly captured snapshot.
pub(super) fn rejoin(
    clients: &mut Vec<Subscriber>,
    snapshot: &mut Option<Snapshot>,
    tx: &Fanout<'_>,
) {
    let waiting = |c: &Subscriber| matches!(c.position, Position::Reset) && !c.has_tail();
    if !clients.iter().any(waiting) {
        return;
    }
    let active = clients
        .iter()
        .any(|c| matches!(c.position, Position::Snapshot(_)));
    let eligible =
        |c: &Subscriber, image: &Snapshot| c.recovery.last.is_some_and(|t| t < image.created);
    let fresh = !active
        && clients
            .iter()
            .any(|c| waiting(c) && snapshot.as_ref().is_none_or(|image| !eligible(c, image)));
    if fresh {
        // Release the cached buffer before reserving another snapshot.
        *snapshot = None;
        match Snapshot::new(tx) {
            Ok(image) => *snapshot = Some(image),
            Err(_) => {
                clients.retain(|c| !waiting(c));
                return;
            }
        }
    }
    if let Some(image) = snapshot {
        for client in clients.iter_mut().filter(|c| waiting(c)) {
            if fresh || eligible(client, image) {
                client.position = Position::Snapshot(0);
                client.progress = Instant::now();
            }
        }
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
            let tx = Fanout::new(
                Log::new(&mut slots, &mut arena, now()).unwrap(),
                Ring::new(&mut ring).unwrap(),
            );
            std::thread::scope(|scope| {
                let (stop, rx) = mpsc::channel::<()>();
                let server = scope.spawn(move || {
                    serve_ready(incoming, outgoing, tx, &limits, || {
                        matches!(rx.try_recv(), Err(TryRecvError::Empty))
                    })
                });
                let mut replica_slots = [Slot::default(); 6];
                let mut bytes = [0; 12];
                let mut replica =
                    hermes_client::Replica::new(&mut replica_slots, &mut bytes, 0).unwrap();
                let mut receive = |replica: &mut hermes_client::Replica<'_>,
                                   expected: Frame<'_>| {
                    read(&mut reader, expected);
                    replica.apply(expected, 0).unwrap();
                };
                receive(&mut replica, Frame::Ready { head: 0 });
                let mut publish = |frames: &[Frame<'_>]| {
                    let bytes: Vec<_> = frames.iter().flat_map(|f| wire(*f)).collect();
                    writer.write_all(&bytes).unwrap();
                    let mut acks = vec![1; frames.len()];
                    writer.read_exact(&mut acks).unwrap();
                    assert_eq!(acks, vec![0; frames.len()]);
                };
                publish(&[put(0, b"a")]);
                receive(&mut replica, put(1, b"a"));
                // Two frames in one read exceed retention. The old key
                // disappears during the gap and must not survive rebuilding.
                publish(&[Frame::Delete { seq: 0, key: b"a" }, put(0, b"b")]);
                receive(&mut replica, Frame::Reset);
                receive(&mut replica, put(3, b"b"));
                assert_eq!(replica.get(b"a"), Some(&b"v"[..]));
                assert_eq!(replica.get(b"b"), None);
                receive(&mut replica, Frame::Ready { head: 3 });
                assert_eq!(replica.get(b"a"), None);
                assert_eq!(replica.get(b"b"), Some(&b"v"[..]));
                publish(&[put(0, b"c")]);
                receive(&mut replica, put(4, b"c"));
                // A second immediate overrun cannot spin on snapshot builds.
                publish(&[put(0, b"a"), put(0, b"b")]);
                assert_eq!(reader.read(&mut [0]).unwrap(), 0);
                drop(stop);
                server.join().unwrap().unwrap();
            });
        }
    }

    #[test]
    fn inline_finishes_partial_frame_before_reset_even_after_ring_wrap() {
        let mut slots = [Slot::default()];
        let mut arena = [0; 2];
        let mut ring = [0; HEADER + 3];
        let mut tx = Fanout::new(
            Log::new(&mut slots, &mut arena, 0).unwrap(),
            Ring::new(&mut ring).unwrap(),
        );
        tx.put(b"k", b"v", u64::MAX).unwrap();
        let mut image = Snapshot::new(&tx).unwrap();
        image.step(&tx).unwrap();
        let mut cache = Some(image);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut reader = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        reader
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let mut c = Subscriber::new(
            listener.accept().unwrap().0,
            Position::Live(cache.as_ref().unwrap().join.live().unwrap()),
        );
        tx.put(b"k", b"v", u64::MAX).unwrap();
        let mut scratch = Vec::with_capacity(HEADER + 2);
        c.write_resumable(&tx, None, 3, &mut scratch).unwrap();
        c.write_resumable(&tx, None, 3, &mut scratch).unwrap();
        tx.put(b"k", b"v", u64::MAX).unwrap();
        tx.put(b"k", b"v", u64::MAX).unwrap();
        c.restart(&[], 0).unwrap();
        while c.has_tail() {
            c.write_resumable(&tx, None, 3, &mut scratch).unwrap();
        }
        read(&mut reader, put(2, b"k"));
        read(&mut reader, Frame::Reset);
        let mut clients = vec![c];
        rejoin(&mut clients, &mut cache, &tx);
        cache.as_mut().unwrap().step(&tx).unwrap();
        clients[0]
            .write_resumable(&tx, cache.as_ref(), 128, &mut scratch)
            .unwrap();
        read(&mut reader, put(4, b"k"));
        read(&mut reader, Frame::Ready { head: 4 });
    }
}
