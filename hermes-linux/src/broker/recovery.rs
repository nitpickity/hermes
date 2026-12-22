use super::*;

impl Subscriber {
    pub(super) fn restart(&mut self) -> io::Result<()> {
        if self
            .last_recovery
            .is_some_and(|t| t.elapsed() < Duration::from_secs(30))
        {
            return Err(io::ErrorKind::TimedOut.into());
        }
        self.state.resync().map_err(protocol)?;
        self.last_recovery = Some(Instant::now());
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn live(
        socket: TcpStream,
        topic: &Topic<'_, impl core::alloc::Allocator + Copy>,
    ) -> Self {
        let mut image = SharedSnapshot::new(topic).unwrap();
        while !image.state.is_ready() {
            image.step(topic).unwrap();
        }
        let mut client = Self::new(socket, HEADER + 2).unwrap();
        let data = image.state.image(&image.bytes).unwrap();
        let n = client.state.pending(topic, Some(data)).unwrap().len();
        client.state.written(n).unwrap();
        client
    }
}

// Don't replay an old Ready from the join cache over a newer visible map.
// Readers that finished Resync together share a newly captured snapshot.
pub(super) fn rejoin(
    clients: &mut Vec<Subscriber>,
    snapshot: &mut Option<SharedSnapshot>,
    topic: &Topic<'_, impl core::alloc::Allocator + Copy>,
) {
    let waiting = |c: &Subscriber| c.state.waiting();
    if !clients.iter().any(waiting) || clients.iter().any(|c| c.state.joining()) {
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
    clients.retain_mut(|client| {
        if !waiting(client) {
            return true;
        }
        client.progress = Instant::now();
        client.state.rejoin().is_ok()
    });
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
            let mut slots = [Slot::EMPTY; 3];
            let mut ring = [0; HEADER + 2];
            let mut topic =
                Topic::new(&mut slots, std::alloc::System, 6, &mut ring, now()).unwrap();
            std::thread::scope(|scope| {
                let (stop, rx) = mpsc::channel::<()>();
                let server = scope.spawn(move || {
                    serve_ready(incoming, outgoing, &mut topic, &limits, || {
                        matches!(rx.try_recv(), Err(TryRecvError::Empty))
                    })
                });
                let mut subscriber_slots = [Slot::EMPTY; 6];
                let mut subscriber = hermes_client::Subscriber::new(
                    &mut subscriber_slots,
                    std::alloc::System,
                    12,
                    0,
                )
                .unwrap();
                fn receive(
                    reader: &mut TcpStream,
                    subscriber: &mut hermes_client::Subscriber<'_, std::alloc::System>,
                    expected: Frame<'_>,
                ) {
                    read(reader, expected);
                    subscriber.apply(expected).unwrap();
                }
                receive(&mut reader, &mut subscriber, Frame::Ready { head: 0 });
                let mut publish = |frames: &[Frame<'_>]| {
                    let bytes: Vec<_> = frames.iter().flat_map(|f| wire(*f)).collect();
                    writer.write_all(&bytes).unwrap();
                    let mut acks = vec![1; frames.len()];
                    writer.read_exact(&mut acks).unwrap();
                    assert_eq!(acks, vec![0; frames.len()]);
                };
                publish(&[put(0, b"a")]);
                receive(&mut reader, &mut subscriber, put(1, b"a"));
                // Two frames in one read exceed retention. The old key
                // disappears during the gap and must not survive rebuilding.
                publish(&[Frame::Delete { seq: 0, key: b"a" }, put(0, b"b")]);
                // TCP may split the pair, allowing both live frames through.
                let mut tag = [0];
                assert_eq!(reader.peek(&mut tag).unwrap(), 1);
                let recovered = tag[0] == wire(Frame::Resync)[0];
                if recovered {
                    receive(&mut reader, &mut subscriber, Frame::Resync);
                    receive(&mut reader, &mut subscriber, put(3, b"b"));
                    assert_eq!(subscriber.get(b"a"), Some(&b"v"[..]));
                    assert_eq!(subscriber.get(b"b"), None);
                    receive(&mut reader, &mut subscriber, Frame::Ready { head: 3 });
                } else {
                    receive(
                        &mut reader,
                        &mut subscriber,
                        Frame::Delete { seq: 2, key: b"a" },
                    );
                    receive(&mut reader, &mut subscriber, put(3, b"b"));
                }
                assert_eq!(subscriber.get(b"a"), None);
                assert_eq!(subscriber.get(b"b"), Some(&b"v"[..]));
                publish(&[put(0, b"c")]);
                receive(&mut reader, &mut subscriber, put(4, b"c"));
                // A second immediate overrun cannot spin on snapshot builds.
                if recovered {
                    publish(&[put(0, b"a"), put(0, b"b")]);
                    if reader.peek(&mut tag).unwrap() != 0 {
                        // A split pair that did not overrun must arrive in order.
                        receive(&mut reader, &mut subscriber, put(5, b"a"));
                        receive(&mut reader, &mut subscriber, put(6, b"b"));
                    }
                }
                drop(stop);
                server.join().unwrap().unwrap();
            });
        }
    }

    #[test]
    fn inline_finishes_partial_frame_before_resync_even_after_ring_wrap() {
        let mut slots = [Slot::EMPTY];
        let mut ring = [0; HEADER + 3];
        let mut topic = Topic::new(&mut slots, std::alloc::System, 2, &mut ring, 0).unwrap();
        topic.put(b"k", b"v", u64::MAX).unwrap();
        let mut image = SharedSnapshot::new(&topic).unwrap();
        image.step(&topic).unwrap();
        let mut cache = Some(image);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut reader = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        reader
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let mut c = Subscriber::live(listener.accept().unwrap().0, &topic);
        topic.put(b"k", b"v", u64::MAX).unwrap();
        c.write_resumable(&topic, None, 3).unwrap();
        c.write_resumable(&topic, None, 3).unwrap();
        topic.put(b"k", b"v", u64::MAX).unwrap();
        topic.put(b"k", b"v", u64::MAX).unwrap();
        c.restart().unwrap();
        while !c.state.waiting() {
            c.write_resumable(&topic, None, 3).unwrap();
        }
        read(&mut reader, put(2, b"k"));
        read(&mut reader, Frame::Resync);
        let mut clients = vec![c];
        rejoin(&mut clients, &mut cache, &topic);
        cache.as_mut().unwrap().step(&topic).unwrap();
        clients[0]
            .write_resumable(&topic, cache.as_ref(), 128)
            .unwrap();
        read(&mut reader, put(4, b"k"));
        read(&mut reader, Frame::Ready { head: 4 });
        assert_eq!(
            clients[0].restart().unwrap_err().kind(),
            io::ErrorKind::TimedOut
        );
    }

    #[test]
    fn rejoin_waits_for_existing_readers_then_shares_a_fresh_view() {
        let mut slots = [Slot::EMPTY];
        let mut history = [0; HEADER + 2];
        let mut topic = Topic::new(&mut slots, std::alloc::System, 2, &mut history, 0).unwrap();
        let mut old = SharedSnapshot::new(&topic).unwrap();
        old.step(&topic).unwrap();
        // Even a misleading creation time cannot make Ready(0) eligible.
        old.created = Instant::now() + Duration::from_secs(1);
        let mut snapshot = Some(old);
        topic.put(b"k", b"v", u64::MAX).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut clients = Vec::new();
        for joining in [true, false, false] {
            let _peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
            let socket = listener.accept().unwrap().0;
            let client = if joining {
                Subscriber::new(socket, HEADER + 2).unwrap()
            } else {
                let mut c = Subscriber::live(socket, &topic);
                c.restart().unwrap();
                c.state.written(HEADER).unwrap();
                c
            };
            clients.push(client);
        }
        rejoin(&mut clients, &mut snapshot, &topic);
        assert!(clients[1..].iter().all(|c| c.state.waiting()));
        clients.remove(0);
        rejoin(&mut clients, &mut snapshot, &topic);
        assert!(clients.iter().all(|c| c.state.joining()));
        let image = snapshot.as_mut().unwrap();
        image.step(&topic).unwrap();
        assert_eq!(
            &image.bytes[..image.state.used()],
            [wire(put(1, b"k")), wire(Frame::Ready { head: 1 })].concat()
        );
    }
}
