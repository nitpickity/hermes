use super::*;
use hermes_core::Entry;
use hermes_core::Log;
use std::net::SocketAddr;

fn connect(addr: SocketAddr) -> TcpStream {
    let socket = TcpStream::connect(addr).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    socket
}

fn read_frame(socket: &mut TcpStream, expected: Frame<'_>) {
    for part in expected.encode(&mut [0; HEADER]).unwrap() {
        let mut bytes = vec![0; part.len()];
        socket.read_exact(&mut bytes).unwrap();
        assert_eq!(bytes, part);
    }
}

#[test]
fn invalid_publishers_leave_acknowledged_data_intact() {
    let publishers = TcpListener::bind("127.0.0.1:0").unwrap();
    let subscribers = TcpListener::bind("127.0.0.1:0").unwrap();
    let publish = publishers.local_addr().unwrap();
    let address = subscribers.local_addr().unwrap();
    let mut slots = [Slot::EMPTY];
    let mut ring = [0; HEADER + 2];
    let mut topic = Topic::new(&mut slots, std::alloc::System, 2, &mut ring, now()).unwrap();
    std::thread::scope(|scope| {
        let (stop, running) = mpsc::channel::<()>();
        let server = scope.spawn(move || {
            serve(publishers, subscribers, &mut topic, || {
                matches!(running.try_recv(), Err(TryRecvError::Empty))
            })
        });
        let mut writer = connect(publish);
        let mut entry = Entry {
            seq: 0,
            key: b"k",
            value: b"v",
            expires_at: u64::MAX,
        };
        for part in Frame::Put(entry).encode(&mut [0; HEADER]).unwrap() {
            writer.write_all(part).unwrap();
        }
        let mut ack = [1];
        writer.read_exact(&mut ack).unwrap();
        assert_eq!(ack, [0]);

        let delete = Frame::Delete { seq: 0, key: b"k" };
        let mut header = [0; HEADER];
        delete.encode(&mut header).unwrap();
        let mut ready = [0; HEADER];
        Frame::Ready { head: 0 }.encode(&mut ready).unwrap();
        let mut unknown_tag = [0; HEADER];
        unknown_tag[0] = 4;
        for (bad, truncated) in [
            (&[0; HEADER][..], false),
            (&ready[..], false),
            (&unknown_tag[..], false),
            (&header[..HEADER - 1], true),
            (&header[..], true),
        ] {
            let mut socket = connect(publish);
            socket.write_all(bad).unwrap();
            if truncated {
                socket.shutdown(std::net::Shutdown::Write).unwrap();
            }
            assert_eq!(socket.read(&mut ack).unwrap(), 0);
        }

        let mut reader = connect(address);
        reader.write_all(&[0; 8]).unwrap();
        entry.seq = 1;
        read_frame(&mut reader, Frame::Put(entry));
        read_frame(&mut reader, Frame::Ready { head: 1 });
        for part in delete.encode(&mut header).unwrap() {
            writer.write_all(part).unwrap();
        }
        writer.read_exact(&mut ack).unwrap();
        assert_eq!(ack, [0]);
        read_frame(&mut reader, Frame::Delete { seq: 2, key: b"k" });
        drop(stop);
        server.join().unwrap().unwrap();
    });
}

#[test]
fn impossible_buffer_size_returns_an_error() {
    assert_eq!(
        buffer::<u8>(usize::MAX).unwrap_err().kind(),
        io::ErrorKind::OutOfMemory
    );
}

#[test]
fn shared_snapshot_exact_fit_includes_a_full_ring_before_ready() {
    let mut slots = (0..SCAN_STEPS).map(|_| Slot::EMPTY).collect::<Vec<_>>();
    let mut ring = [0; HEADER + 4];
    let mut log = Log::new(&mut slots, std::alloc::System, SCAN_STEPS * 4, 0).unwrap();
    for i in 0..SCAN_STEPS as u32 {
        log.put(&i.to_be_bytes(), b"", 9).unwrap();
    }
    let mut topic = Topic::from_log(log, &mut ring).unwrap();
    let mut image = SharedSnapshot::new(&topic).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let join = || {
        let client = connect(listener.local_addr().unwrap());
        let (socket, _) = listener.accept().unwrap();
        (
            Subscriber::new(
                crate::Transport::default().accept(socket).unwrap(),
                HEADER + 4,
            )
            .unwrap(),
            client,
        )
    };
    let (mut early, mut first) = join();
    image.step(&topic).unwrap();
    assert!(!image.state.is_ready());
    assert_eq!(image.state.used(), SCAN_STEPS * (HEADER + 4));
    early
        .write_resumable(&topic, Some(&image), SNAPSHOT_CHUNK)
        .unwrap();
    assert!(early.state.joining());
    assert!(!early.state.has_pending(&topic, Some(&image.state)).unwrap());

    let (mut late, mut second) = join();
    topic.delete(&0u32.to_be_bytes()).unwrap();
    image.step(&topic).unwrap();
    assert_eq!(image.state.used(), image.limit);
    assert!(image.state.is_ready());
    topic.delete(&1u32.to_be_bytes()).unwrap();
    for (peer, client) in [(&mut early, &mut first), (&mut late, &mut second)] {
        peer.write_resumable(&topic, Some(&image), SNAPSHOT_CHUNK)
            .unwrap();
        assert!(peer.state.continuation().is_some());
        peer.write_resumable(&topic, None, SNAPSHOT_CHUNK).unwrap();
        let mut wire = vec![0; image.state.used() + HEADER + 4];
        client.read_exact(&mut wire).unwrap();
        let mut input = wire.as_slice();
        let mut validator = hermes_core::StreamValidator::default();
        for seq in 1..=SCAN_STEPS as u64 {
            let (frame, rest) = Frame::decode(input).unwrap().unwrap();
            assert!(matches!(frame, Frame::Put(e) if e.seq == seq));
            validator.accept(frame).unwrap();
            input = rest;
        }
        let head = SCAN_STEPS as u64 + 1;
        for expected in [
            Frame::Delete {
                seq: head,
                key: &0u32.to_be_bytes(),
            },
            Frame::Ready { head },
            Frame::Delete {
                seq: head + 1,
                key: &1u32.to_be_bytes(),
            },
        ] {
            let (frame, rest) = Frame::decode(input).unwrap().unwrap();
            assert_eq!(frame, expected);
            validator.accept(frame).unwrap();
            input = rest;
        }
        assert!(input.is_empty());
    }
}

#[test]
fn oversized_preloaded_entry_retries_without_skipping() {
    let mut slots = [Slot::EMPTY];
    let mut ring = [0; HEADER];
    let mut log = Log::new(&mut slots, std::alloc::System, SNAPSHOT_CHUNK + 1, 0).unwrap();
    let value = vec![42; SNAPSHOT_CHUNK];
    log.put(b"a", &value, 9).unwrap();
    let topic = Topic::from_log(log, &mut ring).unwrap();
    let mut image = SharedSnapshot::new(&topic).unwrap();
    image.step(&topic).unwrap();
    assert_eq!(image.state.used(), 0);
    image.step(&topic).unwrap();
    let (frame, ready) = Frame::decode(&image.bytes[..image.state.used()])
        .unwrap()
        .unwrap();
    assert!(matches!(frame, Frame::Put(e) if e.value == value));
    assert_eq!(
        Frame::decode(ready),
        Ok(Some((Frame::Ready { head: 1 }, &[][..])))
    );
}

#[test]
fn failed_snapshot_reservation_only_rejects_the_new_join() {
    for workers in [1, 2] {
        let publishers = TcpListener::bind("127.0.0.1:0").unwrap();
        let subscribers = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut writer = connect(publishers.local_addr().unwrap());
        let addr = subscribers.local_addr().unwrap();
        let mut live = connect(addr);
        live.write_all(&[0; 8]).unwrap();
        let mut slots = [Slot::EMPTY; 3];
        let mut ring = [0; HEADER + 2];
        let mut topic = Topic::new(&mut slots, std::alloc::System, 6, &mut ring, now()).unwrap();
        std::thread::scope(|scope| {
            let (stop, rx) = mpsc::channel::<()>();
            let server = scope.spawn(move || {
                FAIL_RESERVATION.set(Some(1));
                let running = || matches!(rx.try_recv(), Err(TryRecvError::Empty));
                broker::serve_ready(
                    publishers,
                    subscribers,
                    &mut topic,
                    &broker::Limits::test_workers(workers),
                    running,
                )
            });
            read_frame(&mut live, Frame::Ready { head: 0 });
            let put = |seq, key| {
                Frame::Put(Entry {
                    seq,
                    key,
                    value: b"v",
                    expires_at: u64::MAX,
                })
            };
            let mut publish = |seq, key| {
                for part in put(0, key).encode(&mut [0; HEADER]).unwrap() {
                    writer.write_all(part).unwrap();
                }
                let mut ack = [1];
                writer.read_exact(&mut ack).unwrap();
                assert_eq!(ack, [0]);
                read_frame(&mut live, put(seq, key));
            };
            publish(1, b"a");
            publish(2, b"b"); // Rotate out the cached snapshot's continuation.
            let mut rejected = connect(addr);
            rejected.write_all(&[0; 8]).unwrap();
            assert_eq!(rejected.read(&mut [0]).unwrap(), 0);
            publish(3, b"c");
            let mut fresh = connect(addr);
            fresh.write_all(&[0; 8]).unwrap();
            for (seq, key) in [(1, b"a"), (2, b"b"), (3, b"c")] {
                read_frame(&mut fresh, put(seq, key));
            }
            read_frame(&mut fresh, Frame::Ready { head: 3 });
            drop(stop);
            server.join().unwrap().unwrap();
        });
    }
}

// Force read boundaries, one-byte writes, and retryable failures without
// depending on how Linux coalesces TCP segments.
#[derive(Default)]
struct Transport<'a> {
    input: &'a [u8],
    sent: Vec<u8>,
    fault: Option<io::ErrorKind>,
    write_zero: bool,
}

impl Read for Transport<'_> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if let Some(kind) = self.fault.take() {
            return Err(kind.into());
        }
        self.input.read(out)
    }
}

impl Write for Transport<'_> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        if let Some(kind) = self.fault.take() {
            return Err(kind.into());
        }
        if self.write_zero {
            return Ok(0);
        }
        self.sent.push(data[0]);
        Ok(1)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn wire(frame: Frame<'_>) -> Vec<u8> {
    frame.encode(&mut [0; HEADER]).unwrap().concat()
}

fn put(seq: u64, key: &[u8]) -> Frame<'_> {
    Frame::Put(Entry {
        seq,
        key,
        value: b"v",
        expires_at: u64::MAX,
    })
}

#[test]
fn command_prefix_is_independent_of_read_boundaries_and_transient_errors() {
    const LIMIT: usize = HEADER + 2;
    let valid = [
        wire(put(0, b"a")),
        wire(put(0, b"b")),                        // key capacity
        wire(Frame::Delete { seq: 0, key: b"b" }), // absent
        wire(Frame::Delete { seq: 0, key: b"a" }),
        wire(put(0, b"b")),
    ]
    .concat();
    let live = [
        wire(Frame::Delete { seq: 2, key: b"a" }),
        wire(put(3, b"b")),
    ]
    .concat();
    for invalid in [
        vec![0; HEADER],
        wire(Frame::Ready { head: 0 }),
        vec![4; HEADER],
        wire(put(1, b"x")),
        wire(put(0, b"xx")), // oversized even when fragmented
    ] {
        let input = [
            &valid[..],
            &invalid,
            &wire(Frame::Delete { seq: 0, key: b"b" }),
        ]
        .concat();
        for split in 1..=input.len() {
            let mut slots = [Slot::EMPTY];
            let mut history = [0; LIMIT * 3];
            let mut topic = Topic::new(&mut slots, std::alloc::System, 2, &mut history, 0).unwrap();
            let mut stream = topic.subscribe();
            topic.read(&mut stream, &mut [0; HEADER]).unwrap();
            let socket = Transport {
                input: &input,
                ..Transport::default()
            };
            let mut publisher = Publisher::with_io(socket, input.len(), LIMIT).unwrap();
            let mut open = true;
            for step in 0..10 {
                for kind in [io::ErrorKind::Interrupted, io::ErrorKind::WouldBlock] {
                    let used = publisher.state.input().len();
                    let outstanding = publisher.state.pending().to_vec();
                    let progress = publisher.last;
                    let unread = publisher.socket.input;
                    let sent = publisher.socket.sent.len();
                    publisher.socket.fault = Some(kind);
                    assert!(publisher.service(&mut topic, split));
                    assert_eq!(publisher.state.input().len(), used);
                    assert_eq!(publisher.state.pending(), outstanding);
                    assert_eq!(publisher.last, progress);
                    assert_eq!(publisher.socket.input, unread);
                    assert_eq!(publisher.socket.sent.len(), sent);
                }
                let budget = if step == 0 { split } else { input.len() };
                open = publisher.service(&mut topic, budget);
                if !open {
                    break;
                }
            }
            assert!(!open);
            assert_eq!(publisher.socket.sent, [0, 1, 0, 0, 0], "split {split}");
            let mut observed = Vec::new();
            while topic.has_pending(&stream).unwrap() {
                let mut out = [0; LIMIT];
                let n = topic.read(&mut stream, &mut out).unwrap();
                observed.extend_from_slice(&out[..n]);
            }
            assert_eq!(observed, live);
            let mut snapshot = topic.subscribe();
            let mut out = [0; LIMIT];
            let n = topic.read(&mut snapshot, &mut out).unwrap();
            assert_eq!(&out[..n], wire(put(3, b"b")));
            let n = topic.read(&mut snapshot, &mut out).unwrap();
            assert_eq!(&out[..n], wire(Frame::Ready { head: 3 }));
        }
    }
}

#[test]
fn failed_ack_write_never_repeats_or_rolls_back_a_command() {
    let command = wire(put(0, b"a"));
    for fault in [
        None,
        Some(io::ErrorKind::BrokenPipe),
        Some(io::ErrorKind::ConnectionReset),
    ] {
        let mut slots = [Slot::EMPTY];
        let mut history = [0; HEADER + 2];
        let mut topic = Topic::new(&mut slots, std::alloc::System, 2, &mut history, 0).unwrap();
        let mut stream = topic.subscribe();
        topic.read(&mut stream, &mut [0; HEADER]).unwrap();
        let socket = Transport {
            input: &command,
            ..Transport::default()
        };
        let mut publisher = Publisher::with_io(socket, command.len(), command.len()).unwrap();
        assert!(publisher.service(&mut topic, command.len()));
        publisher.socket.fault = fault;
        publisher.socket.write_zero = fault.is_none();
        assert!(!publisher.service(&mut topic, command.len()));
        assert!(publisher.socket.sent.is_empty());
        let mut buf = [0; HEADER + 2];
        let n = topic.read(&mut stream, &mut buf).unwrap();
        assert_eq!(&buf[..n], wire(put(1, b"a")));
    }
}
