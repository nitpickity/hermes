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
    let mut slots = [Slot::default()];
    let mut arena = [0; 2];
    let mut ring = [0; HEADER + 2];
    let topic = Topic::new(&mut slots, &mut arena, &mut ring, now()).unwrap();
    std::thread::scope(|scope| {
        let (stop, running) = mpsc::channel::<()>();
        let server = scope.spawn(move || {
            serve(publishers, subscribers, topic, || {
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
        let mut resync = [0; HEADER];
        Frame::Resync.encode(&mut resync).unwrap();
        for (bad, truncated) in [
            (&[0; HEADER][..], false),
            (&ready[..], false),
            (&resync[..], false),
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
    let mut slots = vec![Slot::default(); SCAN_STEPS];
    let mut arena = vec![0; SCAN_STEPS * 4];
    let mut ring = [0; HEADER + 4];
    let mut log = Log::new(&mut slots, &mut arena, 0).unwrap();
    for i in 0..SCAN_STEPS as u32 {
        log.put(&i.to_be_bytes(), b"", 9).unwrap();
    }
    let mut topic = Topic::from_log(log, &mut ring).unwrap();
    let mut image = SharedSnapshot::new(&topic).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let join = || {
        let client = connect(listener.local_addr().unwrap());
        let (socket, _) = listener.accept().unwrap();
        (Subscriber::new(socket, Position::Snapshot(0)), client)
    };
    let (mut early, mut first) = join();
    image.step(&topic).unwrap();
    assert!(!image.subscription.is_ready());
    assert_eq!(image.used, SCAN_STEPS * (HEADER + 4));
    early.write_snapshot(Some(&image), SNAPSHOT_CHUNK).unwrap();
    assert!(matches!(early.position, Position::Snapshot(n) if n == image.used));

    let (mut late, mut second) = join();
    topic.delete(&0u32.to_be_bytes()).unwrap();
    image.step(&topic).unwrap();
    assert_eq!(image.used, image.limit);
    assert!(image.subscription.is_ready());
    topic.delete(&1u32.to_be_bytes()).unwrap();
    for (peer, client) in [(&mut early, &mut first), (&mut late, &mut second)] {
        peer.write_snapshot(Some(&image), SNAPSHOT_CHUNK).unwrap();
        assert!(matches!(peer.position, Position::Live(_)));
        peer.write_resumable(
            &topic,
            None,
            SNAPSHOT_CHUNK,
            &mut Vec::with_capacity(HEADER + 4),
        )
        .unwrap();
        let mut wire = vec![0; image.used + HEADER + 4];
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
    let mut slots = [Slot::default()];
    let mut arena = vec![0; SNAPSHOT_CHUNK + 1];
    let mut ring = [0; HEADER];
    let mut log = Log::new(&mut slots, &mut arena, 0).unwrap();
    let value = vec![42; SNAPSHOT_CHUNK];
    log.put(b"a", &value, 9).unwrap();
    let topic = Topic::from_log(log, &mut ring).unwrap();
    let mut image = SharedSnapshot::new(&topic).unwrap();
    image.step(&topic).unwrap();
    assert_eq!(image.used, 0);
    image.step(&topic).unwrap();
    let (frame, ready) = Frame::decode(&image.bytes[..image.used]).unwrap().unwrap();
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
        let mut slots = [Slot::default(); 3];
        let mut arena = [0; 6];
        let mut ring = [0; HEADER + 2];
        let topic = Topic::new(&mut slots, &mut arena, &mut ring, now()).unwrap();
        std::thread::scope(|scope| {
            let (stop, rx) = mpsc::channel::<()>();
            let server = scope.spawn(move || {
                FAIL_RESERVATION.set(Some(1));
                let running = || matches!(rx.try_recv(), Err(TryRecvError::Empty));
                broker::serve_ready(
                    publishers,
                    subscribers,
                    topic,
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
            assert_eq!(rejected.read(&mut [0]).unwrap(), 0);
            publish(3, b"c");
            let mut fresh = connect(addr);
            for (seq, key) in [(1, b"a"), (2, b"b"), (3, b"c")] {
                read_frame(&mut fresh, put(seq, key));
            }
            read_frame(&mut fresh, Frame::Ready { head: 3 });
            drop(stop);
            server.join().unwrap().unwrap();
        });
    }
}
