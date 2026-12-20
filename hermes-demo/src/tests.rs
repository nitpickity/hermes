use super::*;
use hermes_core::Entry;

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
fn acceptor_failure_does_not_stop_the_topic() {
    for panic in [false, true] {
        let publishers = TcpListener::bind("127.0.0.1:0").unwrap();
        let subscribers = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut writer = connect(publishers.local_addr().unwrap());
        let address = subscribers.local_addr().unwrap();
        let mut live = connect(address);
        let mut slots = [Slot::default(); 2];
        let mut arena = [0; 4];
        let mut ring = [0; HEADER + 2];
        let log = Log::new(&mut slots, &mut arena, now()).unwrap();
        let tx = Fanout::new(log, Ring::new(&mut ring).unwrap());
        std::thread::scope(|scope| {
            let (stop, running) = mpsc::channel::<()>();
            let (fail, failure) = mpsc::sync_channel::<()>(0);
            let listener = &subscribers;
            let server = scope.spawn(move || {
                serve_with_acceptor(
                    publishers,
                    listener,
                    tx,
                    || matches!(running.try_recv(), Err(TryRecvError::Empty)),
                    move |listener| {
                        if failure.try_recv().is_ok() {
                            if panic {
                                panic!("injected acceptor panic");
                            }
                            return Err(io::ErrorKind::PermissionDenied.into());
                        }
                        listener.accept()
                    },
                )
            });

            let put = |seq, key| {
                Frame::Put(Entry {
                    seq,
                    key,
                    value: b"v",
                    expires_at: u64::MAX,
                })
            };
            let mut publish = |key| {
                for part in put(0, key).encode(&mut [0; HEADER]).unwrap() {
                    writer.write_all(part).unwrap();
                }
                let mut ack = [1];
                writer.read_exact(&mut ack).unwrap();
                assert_eq!(ack, [0]);
            };

            read_frame(&mut live, Frame::Ready { head: 0 });
            publish(b"a");
            read_frame(&mut live, put(1, b"a"));
            // Rendezvous before connecting so only the writer can admit this reader.
            fail.send(()).unwrap();
            let mut late = connect(address);
            read_frame(&mut late, Frame::Ready { head: 0 });
            read_frame(&mut late, put(1, b"a"));
            publish(b"b");
            for reader in [&mut live, &mut late] {
                read_frame(reader, put(2, b"b"));
            }

            // The first update has left the ring. It must still be in the log.
            let mut fresh = connect(address);
            read_frame(&mut fresh, put(1, b"a"));
            read_frame(&mut fresh, put(2, b"b"));
            read_frame(&mut fresh, Frame::Ready { head: 2 });
            drop(stop);
            let error = server.join().unwrap().unwrap_err();
            assert_eq!(
                error.kind(),
                if panic {
                    io::ErrorKind::Other
                } else {
                    io::ErrorKind::PermissionDenied
                }
            );
        });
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
    let log = Log::new(&mut slots, &mut arena, now()).unwrap();
    let tx = Fanout::new(log, Ring::new(&mut ring).unwrap());
    std::thread::scope(|scope| {
        let (stop, running) = mpsc::channel::<()>();
        let server = scope.spawn(move || {
            serve(publishers, subscribers, tx, || {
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
        for (bad, truncated) in [
            (&[0; HEADER][..], false),
            (&ready[..], false),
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
    let mut tx = Fanout::new(log, Ring::new(&mut ring).unwrap());
    let mut image = Snapshot::new(&tx).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let join = || {
        let client = connect(listener.local_addr().unwrap());
        let (socket, _) = listener.accept().unwrap();
        (
            Subscriber {
                socket,
                progress: Instant::now(),
                position: Position::Snapshot(0),
            },
            client,
        )
    };
    let (mut early, mut first) = join();
    image.step(&tx).unwrap();
    assert!(image.join.live().is_none());
    assert_eq!(image.used, SCAN_STEPS * (HEADER + 4));
    early.step(&tx, Some(&image)).unwrap();
    assert!(matches!(early.position, Position::Snapshot(n) if n == image.used));

    let (mut late, mut second) = join();
    tx.remove(&0u32.to_be_bytes()).unwrap();
    image.step(&tx).unwrap();
    assert_eq!(image.used, image.limit);
    assert!(image.join.live().is_some());
    tx.remove(&1u32.to_be_bytes()).unwrap();
    for (peer, client) in [(&mut early, &mut first), (&mut late, &mut second)] {
        peer.step(&tx, Some(&image)).unwrap();
        assert!(matches!(peer.position, Position::Live(_)));
        peer.step(&tx, None).unwrap();
        let mut wire = vec![0; image.used + HEADER + 4];
        client.read_exact(&mut wire).unwrap();
        let mut input = wire.as_slice();
        let mut cursor = hermes_core::Cursor::default();
        for seq in 1..=SCAN_STEPS as u64 {
            let (frame, rest) = Frame::decode(input).unwrap().unwrap();
            assert!(matches!(frame, Frame::Put(e) if e.seq == seq));
            cursor.accept(frame).unwrap();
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
            cursor.accept(frame).unwrap();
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
    let tx = Fanout::new(log, Ring::new(&mut ring).unwrap());
    let mut image = Snapshot::new(&tx).unwrap();
    image.step(&tx).unwrap();
    assert_eq!(image.used, 0);
    image.step(&tx).unwrap();
    let (frame, ready) = Frame::decode(&image.bytes[..image.used]).unwrap().unwrap();
    assert!(matches!(frame, Frame::Put(e) if e.value == value));
    assert_eq!(
        Frame::decode(ready),
        Ok(Some((Frame::Ready { head: 1 }, &[][..])))
    );
}
