use hermes_broker::{now, serve};
use hermes_core::{Entry, Frame, HEADER, Log, Slot, Topic};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::time::Duration;

#[test]
fn reconnect_after_rotation_preserves_existing_readers() {
    let publishers = TcpListener::bind("127.0.0.1:0").unwrap();
    let subscribers = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = subscribers.local_addr().unwrap();
    let connect = || {
        let mut s = TcpStream::connect(address).unwrap();
        s.write_all(&[0; 8]).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
        s
    };
    let mut writer = TcpStream::connect(publishers.local_addr().unwrap()).unwrap();
    writer
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    let mut slots = [Slot::EMPTY];
    let mut ring = [0; HEADER + 2];
    let mut topic = Topic::new(&mut slots, std::alloc::System, 4, &mut ring, now()).unwrap();
    std::thread::scope(|scope| {
        let (stop, rx) = std::sync::mpsc::channel::<()>();
        scope.spawn(move || {
            serve(publishers, subscribers, &mut topic, || {
                rx.try_recv()
                    .is_err_and(|e| e == std::sync::mpsc::TryRecvError::Empty)
            })
            .unwrap()
        });
        let mut live = connect();
        let mut ready = [0; HEADER];
        live.read_exact(&mut ready).unwrap();
        assert_eq!(
            Frame::decode(&ready).unwrap().unwrap().0,
            Frame::Ready { head: 0 }
        );
        let mut ack = [0; 1];
        let mut update = [0; HEADER + 2];
        let expires_at = now() + 60;
        for seq in 1..=5 {
            let value = [seq as u8];
            let mut entry = Entry {
                key: b"a",
                value: &value,
                seq: 0,
                expires_at,
            };
            for part in Frame::Put(entry).encode(&mut [0; HEADER]).unwrap() {
                writer.write_all(part).unwrap();
            }
            writer.read_exact(&mut ack).unwrap();
            assert_eq!(ack, [0]);
            live.read_exact(&mut update).unwrap();
            entry.seq = seq;
            assert_eq!(
                Frame::decode(&update).unwrap().unwrap().0,
                Frame::Put(entry)
            );
            if seq % 2 == 0 {
                let mut late = connect();
                let mut image = [0; HEADER + 2];
                late.read_exact(&mut image).unwrap();
                assert_eq!(image, update);
                late.read_exact(&mut ready).unwrap();
                assert_eq!(
                    Frame::decode(&ready).unwrap().unwrap().0,
                    Frame::Ready { head: seq }
                );
            }
        }
        drop(stop);
    });
}

#[test]
fn stalled_socket_does_not_hold_up_a_shared_join_or_live_delivery() {
    let publishers = TcpListener::bind("127.0.0.1:0").unwrap();
    let subscribers = TcpListener::bind("127.0.0.1:0").unwrap();
    let connect = |listener: &TcpListener| {
        let socket = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        socket
    };
    let mut slow = connect(&subscribers);
    let mut fast = connect(&subscribers);
    slow.write_all(&[0; 8]).unwrap();
    fast.write_all(&[0; 8]).unwrap();
    let mut writer = connect(&publishers);
    // Leave the first socket unread for a 16 MiB image and one live mutation.
    const KEYS: usize = 256;
    const SIZE: usize = hermes_broker::MAX_FRAME - HEADER - 4;
    let mut slots = (0..KEYS).map(|_| Slot::EMPTY).collect::<Vec<_>>();
    let mut ring = [0; HEADER + 4];
    let mut log = Log::new(&mut slots, std::alloc::System, KEYS * (SIZE + 4), now()).unwrap();
    let value = vec![42; SIZE];
    for key in 0..KEYS as u32 {
        log.put(&key.to_be_bytes(), &value, u64::MAX).unwrap();
    }
    let mut topic = Topic::from_log(log, &mut ring).unwrap();
    let read_snapshot = |client: &mut TcpStream| {
        let mut buf = vec![0; hermes_broker::MAX_FRAME];
        for key in 0..KEYS as u32 {
            client.read_exact(&mut buf).unwrap();
            assert!(matches!(Frame::decode(&buf).unwrap(),
                Some((Frame::Put(e), [])) if e.seq == key as u64 + 1 && e.key == key.to_be_bytes() && e.value == value));
        }
        client.read_exact(&mut buf[..HEADER]).unwrap();
        assert_eq!(
            Frame::decode(&buf[..HEADER]),
            Ok(Some((Frame::Ready { head: KEYS as u64 }, &[][..])))
        );
    };
    std::thread::scope(|scope| {
        let (stop, running) = std::sync::mpsc::channel::<()>();
        let server = scope.spawn(move || {
            serve(publishers, subscribers, &mut topic, || {
                matches!(
                    running.try_recv(),
                    Err(std::sync::mpsc::TryRecvError::Empty)
                )
            })
        });
        read_snapshot(&mut fast);
        let key = 0u32.to_be_bytes();
        for part in (Frame::Delete { seq: 0, key: &key })
            .encode(&mut [0; HEADER])
            .unwrap()
        {
            writer.write_all(part).unwrap();
        }
        let mut ack = [1];
        writer.read_exact(&mut ack).unwrap();
        assert_eq!(ack, [0]);
        let mut live = [0; HEADER + 4];
        fast.read_exact(&mut live).unwrap();
        assert_eq!(
            Frame::decode(&live),
            Ok(Some((
                Frame::Delete {
                    seq: KEYS as u64 + 1,
                    key: &key
                },
                &[][..]
            )))
        );
        read_snapshot(&mut slow);
        let mut tail = [0; HEADER + 4];
        slow.read_exact(&mut tail).unwrap();
        assert_eq!(tail, live);
        drop(stop);
        server.join().unwrap().unwrap();
    });
}

#[test]
fn reconnect_replays_only_changes_and_refuses_a_lost_removal() {
    let incoming = TcpListener::bind("127.0.0.1:0").unwrap();
    let outgoing = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = outgoing.local_addr().unwrap();
    let connect = |after: u64| {
        let mut socket = TcpStream::connect(address).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        for byte in after.to_be_bytes() {
            socket.write_all(&[byte]).unwrap();
        }
        socket
    };
    let mut writer = TcpStream::connect(incoming.local_addr().unwrap()).unwrap();
    writer
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    let mut slots = [Slot::EMPTY; 2];
    let mut history = [0; 16]; // one reference
    let mut topic = Topic::new(&mut slots, std::alloc::System, 4, &mut history, now()).unwrap();
    topic.put(b"a", b"x", u64::MAX).unwrap();
    topic.put(b"b", b"1", u64::MAX).unwrap();
    topic.put(b"b", b"2", u64::MAX).unwrap();
    let mut replica_slots = [Slot::EMPTY; 2];
    let mut replica =
        hermes_core::client::Subscriber::new(&mut replica_slots, std::alloc::System, 4, now())
            .unwrap();
    let receive =
        |socket: &mut TcpStream,
         n: usize,
         view: &mut hermes_core::client::Subscriber<'_, std::alloc::System>| {
            let mut bytes = vec![0; n];
            socket.read_exact(&mut bytes).unwrap();
            let (frame, rest) = Frame::decode(&bytes).unwrap().unwrap();
            assert!(rest.is_empty());
            view.apply(frame).unwrap();
        };
    std::thread::scope(|scope| {
        let (stop, rx) = std::sync::mpsc::channel::<()>();
        scope.spawn(move || {
            serve(incoming, outgoing, &mut topic, || {
                matches!(rx.try_recv(), Err(std::sync::mpsc::TryRecvError::Empty))
            })
            .unwrap()
        });
        // A client stuck halfway through the request must not block others.
        let mut partial = TcpStream::connect(address).unwrap();
        partial.write_all(&[0; 7]).unwrap();
        replica
            .apply(Frame::Put(Entry {
                seq: 1,
                key: b"a",
                value: b"x",
                expires_at: u64::MAX,
            }))
            .unwrap();
        replica.apply(Frame::Ready { head: 1 }).unwrap();
        replica.disconnect();
        let mut resumed = connect(replica.resume().unwrap());
        receive(&mut resumed, HEADER + 2, &mut replica); // only b@3, even after wrap
        receive(&mut resumed, HEADER, &mut replica);
        assert_eq!(replica.head(), Some(3));
        assert_eq!(replica.get(b"a"), Some(b"x".as_slice()));
        assert_eq!(replica.get(b"b"), Some(b"2".as_slice()));
        let mut ack = [1];
        for frame in [
            Frame::Delete { seq: 0, key: b"a" },
            Frame::Put(Entry {
                seq: 0,
                key: b"b",
                value: b"3",
                expires_at: u64::MAX,
            }),
        ] {
            for part in frame.encode(&mut [0; HEADER]).unwrap() {
                writer.write_all(part).unwrap();
            }
            writer.read_exact(&mut ack).unwrap();
            assert_eq!(ack, [0]);
            if matches!(frame, Frame::Delete { .. }) {
                replica.disconnect();
                resumed = connect(replica.resume().unwrap());
                receive(&mut resumed, HEADER + 1, &mut replica);
                receive(&mut resumed, HEADER, &mut replica);
                assert_eq!(replica.head(), Some(4));
                assert_eq!(replica.get(b"a"), None);
            }
        }
        receive(&mut resumed, HEADER + 2, &mut replica);
        assert_eq!(replica.head(), Some(5));
        for invalid in [3, 6] {
            assert_eq!(connect(invalid).read(&mut [0]).unwrap(), 0);
        }
        let mut fresh = connect(0);
        let mut bytes = [0; HEADER * 2 + 2];
        fresh.read_exact(&mut bytes).unwrap();
        let (put, rest) = Frame::decode(&bytes).unwrap().unwrap();
        assert!(matches!(put,Frame::Put(e) if e.seq==5 && e.key==b"b"));
        assert_eq!(
            Frame::decode(rest),
            Ok(Some((Frame::Ready { head: 5 }, &[][..])))
        );
        drop(stop);
    });
}
