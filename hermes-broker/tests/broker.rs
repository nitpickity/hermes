use hermes_broker::{now, serve};
use hermes_core::{Entry, Fanout, Frame, HEADER, Log, Ring, Slot};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::time::Duration;

#[test]
fn reconnect_after_rotation_preserves_existing_readers() {
    let publishers = TcpListener::bind("127.0.0.1:0").unwrap();
    let subscribers = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = subscribers.local_addr().unwrap();
    let connect = || {
        let s = TcpStream::connect(address).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
        s
    };
    let mut writer = TcpStream::connect(publishers.local_addr().unwrap()).unwrap();
    writer
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    let mut slots = [Slot::default()];
    let mut arena = [0; 4];
    let mut ring = [0; HEADER + 2];
    let log = Log::new(&mut slots, &mut arena, now()).unwrap();
    let tx = Fanout::new(log, Ring::new(&mut ring).unwrap());
    std::thread::scope(|scope| {
        let (stop, rx) = std::sync::mpsc::channel::<()>();
        scope.spawn(move || {
            serve(publishers, subscribers, tx, || {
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
    let mut writer = connect(&publishers);
    // Leave the first socket unread for a 16 MiB image and one live mutation.
    const KEYS: usize = 256;
    const SIZE: usize = hermes_broker::MAX_FRAME - HEADER - 4;
    let mut slots = vec![Slot::default(); KEYS];
    let mut arena = vec![0; KEYS * (SIZE + 4)];
    let mut ring = [0; HEADER + 4];
    let mut log = Log::new(&mut slots, &mut arena, now()).unwrap();
    let value = vec![42; SIZE];
    for key in 0..KEYS as u32 {
        log.put(&key.to_be_bytes(), &value, u64::MAX).unwrap();
    }
    let tx = Fanout::new(log, Ring::new(&mut ring).unwrap());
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
            serve(publishers, subscribers, tx, || {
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
