use hermes_demo::{now, serve};
use hermes_transfer::{Entry, Fanout, Frame, HEADER, Log, Slot};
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
    let tx = Fanout::new(log, &mut ring).unwrap();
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
