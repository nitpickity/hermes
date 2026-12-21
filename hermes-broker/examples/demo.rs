//! One broker, one publisher and two independent subscribers on loopback.
mod support;
use hermes_broker::{now, serve};
use hermes_client::{Ack, Batch, Subscriber};
use hermes_core::{Slot, Topic};
use std::io::{self, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::time::Duration;
use support::{Reader, invalid};

fn publish(socket: &mut TcpStream, batch: Batch<'_>) -> io::Result<()> {
    let (bytes, mut replies) = batch.finish();
    let unknown =
        |e: io::Error, n: usize| io::Error::new(e.kind(), format!("{e}, unknown outcomes = {n}"));
    socket
        .write_all(bytes)
        .map_err(|e| unknown(e, replies.pending()))?;
    let mut rejected = false;
    while replies.pending() > 0 {
        let mut byte = [0];
        socket
            .read_exact(&mut byte)
            .map_err(|e| unknown(e, replies.pending()))?;
        rejected |= replies
            .accept(byte[0])
            .map_err(|e| unknown(invalid(e), replies.pending()))?
            == Ack::Rejected;
    }
    if rejected {
        return Err(io::Error::other("publication rejected"));
    }
    Ok(())
}

struct Client<'a> {
    name: &'static str,
    reader: Reader,
    subscriber: Subscriber<'a>,
}

fn main() -> io::Result<()> {
    let incoming = TcpListener::bind("127.0.0.1:0")?;
    let outgoing = TcpListener::bind("127.0.0.1:0")?;
    let address = outgoing.local_addr()?;
    let mut writer = TcpStream::connect(incoming.local_addr()?)?;
    let timeout = Some(Duration::from_secs(3));
    writer.set_read_timeout(timeout)?;
    writer.set_write_timeout(timeout)?;
    let mut slots = [Slot::default(); 8];
    let mut bytes = [0; 256];
    let mut history = [0; 128];
    let mut topic = Topic::new(&mut slots, &mut bytes, &mut history, now()).map_err(invalid)?;
    std::thread::scope(|scope| {
        let (stop, rx) = std::sync::mpsc::channel::<()>();
        let server = scope.spawn(move || {
            serve(incoming, outgoing, &mut topic, || {
                matches!(rx.try_recv(), Err(std::sync::mpsc::TryRecvError::Empty))
            })
        });
        let expiry = now().saturating_add(60);
        let mut buf = [0; 128];
        let mut batch = Batch::new(&mut buf);
        batch.put(b"a", b"old", expiry).map_err(invalid)?;
        batch.put(b"a", b"new", expiry).map_err(invalid)?;
        publish(&mut writer, batch)?;

        let mut stores = [([Slot::default(); 16], [0; 512]); 2];
        let mut clients = Vec::new();
        for (name, (slots, bytes)) in ["Alice", "Bob"].into_iter().zip(&mut stores) {
            let socket = TcpStream::connect(address)?;
            socket.set_read_timeout(timeout)?;
            let mut reader = Reader::new(socket);
            let mut subscriber = Subscriber::new(slots, bytes, 0).map_err(invalid)?;
            while !subscriber.is_live() {
                reader.read(&mut subscriber)?;
            }
            assert_eq!(subscriber.head(), Some(2));
            assert_eq!(subscriber.get(b"a"), Some(&b"new"[..]));
            clients.push(Client {
                name,
                reader,
                subscriber,
            });
        }
        let mut batch = Batch::new(&mut buf);
        batch.put(b"c", b"live", expiry).map_err(invalid)?;
        batch.delete(b"a").map_err(invalid)?;
        publish(&mut writer, batch)?;
        for Client {
            name,
            mut reader,
            mut subscriber,
        } in clients
        {
            while subscriber.head() != Some(4) {
                reader.read(&mut subscriber)?;
            }
            assert_eq!(subscriber.get(b"c"), Some(&b"live"[..]));
            assert_eq!(subscriber.get(b"a"), None);
            println!("{name}: snapshot a=new @2, live c=live @3, delete a @4");
        }
        drop(stop);
        server
            .join()
            .map_err(|_| io::Error::other("broker thread failed"))?
    })
}

#[test]
fn broker_and_clients_interoperate() {
    main().unwrap();
}

#[test]
fn disconnect_after_one_reply_leaves_one_unknown_outcome() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut writer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (mut peer, _) = listener.accept().unwrap();
    let timeout = Some(Duration::from_secs(3));
    writer.set_read_timeout(timeout).unwrap();
    peer.set_read_timeout(timeout).unwrap();
    std::thread::scope(|scope| {
        scope.spawn(move || {
            peer.read_exact(&mut [0; 2 * hermes_core::HEADER]).unwrap();
            peer.write_all(&[0]).unwrap();
        });
        let mut buf = [0; 2 * hermes_core::HEADER];
        let mut batch = Batch::new(&mut buf);
        batch.delete(b"").unwrap();
        batch.delete(b"").unwrap();
        let err = publish(&mut writer, batch).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
        assert!(err.to_string().contains("unknown outcomes = 1"));
    });
}

#[test]
fn broken_resync_cannot_publish_the_partial_view() {
    use hermes_core::{Entry, Frame, HEADER};
    for malformed in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut writer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (socket, _) = listener.accept().unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let mut reader = Reader::new(socket);
        let mut slots = [Slot::default(); 2];
        let mut bytes = [0; 4];
        let mut client = Subscriber::new(&mut slots, &mut bytes, 0).unwrap();
        let put = |seq, key| {
            Frame::Put(Entry {
                key,
                value: b"v",
                expires_at: u64::MAX,
                seq,
            })
        };
        for frame in [
            put(1, b"a"),
            Frame::Ready { head: 1 },
            Frame::Resync,
            put(2, b"b"),
        ] {
            let mut out = [0; HEADER + 2];
            let n = frame.encode_into(&mut out).unwrap();
            writer.write_all(&out[..n]).unwrap();
        }
        if malformed {
            writer.write_all(&[0; HEADER]).unwrap();
        }
        drop(writer);
        let error = loop {
            if let Err(error) = reader.read(&mut client) {
                break error;
            }
        };
        let expected = if malformed {
            io::ErrorKind::InvalidData
        } else {
            io::ErrorKind::UnexpectedEof
        };
        assert_eq!(error.kind(), expected);
        assert_eq!(
            client.apply(Frame::Ready { head: 2 }),
            Err(hermes_client::Error::Disconnected)
        );
        assert_eq!(client.head(), Some(1));
        assert_eq!(client.get(b"a"), Some(&b"v"[..]));
        assert_eq!(client.get(b"b"), None);
    }
}
