use hermes_core::{Entry, Fanout, Frame, HEADER, Log, Ring, Slot};
use hermes_demo::{now, serve};
use std::io::{self, Read, Write};
use std::net::{TcpListener, TcpStream};

fn main() -> io::Result<()> {
    let mut args = std::env::args().skip(1);
    match args.next().as_deref() {
        Some("serve") => hermes_demo::run(
            &args.next().unwrap_or_else(|| "127.0.0.1:7700".into()),
            &args.next().unwrap_or_else(|| "127.0.0.1:7701".into()),
        ),
        None => demo(),
        _ => Err(io::Error::other(
            "usage: hermes-demo [serve [publish_addr subscribe_addr]]",
        )),
    }
}

fn demo() -> io::Result<()> {
    let incoming = TcpListener::bind("127.0.0.1:0")?;
    let outgoing = TcpListener::bind("127.0.0.1:0")?;
    let mut writer = TcpStream::connect(incoming.local_addr()?)?;
    let mut slots = [Slot::default(); 8];
    let mut bytes = [0; 256];
    let mut ring = [0; 128];
    let log = Log::new(&mut slots, &mut bytes, now()).unwrap();
    let tx = Fanout::new(log, Ring::new(&mut ring).unwrap());
    std::thread::scope(|scope| {
        let (stop, rx) = std::sync::mpsc::channel::<()>();
        let address = outgoing.local_addr()?;
        let server = scope.spawn(move || {
            serve(incoming, outgoing, tx, || {
                rx.try_recv()
                    .is_err_and(|e| e == std::sync::mpsc::TryRecvError::Empty)
            })
        });
        let put = |key, value| {
            Frame::Put(Entry {
                seq: 0,
                key,
                value,
                expires_at: now() + 60,
            })
        };
        let mut publish = |frame: Frame<'_>| -> io::Result<()> {
            for part in frame.encode(&mut [0; HEADER]).unwrap() {
                writer.write_all(part)?;
            }
            let mut ack = [1];
            writer.read_exact(&mut ack)?;
            assert_eq!(ack, [0]);
            Ok(())
        };
        publish(put(b"a", b"old"))?;
        publish(put(b"a", b"new"))?;
        let mut alice = TcpStream::connect(address)?;
        let mut bob = TcpStream::connect(address)?;
        for client in [&mut alice, &mut bob] {
            client.set_read_timeout(Some(std::time::Duration::from_secs(3)))?;
            let mut initial = [0; 2 * HEADER + 4];
            client.read_exact(&mut initial)?;
            let (frame, rest) = Frame::decode(&initial).unwrap().unwrap();
            assert!(matches!(frame, Frame::Put(e) if e.seq == 2 && e.value == b"new"));
            assert_eq!(
                Frame::decode(rest),
                Ok(Some((Frame::Ready { head: 2 }, &[][..])))
            );
        }
        publish(put(b"c", b"live"))?;
        publish(Frame::Delete { seq: 0, key: b"a" })?;
        for (name, mut client) in [("Alice", alice), ("Bob", bob)] {
            let mut live = [0; 2 * HEADER + 6];
            client.read_exact(&mut live)?;
            let (frame, rest) = Frame::decode(&live).unwrap().unwrap();
            assert!(matches!(frame, Frame::Put(e) if e.seq == 3 && e.value == b"live"));
            assert_eq!(
                Frame::decode(rest),
                Ok(Some((Frame::Delete { seq: 4, key: b"a" }, &[][..])))
            );
            println!("{name}: snapshot a=new @2, live c=live @3, delete a @4");
        }
        drop(stop);
        server.join().unwrap()
    })
}
