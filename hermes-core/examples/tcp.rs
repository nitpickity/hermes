//! Publish one command or watch a key on a trusted broker with default limits.
mod support;
use hermes_core::Slot;
use hermes_core::client::{Batch, Subscriber};
use std::{io, net::TcpStream, time::Duration};
use support::{MAX_FRAME, Reader, invalid, now, publish, retryable};

fn main() -> io::Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let mut buffer = vec![0; MAX_FRAME];
    let mut batch = Batch::new(&mut buffer);
    let address = match args.as_slice() {
        [cmd, key, addr @ ..] if cmd == "watch" && addr.len() <= 1 => {
            return watch(key, addr.first().map_or("127.0.0.1:7701", String::as_str));
        }
        [cmd, key, value, addr @ ..] if cmd == "put" && addr.len() <= 1 => {
            batch
                .put(key.as_bytes(), value.as_bytes(), now().saturating_add(60))
                .map_err(invalid)?;
            addr
        }
        [cmd, key, addr @ ..] if cmd == "delete" && addr.len() <= 1 => {
            batch.delete(key.as_bytes()).map_err(invalid)?;
            addr
        }
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "usage: tcp (put KEY VALUE | delete KEY | watch KEY) [HOST:PORT]",
            ));
        }
    };
    let mut socket = TcpStream::connect(address.first().map_or("127.0.0.1:7700", String::as_str))?;
    let timeout = Some(Duration::from_secs(5));
    socket.set_write_timeout(timeout)?;
    socket.set_read_timeout(timeout)?;
    publish(&mut socket, batch)?;
    println!("accepted");
    Ok(())
}

fn watch(key: &str, address: &str) -> io::Result<()> {
    let mut slots = (0..100_000).map(|_| Slot::EMPTY).collect::<Vec<_>>();
    let mut subscriber =
        Subscriber::new(&mut slots, std::alloc::System, 64 << 20, 0).map_err(invalid)?;
    let socket = TcpStream::connect(address)?;
    socket.set_read_timeout(Some(Duration::from_secs(1)))?;
    let mut reader = Reader::start(socket, 0)?;
    let mut previous = None;
    loop {
        // The reader advances expiry even on an idle timeout.
        let ready = match reader.read(&mut subscriber) {
            Ok(head) => head.is_some(),
            Err(e) if retryable(&e) => false,
            Err(e) => return Err(e),
        };
        if !subscriber.is_live() {
            continue;
        }
        let value = subscriber.get(key.as_bytes());
        if !ready && previous.as_deref() == value {
            continue;
        }
        match value {
            Some(bytes) => println!("{key} = {:?}", String::from_utf8_lossy(bytes)),
            None => println!("{key} is absent"),
        }
        previous = value.map(<[u8]>::to_vec);
    }
}
