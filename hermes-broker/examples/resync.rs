//! Follow a trusted broker with the default slot, arena and frame limits.
mod support;
use hermes_client::Subscriber;
use hermes_core::Slot;
use std::{io, net::TcpStream, time::Duration};
use support::{Reader, invalid};

fn main() -> io::Result<()> {
    let addr = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:7701".to_owned());
    let mut slots = vec![Slot::default(); 2 * 100_000];
    let mut arena = vec![0; 2 * (64 << 20)];
    let mut subscriber = Subscriber::new(&mut slots, &mut arena, 0).map_err(invalid)?;
    let socket = TcpStream::connect(addr)?;
    socket.set_read_timeout(Some(Duration::from_secs(1)))?;
    let mut reader = Reader::new(socket);
    loop {
        match reader.read(&mut subscriber) {
            Ok(Some(head)) => {
                println!("Ready({head}), {} keys currently visible", subscriber.len())
            }
            Ok(None) => {}
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::WouldBlock
                        | io::ErrorKind::TimedOut
                        | io::ErrorKind::Interrupted
                ) =>
            {
                continue;
            }
            Err(e) => return Err(e),
        }
    }
}
