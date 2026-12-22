//! Follow a trusted broker with the default slot, live byte and frame limits.
#[path = "../../hermes-client/examples/support/mod.rs"]
pub mod support;
use hermes_client::Subscriber;
use hermes_core::Slot;
use std::{io, net::TcpStream, time::Duration};
use support::{Reader, invalid};

fn main() -> io::Result<()> {
    let addr = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:7701".to_owned());
    let mut slots = (0..2 * 100_000).map(|_| Slot::EMPTY).collect::<Vec<_>>();
    let mut subscriber =
        Subscriber::new(&mut slots, std::alloc::System, 2 * (64 << 20), 0).map_err(invalid)?;
    let socket = TcpStream::connect(addr)?;
    socket.set_read_timeout(Some(Duration::from_secs(1)))?;
    let mut reader = Reader::new(socket);
    loop {
        match reader.read(&mut subscriber) {
            Ok(Some(head)) => {
                println!("Ready({head}), {} keys currently visible", subscriber.len())
            }
            Ok(None) => {}
            Err(e) if support::retryable(&e) => continue,
            Err(e) => return Err(e),
        }
    }
}
