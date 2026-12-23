//! Consume the initial snapshot and one live update. The caller owns expiry,
//! storage and any checkpoint it uses with stream_from().
use hermes_client::{Client, Error, Event};
use tokio_stream::StreamExt;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Error> {
    let client = Client::default();
    let mut events = client.stream().await?;
    let mut ready = false;
    while let Some(event) = events.next().await {
        match event? {
            Event::Ready { head } => {
                println!("snapshot through {head}");
                ready = true;
                continue;
            }
            Event::Put {
                seq,
                key,
                value,
                expires_at,
            } => {
                println!(
                    "put {seq} {:?}, {} bytes, expires at {expires_at}",
                    String::from_utf8_lossy(&key),
                    value.len()
                );
            }
            Event::Delete { seq, key } => {
                println!("delete {seq} {:?}", String::from_utf8_lossy(&key))
            }
        }
        if ready {
            break;
        }
    }
    Ok(())
}
