//! Run against a standalone broker on its default ports.
use hermes_client::{Client, Error, Subscription};
use std::time::Duration;
use tokio::time::{sleep, timeout};

const KEY: &[u8] = b"example/temperature";

// Ready can name a cached snapshot. Wait for the live update too.
async fn observe(state: &Subscription, expected: Option<&[u8]>) -> Result<(), Error> {
    timeout(Duration::from_secs(5), async {
        loop {
            let read = state.read(KEY)?;
            if !read.status.is_stale() && read.value.as_deref() == expected {
                match read.value {
                    Some(value) => println!("temperature {}", String::from_utf8_lossy(&value)),
                    None => println!("temperature deleted"),
                }
                return Ok(());
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await?
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Error> {
    let client = Client::default();
    let mut publisher = client.publisher().await?;
    publisher.put(KEY, b"23.5").await?;
    let state = client.subscribe().await?;
    observe(&state, Some(b"23.5")).await?;
    publisher.delete(KEY).await?;
    observe(&state, None).await?;
    state.close().await
}
