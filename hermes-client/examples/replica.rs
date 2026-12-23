//! Keep running while a trusted replacement starts on the same service.
use hermes_client::{Client, Phase, Replica};
use std::{error::Error, time::Duration};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let replica = Replica {
        discovery_timeout: Duration::from_secs(30),
        ..Replica::default()
    };
    let state = Client::default().subscribe_with_replica(replica).await?;
    loop {
        let status = state.status();
        println!("{status:?}");
        if status.phase == Phase::Terminal {
            break;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    state.close().await?;
    Ok(())
}
