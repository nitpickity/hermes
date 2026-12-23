//! Pass the original broker's hexadecimal generation and a recovery port.
//! Keep running while a trusted replacement starts on that loopback port.
use hermes_client::{Client, Phase, Replica};
use std::{env, error::Error, net::Ipv4Addr, time::Duration};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let mut args = env::args().skip(1);
    let generation = u128::from_str_radix(&args.next().ok_or("missing generation")?, 16)?;
    let port = args.next().ok_or("missing recovery port")?.parse::<u16>()?;
    let mut replica = Replica::new(generation, (Ipv4Addr::LOCALHOST, port).into());
    replica.discovery_timeout = Duration::from_secs(30);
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
