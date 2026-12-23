use super::*;
use crate::managed::{Backoff, Shared};
use hermes_core::client::SELECT_DONOR;
use tokio::io::AsyncReadExt;

/// Volunteer a managed view for recovery on the subscription service.
/// Each successful join binds the view to the broker's current generation.
/// Use only with a trusted broker and trusted donors.
#[derive(Clone, Debug)]
pub struct Replica {
    /// Time to find the broker, offer the view and be selected.
    pub discovery_timeout: Duration,
    /// Time to send the entire selected snapshot, including EOF.
    pub transfer_timeout: Duration,
}

impl Default for Replica {
    fn default() -> Self {
        Self {
            discovery_timeout: Duration::from_secs(5),
            transfer_timeout: Duration::from_secs(30),
        }
    }
}

impl Replica {
    pub(super) fn validate(&self) -> Result<(), Error> {
        validate_timeout(self.discovery_timeout)?;
        validate_timeout(self.transfer_timeout)
    }

    pub(super) async fn offer(
        &self,
        client: &Client,
        generation: u128,
        shared: &Shared,
        mut bytes: Vec<u8>,
    ) -> Result<(), Error> {
        let header = shared
            .lock()
            .sub()?
            .recovery()
            .ok_or(Error::Unavailable)?
            .offer(generation);
        let mut socket = timeout(self.discovery_timeout, async {
            let mut backoff = Backoff::default();
            let mut socket = loop {
                match client.connect(&client.subscribe).await {
                    Ok((socket, _)) => break socket,
                    Err(e) if e.transient() => backoff.wait().await,
                    Err(e) => return Err(e),
                }
            };
            send(&mut socket, &header).await?;
            if socket.read_u8().await? != SELECT_DONOR {
                return Err(Error::Protocol(WireError::InvalidHeader));
            }
            Ok(socket)
        })
        .await??;

        timeout(self.transfer_timeout, async {
            let mut encoder = client.compression.encoder()?;
            let mut cursor = shared
                .lock()
                .sub()?
                .recovery()
                .ok_or(Error::Unavailable)?
                .cursor();
            loop {
                let n = {
                    let view = shared.lock();
                    let donor = view.sub()?.recovery().ok_or(Error::Unavailable)?;
                    let Some(frame) = donor.next_frame(&mut cursor).map_err(Error::Protocol)?
                    else {
                        break;
                    };
                    frame.encode_into(&mut bytes).map_err(Error::Protocol)?
                };
                // The lock covers just one copy. Compression and all waiting
                // happen outside it. Use the disconnected reader's buffer.
                send(&mut socket, encoder.encode(&bytes[..n])?).await?;
            }
            socket.shutdown().await?;
            Ok(())
        })
        .await?
    }
}
