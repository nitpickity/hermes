use super::*;
use crate::managed::{Backoff, Shared};
use hermes_core::client::SELECT_DONOR;
use tokio::io::AsyncReadExt;

/// Opt-in, one-lifetime recovery offer. Bind the generation out of band to
/// the initial subscription and use only a trusted loopback receiver.
/// A new subscription and generation are required to donate again.
#[derive(Clone, Debug)]
pub struct Replica {
    pub generation: u128,
    pub endpoint: SocketAddr,
    /// Time to find the broker, offer the view and be selected.
    pub discovery_timeout: Duration,
    /// Time to send the entire selected snapshot, including EOF.
    pub transfer_timeout: Duration,
}

impl Replica {
    pub fn new(generation: u128, endpoint: SocketAddr) -> Self {
        Self {
            generation,
            endpoint,
            discovery_timeout: Duration::from_secs(5),
            transfer_timeout: Duration::from_secs(30),
        }
    }

    pub(super) fn validate(&self) -> Result<(), Error> {
        if !self.endpoint.ip().is_loopback() || self.endpoint.port() == 0 {
            return Err(Error::Config(
                "recovery requires a loopback address and nonzero port",
            ));
        }
        validate_timeout(self.discovery_timeout)?;
        validate_timeout(self.transfer_timeout)
    }

    pub(super) async fn offer(
        &self,
        client: &Client,
        shared: &Shared,
        mut bytes: Vec<u8>,
    ) -> Result<(), Error> {
        let header = shared
            .lock()
            .sub()?
            .recovery()
            .ok_or(Error::Unavailable)?
            .offer(self.generation);
        let mut socket = timeout(self.discovery_timeout, async {
            let mut backoff = Backoff::default();
            let addr = self.endpoint.to_string();
            let mut socket = loop {
                match client.connect(&addr).await {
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
