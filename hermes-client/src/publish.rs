use super::*;
use hermes_core::client;
use hermes_transport::Encoder;
use tokio::io::AsyncReadExt;

/// An ordered session with at most one outstanding batch. An interrupted or
/// cancelled send closes the session. Open a new publisher to continue.
pub struct Publisher {
    socket: Option<Socket>,
    encoder: Encoder,
    bytes: Vec<u8>,
    frame: usize,
    timeout: Duration,
}

impl Client {
    pub async fn publisher(&self) -> Result<Publisher, Error> {
        self.validate()?;
        let bytes = buffer(self.batch)?;
        let encoder = self.compression.encoder()?;
        let (socket, _) = self.connect(&self.publish).await?;
        Ok(Publisher {
            socket: Some(socket),
            bytes,
            encoder,
            frame: self.frame,
            timeout: self.publish_timeout,
        })
    }
}

impl Publisher {
    /// Start a batch. Dropping it before sending has no effect.
    pub fn batch(&mut self) -> Batch<'_> {
        Batch {
            socket: &mut self.socket,
            encoder: &mut self.encoder,
            commands: client::Batch::new(&mut self.bytes),
            frame: self.frame,
            timeout: self.timeout,
        }
    }

    /// Publish with the maximum Unix deadline. Success means acceptance in RAM.
    pub async fn put(&mut self, key: &[u8], value: &[u8]) -> Result<(), Error> {
        self.put_until(key, value, u64::MAX).await
    }

    /// Use an absolute Unix deadline in seconds. A deadline in the past
    /// clears the key and still consumes a publication sequence.
    pub async fn put_until(
        &mut self,
        key: &[u8],
        value: &[u8],
        expires_at: u64,
    ) -> Result<(), Error> {
        let mut batch = self.batch();
        batch.put_until(key, value, expires_at)?;
        batch.single().await
    }

    pub async fn delete(&mut self, key: &[u8]) -> Result<(), Error> {
        let mut batch = self.batch();
        batch.delete(key)?;
        batch.single().await
    }
}

/// Commands are independent. A failed append leaves the prefix intact.
#[must_use]
pub struct Batch<'a> {
    commands: client::Batch<'a>,
    socket: &'a mut Option<Socket>,
    encoder: &'a mut Encoder,
    frame: usize,
    timeout: Duration,
}

impl Batch<'_> {
    pub fn put(&mut self, key: &[u8], value: &[u8]) -> Result<(), Error> {
        self.put_until(key, value, u64::MAX)
    }

    pub fn put_until(&mut self, key: &[u8], value: &[u8], expires_at: u64) -> Result<(), Error> {
        // frame >= HEADER, and the sum of two slice lengths fits usize.
        if key.len() + value.len() > self.frame - HEADER {
            return Err(Error::Protocol(WireError::TooLarge));
        }
        self.commands
            .put(key, value, expires_at)
            .map_err(Error::Protocol)
    }

    pub fn delete(&mut self, key: &[u8]) -> Result<(), Error> {
        if key.len() > self.frame - HEADER {
            return Err(Error::Protocol(WireError::TooLarge));
        }
        self.commands.delete(key).map_err(Error::Protocol)
    }

    async fn single(self) -> Result<(), Error> {
        match self.send().await?.as_slice() {
            [Ack::Accepted] => Ok(()),
            [Ack::Rejected] => Err(Error::Rejected),
            _ => Err(Error::Protocol(WireError::OutOfOrder)),
        }
    }

    /// Send once and return one outcome per command, in order. An
    /// [Error::Interrupted] contains the confirmed prefix and unknown count.
    /// Cancellation loses the report and drops the socket. Never retry
    /// automatically, even if the broker might have seen only a prefix.
    pub async fn send(self) -> Result<Vec<Ack>, Error> {
        let (bytes, mut replies) = self.commands.finish();
        let mut confirmed = Vec::new();
        if bytes.is_empty() {
            return Ok(confirmed);
        }
        confirmed
            .try_reserve_exact(replies.pending())
            .map_err(io::Error::from)?;
        let encoded = self.encoder.encode(bytes)?;
        // Restore the socket only after every reply and the entire write.
        let mut socket = self.socket.take().ok_or(Error::Closed)?;
        let exchange = async {
            let (mut reader, mut writer) = tokio::io::split(&mut socket);
            let drain = async {
                let mut buf = [0; 1024];
                while replies.pending() != 0 {
                    let n = reader.read(&mut buf).await?;
                    if n == 0 {
                        return Err(Error::Disconnected);
                    }
                    for &byte in &buf[..n] {
                        confirmed.push(replies.accept(byte).map_err(Error::Protocol)?);
                    }
                }
                Ok(())
            };
            tokio::try_join!(drain, async {
                send(&mut writer, encoded).await.map_err(Error::Io)
            })?;
            Ok(())
        };
        match timeout(self.timeout, exchange)
            .await
            .map_err(Error::Timeout)
            .and_then(|r| r)
        {
            Ok(()) => {
                *self.socket = Some(socket);
                Ok(confirmed)
            }
            Err(source) => Err(Error::Interrupted {
                confirmed,
                unknown: replies.pending(),
                source: Box::new(source),
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn concurrent_drain_makes_progress_with_one_byte_of_socket_capacity() {
        let (client, mut peer) = tokio::io::duplex(1);
        let mut writer = Publisher {
            socket: Some(Box::new(client)),
            encoder: Encoder::default(),
            bytes: vec![0; HEADER * 100],
            frame: HEADER,
            timeout: Duration::from_secs(3),
        };
        let mut batch = writer.batch();
        for _ in 0..100 {
            batch.delete(b"").unwrap();
        }
        let (outcomes, ()) = tokio::join!(batch.send(), async {
            for _ in 0..100 {
                peer.read_exact(&mut [0; HEADER]).await.unwrap();
                peer.write_all(&[0]).await.unwrap();
            }
        });
        assert_eq!(outcomes.unwrap(), [Ack::Accepted; 100]);
    }
}
