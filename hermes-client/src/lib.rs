#![forbid(unsafe_code)]
//! A Tokio client for Hermes. Use [Client::stream] for an application-owned
//! map or [Client::subscribe] for a shared local view. Both use the caller's
//! Tokio runtime with I/O and time enabled.
//!
//! ```no_run
//! # async fn example() -> Result<(), hermes_client::Error> {
//! use hermes_client::Client;
//!
//! let client = Client::default();
//! let mut writer = client.publisher().await?;
//! writer.put(b"temperature", b"23.5").await?;
//! let state = client.subscribe().await?;
//! let value = state.get(b"temperature")?;
//! state.close().await?;
//! # Ok(()) }
//! ```

mod managed;
mod publish;
mod recovery;
mod stream;

pub use hermes_core::{Error as StorageError, WireError, client::Ack};
pub use managed::{Phase, Read, Status, Subscription};
pub use publish::{Batch, Publisher};
pub use recovery::Replica;
pub use stream::{Event, Events};

use hermes_core::{HEADER, Slot};
use hermes_transport::Compression;
use std::alloc::{Layout, System};
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid configuration ({0})")]
    Config(&'static str),
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error("operation timed out")]
    Timeout(#[from] tokio::time::error::Elapsed),
    #[error("wire protocol error ({0:?})")]
    Protocol(WireError),
    #[error("local storage error ({0:?})")]
    Storage(StorageError),
    #[error("broker disconnected")]
    Disconnected,
    #[error("session closed")]
    Closed,
    #[error("no complete view is available")]
    Unavailable,
    #[error("subscriber task failed")]
    TaskFailed,
    #[error("broker rejected the command")]
    Rejected,
    /// Only the prefix has known outcomes. Never blindly resend the suffix.
    #[error("publication interrupted with {unknown} unknown outcomes ({source})")]
    Interrupted {
        confirmed: Vec<Ack>,
        unknown: usize,
        #[source]
        source: Box<Error>,
    },
}

impl From<hermes_core::client::Error> for Error {
    fn from(error: hermes_core::client::Error) -> Self {
        use hermes_core::client::Error::*;
        match error {
            Protocol(e) => Self::Protocol(e),
            Storage(e) => Self::Storage(e),
            Disconnected => Self::Disconnected,
        }
    }
}

impl Error {
    fn transient(&self) -> bool {
        match self {
            Self::Disconnected | Self::Timeout(_) => true,
            Self::Io(e) => !matches!(
                e.kind(),
                io::ErrorKind::InvalidData
                    | io::ErrorKind::InvalidInput
                    | io::ErrorKind::OutOfMemory
                    | io::ErrorKind::PermissionDenied
            ),
            _ => false,
        }
    }
}

fn buffer<T: Default>(n: usize) -> Result<Vec<T>, Error> {
    let mut buf = Vec::new();
    buf.try_reserve_exact(n).map_err(io::Error::from)?;
    buf.resize_with(n, T::default);
    Ok(buf)
}

fn copy(bytes: &[u8]) -> Result<Vec<u8>, Error> {
    let mut owned = Vec::new();
    owned
        .try_reserve_exact(bytes.len())
        .map_err(io::Error::from)?;
    owned.extend_from_slice(bytes);
    Ok(owned)
}

trait Connection: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Connection for T {}
type Socket = Box<dyn Connection>;

#[derive(Clone)]
pub struct Client {
    publish: String,
    subscribe: String,
    connect_timeout: Duration,
    publish_timeout: Duration,
    join_timeout: Duration,
    frame: usize,
    batch: usize,
    slots: usize,
    live_bytes: usize,
    resume: Option<Arc<dyn Fn(SocketAddr, u64) -> bool + Send + Sync>>,
    compression: Compression,
    #[cfg(feature = "tls")]
    tls: Option<(
        tokio_rustls::TlsConnector,
        tokio_rustls::rustls::pki_types::ServerName<'static>,
    )>,
}

impl Default for Client {
    fn default() -> Self {
        Self::new("127.0.0.1:7700", "127.0.0.1:7701")
    }
}

impl Client {
    /// Configure both listeners. Connections are opened on demand.
    pub fn new(publish: impl ToString, subscribe: impl ToString) -> Self {
        Self {
            publish: publish.to_string(),
            subscribe: subscribe.to_string(),
            connect_timeout: Duration::from_secs(5),
            publish_timeout: Duration::from_secs(30),
            join_timeout: Duration::from_secs(30),
            frame: 65536,
            batch: 256 << 10,
            slots: 100_000,
            live_bytes: 64 << 20,
            resume: None,
            compression: Compression::Off,
            #[cfg(feature = "tls")]
            tls: None,
        }
    }

    pub fn builder() -> Builder {
        Builder(Self::default())
    }

    fn validate(&self) -> Result<(), Error> {
        for addr in [&self.publish, &self.subscribe] {
            if !addr.rsplit_once(':').is_some_and(|(host, port)| {
                !host.is_empty() && port.parse::<u16>().is_ok_and(|port| port != 0)
            }) {
                return Err(Error::Config("expected host and nonzero port"));
            }
        }
        if self.frame < HEADER
            || self.batch < self.frame
            || self.compression.bound(self.batch).is_err()
        {
            return Err(Error::Config(
                "require 25 <= frame bytes <= batch bytes with room for encoding",
            ));
        }
        if self.slots > u32::MAX as usize || Layout::array::<Slot<System>>(self.slots).is_err() {
            return Err(Error::Config("invalid slot count"));
        }
        for d in [
            self.connect_timeout,
            self.publish_timeout,
            self.join_timeout,
        ] {
            validate_timeout(d)?;
        }
        Ok(())
    }

    async fn connect(&self, addr: &str) -> Result<(Socket, SocketAddr), Error> {
        timeout(self.connect_timeout, async {
            let socket = TcpStream::connect(addr).await?;
            socket.set_nodelay(true)?;
            let peer = socket.peer_addr()?;
            #[cfg(feature = "tls")]
            if let Some((connector, name)) = &self.tls {
                let tls = connector.connect(name.clone(), socket).await?;
                return Ok((Box::new(tls) as Socket, peer));
            }
            Ok((Box::new(socket) as Socket, peer))
        })
        .await?
    }
}

fn validate_timeout(d: Duration) -> Result<(), Error> {
    if d.is_zero() || Instant::now().checked_add(d).is_none() {
        return Err(Error::Config("timeouts must be positive and representable"));
    }
    Ok(())
}

async fn send(socket: &mut (impl AsyncWrite + Unpin), bytes: &[u8]) -> io::Result<()> {
    socket.write_all(bytes).await?;
    socket.flush().await
}

#[must_use]
pub struct Builder(Client);

impl Builder {
    pub fn publish_addr(mut self, addr: impl ToString) -> Self {
        self.0.publish = addr.to_string();
        self
    }

    pub fn subscribe_addr(mut self, addr: impl ToString) -> Self {
        self.0.subscribe = addr.to_string();
        self
    }

    /// Maximum decoded bytes per command or event, including its 25-byte header.
    pub fn frame_bytes(mut self, bytes: usize) -> Self {
        self.0.frame = bytes;
        self
    }

    pub fn batch_bytes(mut self, bytes: usize) -> Self {
        self.0.batch = bytes;
        self
    }

    pub fn slots(mut self, slots: usize) -> Self {
        self.0.slots = slots;
        self
    }

    /// Sum of live key and value lengths in one managed map.
    pub fn live_bytes(mut self, bytes: usize) -> Self {
        self.0.live_bytes = bytes;
        self
    }

    /// Includes address resolution and the TLS handshake.
    pub fn connect_timeout(mut self, duration: Duration) -> Self {
        self.0.connect_timeout = duration;
        self
    }

    /// Applies to the entire batch including all acknowledgements.
    pub fn publish_timeout(mut self, duration: Duration) -> Self {
        self.0.publish_timeout = duration;
        self
    }

    /// Maximum time to send the request and load through Ready for a managed view.
    pub fn join_timeout(mut self, duration: Duration) -> Self {
        self.0.join_timeout = duration;
        self
    }

    /// Called once per eligible reconnection with peer address and retained head.
    /// Return true only with independent proof of the same broker lifetime.
    /// The address and head alone are insufficient. The callback must not block.
    pub fn resume_if(
        mut self,
        confirm: impl Fn(SocketAddr, u64) -> bool + Send + Sync + 'static,
    ) -> Self {
        self.0.resume = Some(Arc::new(confirm));
        self
    }

    /// Enable Zstandard on all data channels. Requires a matching broker.
    #[cfg(feature = "zstd")]
    pub fn zstd(mut self) -> Self {
        self.0.compression = Compression::Zstd;
        self
    }

    /// Require TLS for every connection, including recovery. Trust only
    /// the supplied PEM certificates and verify the same name everywhere.
    #[cfg(feature = "tls")]
    pub fn tls(mut self, server_name: impl Into<String>, roots_pem: &[u8]) -> Result<Self, Error> {
        use tokio_rustls::rustls::{
            self, ClientConfig, RootCertStore,
            pki_types::{CertificateDer, ServerName, pem::PemObject},
        };
        let name = ServerName::try_from(server_name.into())
            .map_err(|_| Error::Config("invalid TLS server name"))?;
        let mut roots = RootCertStore::empty();
        for cert in CertificateDer::pem_slice_iter(roots_pem) {
            roots
                .add(cert.map_err(|_| Error::Config("invalid PEM certificate"))?)
                .map_err(|_| Error::Config("invalid trust anchor"))?;
        }
        if roots.is_empty() {
            return Err(Error::Config("missing TLS trust anchors"));
        }
        let config = ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|_| Error::Config("unsupported TLS version"))?
        .with_root_certificates(roots)
        .with_no_client_auth();
        self.0.tls = Some((tokio_rustls::TlsConnector::from(Arc::new(config)), name));
        Ok(self)
    }

    pub fn build(self) -> Result<Client, Error> {
        self.0.validate()?;
        Ok(self.0)
    }
}
