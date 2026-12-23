//! Nonblocking TLS. The socket and any already encrypted output always
//! move together, including on worker eviction halfway through a record.
use super::*;
use crate::broker::unix::{READ, WRITE};
use hermes_transport::Compression;
use std::os::fd::{AsRawFd, RawFd};
#[cfg(feature = "tls")]
use std::sync::Arc;

/// One policy for both listeners and, during CLI startup, recovery.
#[derive(Clone, Default)]
pub struct Transport {
    pub(crate) compression: Compression,
    #[cfg(feature = "tls")]
    tls: Option<Arc<rustls::ServerConfig>>,
}

impl Transport {
    pub(crate) fn tls_output_bytes(&self) -> usize {
        #[cfg(feature = "tls")]
        if self.tls.is_some() {
            return 64 << 10;
        }
        0
    }

    #[cfg(feature = "zstd")]
    pub fn zstd(mut self) -> Self {
        self.compression = Compression::Zstd;
        self
    }

    /// Require TLS 1.3. The certificate chain and matching private key are PEM.
    #[cfg(feature = "tls")]
    pub fn tls(mut self, chain: &[u8], key: &[u8]) -> io::Result<Self> {
        use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
        let certs = CertificateDer::pem_slice_iter(chain)
            .collect::<Result<Vec<_>, _>>()
            .map_err(io::Error::other)?;
        let key = PrivateKeyDer::from_pem_slice(key).map_err(io::Error::other)?;
        let config = rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(io::Error::other)?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(io::Error::other)?;
        self.tls = Some(Arc::new(config));
        Ok(self)
    }

    pub(crate) fn accept(&self, tcp: TcpStream) -> io::Result<Socket> {
        tcp.set_nonblocking(true)?;
        tcp.set_nodelay(true)?;
        #[cfg(feature = "tls")]
        let tls = if let Some(config) = &self.tls {
            let mut session =
                rustls::ServerConnection::new(config.clone()).map_err(io::Error::other)?;
            session.set_buffer_limit(Some(self.tls_output_bytes()));
            Some(Box::new(session))
        } else {
            None
        };
        Ok(Socket {
            tcp,
            replica: None,
            #[cfg(feature = "tls")]
            tls,
        })
    }
}

pub(crate) struct Socket {
    tcp: TcpStream,
    /// Willing subscriber and progress through its generation reply.
    /// The role follows the socket through worker handoffs.
    pub(crate) replica: Option<usize>,
    #[cfg(feature = "tls")]
    tls: Option<Box<rustls::ServerConnection>>,
}

impl AsRawFd for Socket {
    fn as_raw_fd(&self) -> RawFd {
        self.tcp.as_raw_fd()
    }
}

impl Socket {
    pub(crate) fn flushing(&self) -> bool {
        #[cfg(feature = "tls")]
        if let Some(tls) = &self.tls {
            return tls.wants_write();
        }
        false
    }

    pub(crate) fn handshaking(&self) -> bool {
        #[cfg(feature = "tls")]
        if let Some(tls) = &self.tls {
            return tls.is_handshaking();
        }
        false
    }

    pub(crate) fn buffered(&self) -> bool {
        #[cfg(feature = "tls")]
        if let Some(tls) = &self.tls {
            // rustls applies read backpressure on plaintext or close_notify.
            return !tls.is_handshaking() && !tls.wants_read();
        }
        false
    }

    pub(crate) fn interest(&self, app: i16) -> i16 {
        if self.flushing() {
            WRITE
        } else if self.handshaking() {
            READ
        } else {
            app
        }
    }

    /// At most one network operation. Handshake and ciphertext writes take
    /// precedence over new application bytes. Return application readiness.
    pub(crate) fn ready(&mut self, events: i16, bits: i16) -> io::Result<i16> {
        if bits != 0 && bits & events == 0 {
            return Err(io::ErrorKind::ConnectionAborted.into());
        }
        #[cfg(feature = "tls")]
        if let Some(tls) = &mut self.tls {
            if tls.wants_write() {
                if bits & WRITE != 0 && tls.write_tls(&mut self.tcp)? == 0 {
                    return Err(io::ErrorKind::WriteZero.into());
                }
                return Ok(0);
            }
            if events & READ != 0 {
                if !tls.wants_read() {
                    return Ok(READ);
                }
                if bits & READ != 0 {
                    if tls.read_tls(&mut self.tcp)? == 0 {
                        return Err(io::ErrorKind::UnexpectedEof.into());
                    }
                    tls.process_new_packets()
                        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                    if tls.wants_write() || tls.is_handshaking() {
                        return Ok(0);
                    }
                    if !tls.wants_read() {
                        return Ok(READ);
                    }
                }
            }
            return Ok(bits & WRITE);
        }
        Ok(bits)
    }
}

impl Read for Socket {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        #[cfg(feature = "tls")]
        if let Some(tls) = &mut self.tls {
            return tls.reader().read(buf);
        }
        self.tcp.read(buf)
    }
}

impl Write for Socket {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        #[cfg(feature = "tls")]
        if let Some(tls) = &mut self.tls {
            return tls.writer().write(buf);
        }
        self.tcp.write(buf)
    }
    fn write_vectored(&mut self, bufs: &[io::IoSlice<'_>]) -> io::Result<usize> {
        #[cfg(feature = "tls")]
        if let Some(tls) = &mut self.tls {
            return tls.writer().write_vectored(bufs);
        }
        self.tcp.write_vectored(bufs)
    }
    fn flush(&mut self) -> io::Result<()> {
        #[cfg(feature = "tls")]
        if self.flushing() {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        self.tcp.flush()
    }
}

#[cfg(all(test, feature = "tls"))]
impl Socket {
    // Complete just the handshake in memory. Application records use the
    // real socket, with the test controlling exactly when they are flushed.
    pub(crate) fn test_pair(self, receiver: TcpStream) -> (Self, impl Read) {
        use rustls::{ClientConfig, ClientConnection, RootCertStore};
        let pair = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
        let transport = Transport::default()
            .tls(
                pair.cert.pem().as_bytes(),
                pair.signing_key.serialize_pem().as_bytes(),
            )
            .unwrap();
        let mut sender = transport.accept(self.tcp).unwrap();
        let server = sender.tls.as_mut().unwrap();
        let mut roots = RootCertStore::empty();
        roots.add(pair.cert.der().clone()).unwrap();
        let config = ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
        let mut client =
            ClientConnection::new(Arc::new(config), "localhost".try_into().unwrap()).unwrap();
        for _ in 0..8 {
            let mut bytes = vec![];
            if client.wants_write() {
                client.write_tls(&mut bytes).unwrap();
                server.read_tls(&mut bytes.as_slice()).unwrap();
                server.process_new_packets().unwrap();
                bytes.clear();
            }
            if server.wants_write() {
                server.write_tls(&mut bytes).unwrap();
                client.read_tls(&mut bytes.as_slice()).unwrap();
                client.process_new_packets().unwrap();
            }
            if !server.is_handshaking()
                && !client.is_handshaking()
                && !server.wants_write()
                && !client.wants_write()
            {
                return (sender, rustls::StreamOwned::new(client, receiver));
            }
        }
        panic!("handshake did not finish")
    }
}
