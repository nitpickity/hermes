use super::*;
use futures_core::Stream;
use hermes_core::client::{Join, REPLICA_ACK};
use hermes_core::{Frame, StreamValidator};
use hermes_transport::Decoder;
use std::ops::Range;
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use tokio::io::{AsyncReadExt, ReadBuf};

/// One owned update. Superseded puts may be skipped. Deadlines are
/// absolute Unix seconds, including for values already expired on arrival.
#[derive(Debug, PartialEq, Eq)]
pub enum Event {
    Put {
        seq: u64,
        key: Vec<u8>,
        value: Vec<u8>,
        expires_at: u64,
    },
    Delete {
        seq: u64,
        key: Vec<u8>,
    },
    Ready {
        head: u64,
    },
}

impl Event {
    fn from_frame(frame: Frame<'_>) -> Result<Self, Error> {
        Ok(match frame {
            Frame::Put(e) => Self::Put {
                seq: e.seq,
                key: copy(e.key)?,
                value: copy(e.value)?,
                expires_at: e.expires_at,
            },
            Frame::Delete { seq, key } => Self::Delete {
                seq,
                key: copy(key)?,
            },
            Frame::Ready { head } => Self::Ready { head },
        })
    }
}

/// A pull-driven stream. No task, local storage, expiry, retry or donation.
/// A disconnect yields one error, then the stream ends.
pub struct Events {
    reader: Option<Reader>,
    validator: StreamValidator,
}

impl Client {
    /// Start a fresh snapshot. Keep the new state private until [Event::Ready].
    pub async fn stream(&self) -> Result<Events, Error> {
        self.stream_from(0).await
    }

    /// Request catch-up only from an intact checkpoint in the same broker
    /// lifetime. On failed catch-up discard partial state and reopen from zero.
    pub async fn stream_from(&self, after: u64) -> Result<Events, Error> {
        self.validate()?;
        let (socket, _) = self.connect(&self.subscribe).await?;
        let reader = timeout(
            self.join_timeout,
            Reader::join(self, socket, Join::After(after)),
        )
        .await??;
        Ok(Events {
            reader: Some(reader),
            validator: StreamValidator::after(after),
        })
    }
}

impl Stream for Events {
    type Item = Result<Event, Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let Some(reader) = &mut this.reader else {
            return Poll::Ready(None);
        };
        let result = ready!(reader.poll_frame(cx, |frame| {
            this.validator.accept(frame).map_err(Error::Protocol)?;
            Event::from_frame(frame)
        }));
        if result.is_err() {
            this.reader = None;
        }
        Poll::Ready(Some(result))
    }
}

/// All progress lives here, including when a poll loses a select race.
pub(super) struct Reader {
    pub(super) generation: Option<u128>,
    socket: Socket,
    decoder: Decoder,
    bytes: Vec<u8>,
    pending: Range<usize>,
}

impl Reader {
    pub(super) async fn join(
        client: &Client,
        mut socket: Socket,
        join: Join,
    ) -> Result<Self, Error> {
        let bytes = buffer(client.frame)?;
        let decoder = client.compression.decoder()?;
        send(&mut socket, join.encode(&mut [0; 9])).await?;
        let generation = if join == Join::Replica {
            if socket.read_u8().await? != REPLICA_ACK {
                return Err(Error::Protocol(WireError::InvalidHeader));
            }
            Some(socket.read_u128().await?)
        } else {
            None
        };
        Ok(Self {
            generation,
            socket,
            decoder,
            bytes,
            pending: 0..0,
        })
    }

    pub(super) fn into_buffer(self) -> Vec<u8> {
        self.bytes
    }

    pub(super) fn poll_frame<T>(
        &mut self,
        cx: &mut Context<'_>,
        apply: impl FnOnce(Frame<'_>) -> Result<T, Error>,
    ) -> Poll<Result<T, Error>> {
        // At most one socket read / codec step per poll. Compact only when
        // an incomplete frame needs more input, never for a buffered suffix.
        let mut read = false;
        loop {
            let input = &self.bytes[self.pending.clone()];
            if let Some((frame, rest)) =
                Frame::decode_bounded(input, self.bytes.len()).map_err(Error::Protocol)?
            {
                self.pending.start = self.pending.end - rest.len();
                return Poll::Ready(apply(frame));
            }
            if read {
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            if self.pending.start != 0 {
                self.bytes.copy_within(self.pending.clone(), 0);
                self.pending = 0..self.pending.len();
            }
            // A complete header has already passed the length check.
            let output = &mut self.bytes[self.pending.end..];
            let result = self.decoder.read(output, |buf| {
                let mut dst = ReadBuf::new(buf);
                match Pin::new(&mut self.socket).poll_read(cx, &mut dst) {
                    Poll::Pending => Err(io::ErrorKind::WouldBlock.into()),
                    Poll::Ready(r) => r.map(|_| dst.filled().len()),
                }
            });
            match result {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Poll::Pending,
                Err(e) => return Poll::Ready(Err(e.into())),
                Ok(Some(0)) if self.pending.is_empty() => {
                    return Poll::Ready(Err(Error::Disconnected));
                }
                Ok(Some(0)) => {
                    return Poll::Ready(Err(io::Error::from(io::ErrorKind::UnexpectedEof).into()));
                }
                Ok(Some(n)) => self.pending.end += n,
                Ok(None) => {}
            }
            read = true;
        }
    }
}
