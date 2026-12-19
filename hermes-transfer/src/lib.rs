#![no_std]
#![forbid(unsafe_code)]

mod fanout;
pub use fanout::{Fanout, FanoutError, Reader};

pub use hermes_core::{Entry, Error, Log, Slot};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Frame<'a> {
    Put(Entry<'a>),
    Delete { seq: u64, key: &'a [u8] },
    Ready { head: u64 },
}

/// Start with an empty replica. Gaps are legal until Ready, then expect head + 1.
pub fn snapshot<'a>(log: &'a Log<'_>) -> impl Iterator<Item = Frame<'a>> {
    log.iter()
        .map(Frame::Put)
        .chain(core::iter::once(Frame::Ready { head: log.head() }))
}

/// Send the accepted mutation, including expired writes that supersede a live key.
pub fn publish<'a>(
    log: &mut Log<'_>,
    key: &'a [u8],
    value: &'a [u8],
    expires_at: u64,
) -> Result<Frame<'a>, Error> {
    let seq = log.put(key, value, expires_at)?;
    Ok(Frame::Put(Entry {
        key,
        value,
        expires_at,
        seq,
    }))
}

pub fn delete<'a>(log: &mut Log<'_>, key: &'a [u8]) -> Result<Option<Frame<'a>>, Error> {
    Ok(log.remove(key)?.map(|seq| Frame::Delete { seq, key }))
}

// tag | sequence | deadline | key length | value length, all integers big endian.
pub const HEADER: usize = 1 + 8 + 8 + 4 + 4;

#[derive(Debug, PartialEq, Eq)]
pub enum WireError {
    TooLarge,
    InvalidHeader,
    OutOfOrder,
}

impl<'a> Frame<'a> {
    /// Scatter/gather slices: only the header needs scratch space.
    pub fn encode<'b>(&self, header: &'b mut [u8; HEADER]) -> Result<[&'b [u8]; 3], WireError>
    where
        'a: 'b,
    {
        let (tag, seq, expiry, key, value) = match *self {
            Self::Put(e) => (1, e.seq, e.expires_at, e.key, e.value),
            Self::Delete { seq, key } => (2, seq, 0, key, &[][..]),
            Self::Ready { head } => (3, head, 0, &[][..], &[][..]),
        };
        let k = u32::try_from(key.len()).map_err(|_| WireError::TooLarge)?;
        let v = u32::try_from(value.len()).map_err(|_| WireError::TooLarge)?;
        header[0] = tag;
        header[1..9].copy_from_slice(&seq.to_be_bytes());
        header[9..17].copy_from_slice(&expiry.to_be_bytes());
        header[17..21].copy_from_slice(&k.to_be_bytes());
        header[21..25].copy_from_slice(&v.to_be_bytes());
        Ok([header, key, value])
    }

    /// None means retain the input and supply more bytes. On success return the unconsumed suffix.
    pub fn decode(input: &'a [u8]) -> Result<Option<(Self, &'a [u8])>, WireError> {
        let Some((h, body)) = input.split_at_checked(HEADER) else {
            return Ok(None);
        };
        let seq = u64::from_be_bytes(h[1..9].try_into().unwrap());
        let expires_at = u64::from_be_bytes(h[9..17].try_into().unwrap());
        let k = u32::from_be_bytes(h[17..21].try_into().unwrap()) as usize;
        let v = u32::from_be_bytes(h[21..25].try_into().unwrap()) as usize;
        match h[0] {
            1 => (),
            2 if expires_at == 0 && v == 0 => (),
            3 if expires_at == 0 && k == 0 && v == 0 => {
                return Ok(Some((Self::Ready { head: seq }, body)));
            }
            _ => return Err(WireError::InvalidHeader),
        }
        let Some((key, body)) = body.split_at_checked(k) else {
            return Ok(None);
        };
        let Some((value, rest)) = body.split_at_checked(v) else {
            return Ok(None);
        };
        let frame = if h[0] == 1 {
            Self::Put(Entry {
                key,
                value,
                expires_at,
                seq,
            })
        } else {
            Self::Delete { seq, key }
        };
        Ok(Some((frame, rest)))
    }
}

/// Tracks the source sequence independently of the replica's local log.
#[derive(Default)]
pub struct Cursor {
    last: u64,
    live: bool,
}

impl Cursor {
    pub fn accept(&mut self, frame: Frame<'_>) -> Result<(), WireError> {
        let seq = match frame {
            Frame::Ready { head } if !self.live && head >= self.last => {
                self.live = true;
                self.last = head;
                return Ok(());
            }
            Frame::Ready { .. } => return Err(WireError::OutOfOrder),
            Frame::Put(e) => e.seq,
            Frame::Delete { seq, .. } if self.live => seq,
            Frame::Delete { .. } => return Err(WireError::OutOfOrder),
        };
        if seq <= self.last || (self.live && seq - self.last != 1) {
            return Err(WireError::OutOfOrder);
        }
        self.last = seq;
        Ok(())
    }
}

#[test]
fn fragmented_snapshot_then_live_delete() {
    let mut slots = [Slot::default(); 2];
    let mut bytes = [0; 8];
    let mut log = Log::new(&mut slots, &mut bytes, 2).unwrap();
    publish(&mut log, b"k", b"old", 9).unwrap();
    publish(&mut log, b"k", b"", 8).unwrap();
    publish(&mut log, b"x", b"gone", 2).unwrap();
    let mut wire = [0; HEADER * 3 + 2];
    let mut used = 0;
    let mut write = |frame: Frame<'_>| {
        for part in frame.encode(&mut [0; HEADER]).unwrap() {
            wire[used..used + part.len()].copy_from_slice(part);
            used += part.len();
        }
    };
    snapshot(&log).for_each(&mut write);
    write(delete(&mut log, b"k").unwrap().unwrap());
    let mut cursor = Cursor::default();
    let mut input = &wire[..used];
    for expected in [
        Frame::Put(Entry {
            key: b"k",
            value: b"",
            expires_at: 8,
            seq: 2,
        }),
        Frame::Ready { head: 3 },
        Frame::Delete { seq: 4, key: b"k" },
    ] {
        let (frame, rest) = Frame::decode(input).unwrap().unwrap();
        for len in 0..input.len() - rest.len() {
            assert_eq!(Frame::decode(&input[..len]), Ok(None));
        }
        assert_eq!(frame, expected);
        cursor.accept(frame).unwrap();
        input = rest;
    }
    assert!(input.is_empty());
    assert_eq!(
        cursor.accept(Frame::Delete { seq: 6, key: b"x" }),
        Err(WireError::OutOfOrder)
    );
    wire[0] = 3;
    assert_eq!(Frame::decode(&wire), Err(WireError::InvalidHeader));
}
