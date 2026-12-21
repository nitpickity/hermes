use crate::Entry;
use core::ops::Range;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Frame<'a> {
    Put(Entry<'a>),
    Delete {
        seq: u64,
        key: &'a [u8],
    },
    Ready {
        head: u64,
    },
    /// A live subscriber must start a fresh private view.
    Resync,
}

#[repr(u8)]
pub(crate) enum Tag {
    Put = 1,
    Delete = 2,
    Ready = 3,
    Resync = 4,
}

impl TryFrom<u8> for Tag {
    type Error = WireError;

    fn try_from(byte: u8) -> Result<Self, WireError> {
        match byte {
            1 => Ok(Self::Put),
            2 => Ok(Self::Delete),
            3 => Ok(Self::Ready),
            4 => Ok(Self::Resync),
            _ => Err(WireError::InvalidHeader),
        }
    }
}

/// Wire header size in bytes.
pub const HEADER: usize = 25;

// Both snapshot writes and decoding need one contiguous slice per frame.
pub(crate) fn frame_fits(payload: u64) -> bool {
    payload <= (isize::MAX as u64) - HEADER as u64
}

#[repr(transparent)]
pub(crate) struct Header([u8; HEADER]);

impl Header {
    // All multibyte fields are big-endian. The tag occupies byte zero.
    const SEQ: Range<usize> = 1..9;
    const EXPIRES_AT: Range<usize> = 9..17;
    const KEY_LEN: Range<usize> = 17..21;
    const VALUE_LEN: Range<usize> = 21..25;

    pub(crate) fn prepare(
        tag: Tag,
        expires_at: u64,
        key_len: usize,
        value_len: usize,
    ) -> Result<Self, WireError> {
        let key_len = u32::try_from(key_len).map_err(|_| WireError::TooLarge)?;
        let value_len = u32::try_from(value_len).map_err(|_| WireError::TooLarge)?;
        let mut bytes = [0; HEADER];
        bytes[0] = tag as u8;
        bytes[Self::EXPIRES_AT].copy_from_slice(&expires_at.to_be_bytes());
        bytes[Self::KEY_LEN].copy_from_slice(&key_len.to_be_bytes());
        bytes[Self::VALUE_LEN].copy_from_slice(&value_len.to_be_bytes());
        Ok(Self(bytes))
    }

    // The log assigns the sequence only after it accepts the mutation.
    pub(crate) fn with_seq(mut self, seq: u64) -> [u8; HEADER] {
        self.0[Self::SEQ].copy_from_slice(&seq.to_be_bytes());
        self.0
    }

    // The fixed header and field ranges guarantee exact array lengths.
    fn seq(&self) -> u64 {
        u64::from_be_bytes(self.0[Self::SEQ].try_into().unwrap())
    }

    fn expires_at(&self) -> u64 {
        u64::from_be_bytes(self.0[Self::EXPIRES_AT].try_into().unwrap())
    }

    fn key_len(&self) -> u32 {
        u32::from_be_bytes(self.0[Self::KEY_LEN].try_into().unwrap())
    }

    fn value_len(&self) -> u32 {
        u32::from_be_bytes(self.0[Self::VALUE_LEN].try_into().unwrap())
    }

    fn validated_tag(&self) -> Result<Tag, WireError> {
        let tag = Tag::try_from(self.0[0])?;
        let valid = match tag {
            Tag::Put => true,
            Tag::Resync => self.0[1..].iter().all(|&b| b == 0),
            Tag::Delete => self.expires_at() == 0 && self.value_len() == 0,
            Tag::Ready => self.expires_at() == 0 && self.key_len() == 0 && self.value_len() == 0,
        };
        valid.then_some(tag).ok_or(WireError::InvalidHeader)
    }
}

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
        let (tag, seq, expires_at, key, value) = match *self {
            Self::Put(entry) => (
                Tag::Put,
                entry.seq,
                entry.expires_at,
                entry.key,
                entry.value,
            ),
            Self::Delete { seq, key } => (Tag::Delete, seq, 0, key, &[][..]),
            Self::Resync => (Tag::Resync, 0, 0, &[][..], &[][..]),
            Self::Ready { head } => (Tag::Ready, head, 0, &[][..], &[][..]),
        };
        *header = Header::prepare(tag, expires_at, key.len(), value.len())?.with_seq(seq);
        Ok([header, key, value])
    }

    /// Write one complete frame. On error the output is unchanged.
    pub fn encode_into(&self, out: &mut [u8]) -> Result<usize, WireError> {
        let mut header = [0; HEADER];
        let parts = self.encode(&mut header)?;
        let len = parts
            .iter()
            .try_fold(0usize, |n, part| n.checked_add(part.len()))
            .filter(|&n| n <= out.len())
            .ok_or(WireError::TooLarge)?;
        // The entire frame fits, so every prefix fits too.
        let mut offset = 0;
        for part in parts {
            out[offset..offset + part.len()].copy_from_slice(part);
            offset += part.len();
        }
        Ok(len)
    }

    /// None means retain the input and supply more bytes. On success return the unconsumed suffix.
    pub fn decode(input: &'a [u8]) -> Result<Option<(Self, &'a [u8])>, WireError> {
        let Some((bytes, body)) = input.split_first_chunk::<HEADER>() else {
            return Ok(None);
        };
        let header = Header(*bytes);
        let tag = header.validated_tag()?;
        // A complete frame must fit in one input slice. Check before narrowing.
        let key_len = header.key_len();
        let value_len = header.value_len();
        if !frame_fits(u64::from(key_len) + u64::from(value_len)) {
            return Err(WireError::TooLarge);
        }
        let seq = header.seq();
        let Some((key, body)) = body.split_at_checked(key_len as usize) else {
            return Ok(None);
        };
        let Some((value, rest)) = body.split_at_checked(value_len as usize) else {
            return Ok(None);
        };
        let frame = match tag {
            Tag::Put => Self::Put(Entry {
                key,
                value,
                expires_at: header.expires_at(),
                seq,
            }),
            Tag::Delete => Self::Delete { seq, key },
            Tag::Resync => Self::Resync,
            Tag::Ready => Self::Ready { head: seq },
        };
        Ok(Some((frame, rest)))
    }
}

/// Tracks the source sequence independently of the subscriber's local log.
#[derive(Default)]
pub struct StreamValidator {
    last_seq: u64,
    // A replacement may contain older survivors but cannot roll back Ready.
    min_head: u64,
    live: bool,
}

impl StreamValidator {
    /// The latest source sequence after Ready and before the next Resync.
    pub fn live_head(&self) -> Option<u64> {
        self.live.then_some(self.last_seq)
    }

    /// Apply puts and deletes privately until Ready. Gaps are allowed
    /// during the join. After Ready each sequence must be consecutive.
    /// Resync is legal only while live. Keep the current view visible
    /// until the replacement reaches at least the last accepted sequence.
    pub fn accept(&mut self, frame: Frame<'_>) -> Result<(), WireError> {
        let seq = match frame {
            Frame::Resync if self.live => {
                self.min_head = self.last_seq;
                self.last_seq = 0;
                self.live = false;
                return Ok(());
            }
            Frame::Ready { head } if !self.live && head >= self.last_seq.max(self.min_head) => {
                self.live = true;
                self.last_seq = head;
                return Ok(());
            }
            Frame::Resync | Frame::Ready { .. } => return Err(WireError::OutOfOrder),
            Frame::Put(entry) => entry.seq,
            Frame::Delete { seq, .. } => seq,
        };
        if seq <= self.last_seq || (self.live && seq - self.last_seq != 1) {
            return Err(WireError::OutOfOrder);
        }
        self.last_seq = seq;
        Ok(())
    }
}

#[test]
fn wire_header_layout() {
    let wire = [
        1, // put
        1, 2, 3, 4, 5, 6, 7, 8, // sequence
        9, 10, 11, 12, 13, 14, 15, 16, // expiry
        0, 0, 0, 1, // key length
        0, 0, 0, 2, // value length
        b'k', b'a', b'b',
    ];
    let frame = Frame::Put(Entry {
        seq: 0x0102_0304_0506_0708,
        expires_at: 0x090a_0b0c_0d0e_0f10,
        key: b"k",
        value: b"ab",
    });
    let mut header = [0; HEADER];
    let parts = frame.encode(&mut header).unwrap();
    assert!(parts.into_iter().flatten().eq(&wire));
    let mut out = [0xff; HEADER + 3];
    assert_eq!(
        frame.encode_into(&mut out[..HEADER + 2]),
        Err(WireError::TooLarge)
    );
    assert_eq!(out, [0xff; HEADER + 3]);
    assert_eq!(frame.encode_into(&mut out), Ok(wire.len()));
    assert_eq!(out, wire);
    assert_eq!(Frame::decode(&wire), Ok(Some((frame, &[][..]))));
}

#[test]
fn wire_length_limits() {
    let max_payload = (isize::MAX as u64) - HEADER as u64;
    assert!(frame_fits(max_payload));
    assert!(!frame_fits(max_payload + 1));
    // Test the size fields without allocating a multi-gigabyte payload.
    let mut bytes = [0xff; HEADER];
    bytes[0] = Tag::Put as u8;
    if usize::BITS < 64 {
        assert_eq!(Frame::decode(&bytes), Err(WireError::TooLarge));
    } else {
        assert_eq!(Frame::decode(&bytes), Ok(None));
        let max = u32::MAX as usize;
        let header = Header::prepare(Tag::Put, u64::MAX, max, max).unwrap();
        assert_eq!(header.with_seq(u64::MAX), bytes);
        for (key, value) in [(usize::MAX, 0), (0, usize::MAX)] {
            assert!(matches!(
                Header::prepare(Tag::Put, 0, key, value),
                Err(WireError::TooLarge)
            ));
        }
    }
}

#[test]
fn validator_rejects_gaps_and_never_wraps() {
    let mut validator = StreamValidator::default();
    let delete = |seq| Frame::Delete { seq, key: b"k" };
    validator.accept(delete(2)).unwrap();
    validator.accept(delete(5)).unwrap();
    assert_eq!(validator.accept(delete(5)), Err(WireError::OutOfOrder));
    assert_eq!(
        validator.accept(Frame::Ready { head: 4 }),
        Err(WireError::OutOfOrder)
    );
    validator
        .accept(Frame::Ready { head: u64::MAX - 2 })
        .unwrap();
    assert_eq!(
        validator.accept(Frame::Ready { head: u64::MAX }),
        Err(WireError::OutOfOrder)
    );
    assert_eq!(
        validator.accept(delete(u64::MAX)),
        Err(WireError::OutOfOrder)
    );
    validator.accept(delete(u64::MAX - 1)).unwrap();
    validator.accept(delete(u64::MAX)).unwrap();
    for seq in [0, 1, u64::MAX] {
        assert_eq!(validator.accept(delete(seq)), Err(WireError::OutOfOrder));
    }
}

#[test]
fn wire_tags() {
    let mut header = [0; HEADER];
    for byte in 0..=u8::MAX {
        header[0] = byte;
        let decoded = Frame::decode(&header);
        match byte {
            1 => assert!(matches!(decoded, Ok(Some((Frame::Put(_), []))))),
            2 => assert!(matches!(decoded, Ok(Some((Frame::Delete { .. }, []))))),
            4 => assert_eq!(decoded, Ok(Some((Frame::Resync, &[][..])))),
            3 => assert!(matches!(decoded, Ok(Some((Frame::Ready { .. }, []))))),
            _ => assert_eq!(decoded, Err(WireError::InvalidHeader)),
        }
    }
}

#[test]
fn invalid_headers_fail_before_waiting_for_a_body() {
    for (tag, expires_at, key_len, value_len) in [
        (Tag::Delete, 1, 1, 0),
        (Tag::Delete, 0, 1, 1),
        (Tag::Ready, 1, 0, 0),
        (Tag::Ready, 0, 1, 0),
        (Tag::Ready, 0, 0, 1),
    ] {
        let header = Header::prepare(tag, expires_at, key_len, value_len).unwrap();
        assert_eq!(Frame::decode(&header.0), Err(WireError::InvalidHeader));
    }
}

#[test]
fn fragmented_snapshot_then_live_delete() {
    use crate::{Log, Slot, Topic};

    let mut slots = [Slot::default(); 2];
    let mut bytes = [0; 8];
    let mut log = Log::new(&mut slots, &mut bytes, 2).unwrap();
    log.put(b"k", b"old", 9).unwrap();
    log.put(b"k", b"", 8).unwrap();
    log.put(b"x", b"gone", 2).unwrap();
    let mut wire = [0; HEADER * 3 + 2];
    let mut ring = [0; HEADER + 1];
    let mut topic = Topic::from_log(log, &mut ring).unwrap();
    let mut join = topic.subscribe();
    let mut used = 0;
    while !join.is_ready() {
        used += topic.read(&mut join, &mut wire[used..]).unwrap();
    }
    topic.delete(b"k").unwrap();
    wire[used..].copy_from_slice(topic.pending(&join).unwrap());
    let mut validator = StreamValidator::default();
    let mut input = &wire[..];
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
        validator.accept(frame).unwrap();
        input = rest;
    }
    assert!(input.is_empty());
    assert_eq!(
        validator.accept(Frame::Delete { seq: 6, key: b"x" }),
        Err(WireError::OutOfOrder)
    );
    wire[0] = 3;
    assert_eq!(Frame::decode(&wire), Err(WireError::InvalidHeader));
}

#[test]
fn resync_has_no_payload_or_reserved_fields() {
    let mut bytes = [0xff; HEADER];
    let parts = Frame::Resync.encode(&mut bytes).unwrap();
    assert!(parts[1].is_empty() && parts[2].is_empty());
    assert_eq!(bytes[0], 4);
    for n in 0..HEADER {
        assert_eq!(Frame::decode(&bytes[..n]), Ok(None));
    }
    assert_eq!(Frame::decode(&bytes), Ok(Some((Frame::Resync, &[][..]))));
    for n in 1..HEADER {
        let mut bad = bytes;
        bad[n] = 1;
        assert_eq!(Frame::decode(&bad), Err(WireError::InvalidHeader));
    }
}

#[test]
fn resync_preserves_the_previous_live_watermark() {
    let mut validator = StreamValidator::default();
    let delete = |seq| Frame::Delete { seq, key: b"k" };
    assert_eq!(validator.accept(Frame::Resync), Err(WireError::OutOfOrder));
    validator.accept(Frame::Ready { head: 10 }).unwrap();
    validator.accept(delete(11)).unwrap();
    validator.accept(Frame::Resync).unwrap();
    validator.accept(delete(2)).unwrap();
    assert_eq!(validator.accept(Frame::Resync), Err(WireError::OutOfOrder));
    assert_eq!(validator.accept(delete(2)), Err(WireError::OutOfOrder));
    assert_eq!(
        validator.accept(Frame::Ready { head: 10 }),
        Err(WireError::OutOfOrder)
    );
    validator.accept(Frame::Ready { head: 11 }).unwrap();
    assert_eq!(validator.accept(delete(13)), Err(WireError::OutOfOrder));
    validator.accept(delete(12)).unwrap();
    validator.accept(Frame::Resync).unwrap();
    validator.accept(Frame::Ready { head: u64::MAX }).unwrap();
    validator.accept(Frame::Resync).unwrap();
    assert_eq!(
        validator.accept(Frame::Ready { head: 0 }),
        Err(WireError::OutOfOrder)
    );
    validator.accept(Frame::Ready { head: u64::MAX }).unwrap();
}
