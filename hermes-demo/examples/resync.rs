//! Subscribe to a trusted Hermes broker. Keep the last complete view
//! visible until a replacement has passed its Ready check.
use hermes_core::{Cursor, Frame};
use hermes_demo::{MAX_FRAME, now};
use std::collections::HashMap;
use std::io::{self, Read};
use std::net::TcpStream;
use std::time::Duration;

type Map = HashMap<Vec<u8>, (Vec<u8>, u64)>;

#[derive(Default)]
struct Replica {
    visible: Map,
    staging: Map,
    cursor: Cursor,
    live: bool,
}

impl Replica {
    fn expire(&mut self, time: u64) {
        self.visible.retain(|_, (_, deadline)| time < *deadline);
        self.staging.retain(|_, (_, deadline)| time < *deadline);
    }

    fn apply(&mut self, frame: Frame<'_>, time: u64) -> io::Result<()> {
        self.cursor
            .accept(frame)
            .map_err(|_| io::ErrorKind::InvalidData)?;
        let target = if self.live {
            &mut self.visible
        } else {
            &mut self.staging
        };
        match frame {
            Frame::Reset => {
                self.live = false;
                self.staging.clear();
            }
            Frame::Put(e) => {
                if e.expires_at <= time {
                    target.remove(e.key);
                } else {
                    target.insert(e.key.to_vec(), (e.value.to_vec(), e.expires_at));
                }
            }
            Frame::Delete { key, .. } => {
                target.remove(key);
            }
            Frame::Ready { .. } => {
                std::mem::swap(&mut self.visible, &mut self.staging);
                self.staging.clear();
                self.live = true;
            }
        }
        Ok(())
    }
}

fn main() -> io::Result<()> {
    let addr = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:7701".to_owned());
    let mut socket = TcpStream::connect(addr)?;
    socket.set_read_timeout(Some(Duration::from_secs(1)))?;
    let mut replica = Replica::default();
    let mut buf = vec![0; MAX_FRAME];
    let mut used = 0;
    let mut time = now();
    loop {
        if used == buf.len() {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let result = socket.read(&mut buf[used..]);
        let current = now();
        if current > time {
            time = current;
            replica.expire(time);
        }
        match result {
            Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(n) => used += n,
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::WouldBlock
                        | io::ErrorKind::TimedOut
                        | io::ErrorKind::Interrupted
                ) =>
            {
                continue;
            }
            Err(e) => return Err(e),
        }
        let mut input = &buf[..used];
        while let Some((event, rest)) =
            Frame::decode(input).map_err(|_| io::ErrorKind::InvalidData)?
        {
            replica.apply(event, time)?;
            if let Frame::Ready { head } = event {
                println!("Ready({head}) with {} keys", replica.visible.len());
            }
            input = rest;
        }
        let left = input.len();
        buf.copy_within(used - left..used, 0);
        used = left;
    }
}

#[test]
fn reset_replaces_visible_state_only_at_ready() {
    let mut replica = Replica::default();
    let put = |seq, key| {
        Frame::Put(hermes_core::Entry {
            key,
            value: b"v",
            seq,
            expires_at: 9,
        })
    };
    replica.apply(put(1, b"a"), 0).unwrap();
    replica.apply(put(2, b"b"), 0).unwrap();
    replica.apply(Frame::Ready { head: 2 }, 0).unwrap();
    replica.apply(Frame::Reset, 0).unwrap();
    replica.apply(put(1, b"a"), 0).unwrap();
    assert!(replica.visible.contains_key(&b"b"[..]));
    replica.apply(Frame::Ready { head: 3 }, 0).unwrap();
    assert!(!replica.visible.contains_key(&b"b"[..]));
    replica.apply(put(4, b"c"), 0).unwrap();
    assert_eq!(replica.visible.len(), 2);
    replica.expire(9);
    assert!(replica.visible.is_empty());
}
