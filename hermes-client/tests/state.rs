//! Public API checks. The model uses neither Log nor StreamValidator.
use hermes_client::{Error, Subscriber};
use hermes_core::{Entry, Error as Storage, Frame, HEADER, Slot, Topic, WireError};
use std::collections::BTreeMap;

type View = BTreeMap<&'static [u8], Entry<'static>>;

#[derive(Clone, Copy, Debug)]
enum Action {
    Apply(Frame<'static>),
    Advance(u64),
    Disconnect,
}

enum State {
    Loading { last: u64, pending: View },
    Live,
    Disconnected,
}

struct Model {
    state: State,
    visible: View,
    head: Option<u64>,
    now: u64,
}

impl Model {
    fn step(&mut self, action: Action) -> Result<(), Error> {
        match action {
            Action::Advance(now) => {
                if now < self.now {
                    return Err(Error::Storage(Storage::TimeReversed));
                }
                self.now = now;
                self.visible.retain(|_, e| e.expires_at > now);
                if let State::Loading { pending, .. } = &mut self.state {
                    pending.retain(|_, e| e.expires_at > now);
                }
            }
            Action::Disconnect => self.state = State::Disconnected,
            Action::Apply(frame) => {
                if let Err(error) = self.apply(frame) {
                    self.state = State::Disconnected;
                    return Err(error);
                }
            }
        }
        Ok(())
    }

    fn apply(&mut self, frame: Frame<'static>) -> Result<(), Error> {
        let invalid = Error::Protocol(WireError::OutOfOrder);
        let seq = match frame {
            Frame::Put(e) => e.seq,
            Frame::Delete { seq, .. } => seq,
            _ => 0,
        };
        match (&mut self.state, frame) {
            (State::Disconnected, _) => return Err(Error::Disconnected),
            (State::Live, Frame::Resync) => {
                self.state = State::Loading {
                    last: 0,
                    pending: View::new(),
                };
            }
            (State::Loading { last, pending }, Frame::Ready { head })
                if head >= *last && Some(head) >= self.head =>
            {
                self.visible = std::mem::take(pending);
                self.head = Some(head);
                self.state = State::Live;
            }
            (_, Frame::Ready { .. } | Frame::Resync) => return Err(invalid),
            (State::Loading { last, pending }, _) if seq > *last => {
                update(pending, frame, self.now)?;
                *last = seq;
            }
            (State::Live, _) if self.head.unwrap().checked_add(1) == Some(seq) => {
                update(&mut self.visible, frame, self.now)?;
                self.head = Some(seq);
            }
            _ => return Err(invalid),
        }
        Ok(())
    }
}

// Compute the entire candidate map before testing the two capacity limits.
fn update(view: &mut View, frame: Frame<'static>, now: u64) -> Result<(), Error> {
    let mut next = view.clone();
    match frame {
        Frame::Put(e) if e.expires_at > now => {
            next.insert(e.key, e);
        }
        Frame::Put(Entry { key, .. }) | Frame::Delete { key, .. } => {
            next.remove(key);
        }
        _ => unreachable!(),
    }
    if next.len() > 1 {
        return Err(Error::Storage(Storage::KeysFull));
    }
    if next
        .values()
        .map(|e| e.key.len() + e.value.len())
        .sum::<usize>()
        > 2
    {
        return Err(Error::Storage(Storage::BytesFull));
    }
    *view = next;
    Ok(())
}

#[test]
fn every_five_step_trace_matches_the_model() {
    use Action::*;
    let put = |seq, key, value| {
        Apply(Frame::Put(Entry {
            seq,
            key,
            value,
            expires_at: 2,
        }))
    };
    let alphabet = [
        put(1, b"a", b"v"),
        put(2, b"b", b"w"),
        put(2, b"a", b"xx"),
        Apply(Frame::Delete { seq: 2, key: b"a" }),
        Apply(Frame::Ready { head: 0 }),
        Apply(Frame::Ready { head: 1 }),
        Apply(Frame::Ready { head: 2 }),
        Apply(Frame::Resync),
        Advance(1),
        Advance(2),
        Disconnect,
    ];
    for mut code in 0..alphabet.len().pow(5) {
        let trace: [_; 5] = std::array::from_fn(|_| {
            let action = alphabet[code % alphabet.len()];
            code /= alphabet.len();
            action
        });
        let mut model = Model {
            state: State::Loading {
                last: 0,
                pending: View::new(),
            },
            visible: View::new(),
            head: None,
            now: 0,
        };
        let mut slots = [Slot::default(); 2];
        let mut bytes = [0; 4];
        let mut client = Subscriber::new(&mut slots, &mut bytes, 0).unwrap();
        for action in trace {
            let result = match action {
                Apply(frame) => client.apply(frame),
                Advance(now) => client.advance(now).map_err(Error::Storage),
                Disconnect => {
                    client.disconnect();
                    Ok(())
                }
            };
            assert_eq!(result, model.step(action), "{trace:?}");
            assert_eq!(
                client.is_live(),
                matches!(model.state, State::Live),
                "{trace:?}"
            );
            assert_eq!(client.head(), model.head, "{trace:?}");
            assert_eq!(client.len(), model.visible.len(), "{trace:?}");
            for key in [b"a", b"b"] {
                assert_eq!(
                    client.get(key),
                    model.visible.get(&key[..]).map(|e| e.value),
                    "{trace:?}"
                );
            }
        }
    }
}

#[test]
fn topic_stream_matches_source_through_resync_and_expiry() {
    let mut slots = [Slot::default(); 3];
    let mut bytes = [0; 6];
    let mut history = [0; 3 * (HEADER + 2)];
    let mut topic = Topic::new(&mut slots, &mut bytes, &mut history, 0).unwrap();
    let mut slots = [Slot::default(); 6];
    let mut bytes = [0; 12];
    let mut client = Subscriber::new(&mut slots, &mut bytes, 0).unwrap();
    let mut source = BTreeMap::new();
    let mut head = 0;
    for now in 0..32 {
        topic.advance(now).unwrap();
        client.advance(now).unwrap();
        source.retain(|_, &mut (_, deadline)| deadline > now);
        if now != 0 {
            client.apply(Frame::Resync).unwrap();
        }
        let mut subscription = topic.subscribe();
        let mut input = Vec::new();
        // Mutate before Ready, then continue on the same subscription.
        for key in [b"a", b"b", b"c"] {
            let value = [head as u8];
            let deadline = now + if key == b"b" { 1 } else { 2 };
            topic.put(key, &value, deadline).unwrap();
            source.insert(key, (value, deadline));
            head += 1;
            if key == b"c" {
                topic.delete(b"a").unwrap();
                source.remove(b"a");
                head += 1;
            }
            let mut chunk = [0; HEADER + 2];
            while topic.has_pending(&subscription).unwrap() {
                let n = topic.read(&mut subscription, &mut chunk).unwrap();
                input.extend_from_slice(&chunk[..n]);
                while let Some((frame, rest)) = Frame::decode(&input).unwrap() {
                    let consumed = input.len() - rest.len();
                    client.apply(frame).unwrap();
                    input.drain(..consumed);
                }
            }
            assert!(input.is_empty() && client.is_live());
            assert_eq!(client.head(), Some(head));
            assert_eq!(client.len(), source.len());
            for (key, (value, _)) in &source {
                assert_eq!(client.get(&key[..]), Some(&value[..]));
            }
        }
    }
}
