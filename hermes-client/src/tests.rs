use super::*;
use hermes_core::HEADER;

fn put(seq: u64, key: &[u8]) -> Frame<'_> {
    Frame::Put(Entry {
        seq,
        key,
        value: b"v",
        expires_at: 9,
    })
}

#[test]
fn exact_fit_batch_preserves_commands_and_matches_replies() {
    let mut buf = [0; 2 * HEADER + 3];
    let mut batch = Batch::new(&mut buf);
    batch.put(b"a", b"v", 9).unwrap();
    assert_eq!(batch.put(b"b", b"v", 9), Err(WireError::TooLarge));
    batch.delete(b"a").unwrap();
    assert_eq!(batch.delete(b""), Err(WireError::TooLarge));
    let (wire, mut replies) = batch.finish();
    let (first, rest) = Frame::decode(wire).unwrap().unwrap();
    assert_eq!(first, put(0, b"a"));
    assert_eq!(
        Frame::decode(rest),
        Ok(Some((Frame::Delete { seq: 0, key: b"a" }, &[][..])))
    );
    assert_eq!(replies.pending(), 2);
    assert_eq!(replies.accept(1), Ok(Ack::Rejected));
    assert_eq!(replies.pending(), 1);
    assert_eq!(replies.accept(0), Ok(Ack::Accepted));
    assert_eq!(replies.pending(), 0);
    assert_eq!(replies.accept(0), Err(WireError::OutOfOrder));
}

#[test]
fn invalid_reply_leaves_remaining_outcomes_unknown() {
    let mut buf = [0; HEADER * 2];
    let mut batch = Batch::new(&mut buf);
    batch.delete(b"").unwrap();
    batch.delete(b"").unwrap();
    let (_, mut replies) = batch.finish();
    assert_eq!(replies.accept(0), Ok(Ack::Accepted));
    assert_eq!(replies.accept(7), Err(WireError::InvalidHeader));
    for byte in 0..=u8::MAX {
        assert_eq!(replies.accept(byte), Err(WireError::OutOfOrder));
        assert_eq!(replies.pending(), 1);
    }
}

#[test]
fn reconnect_reuses_the_full_budget_and_hides_partial_snapshots() {
    let mut slots = [Slot::EMPTY; 2];
    let mut sub = Subscriber::new(&mut slots, std::alloc::System, 4, 0).unwrap();
    sub.apply(put(1, b"a")).unwrap();
    sub.apply(put(2, b"b")).unwrap();
    assert!(sub.is_empty());
    assert_eq!(sub.get(b"a"), None);
    sub.apply(Frame::Ready { head: 2 }).unwrap();
    assert_eq!(sub.len(), 2);
    sub.disconnect();
    assert_eq!(sub.get(b"a"), Some(&b"v"[..]));
    assert!(!sub.is_live());
    drop(sub);
    let mut fresh = Subscriber::new(&mut slots, std::alloc::System, 4, 0).unwrap();
    fresh.apply(put(1, b"c")).unwrap();
    fresh.apply(Frame::Ready { head: 1 }).unwrap();
    assert_eq!(fresh.get(b"a"), None);
    assert_eq!(fresh.get(b"c"), Some(&b"v"[..]));
}

#[test]
fn live_gaps_are_valid_but_regression_is_terminal() {
    let mut slots = [Slot::EMPTY; 1];
    let mut subscriber = Subscriber::new(&mut slots, std::alloc::System, 4, 0).unwrap();
    subscriber.apply(Frame::Ready { head: 1 }).unwrap();
    subscriber.apply(put(3, b"x")).unwrap();
    assert_eq!(subscriber.head(), Some(3));
    assert_eq!(
        subscriber.apply(put(2, b"x")),
        Err(Error::Protocol(WireError::OutOfOrder))
    );
    assert!(!subscriber.is_live());
    assert_eq!(subscriber.apply(put(2, b"x")), Err(Error::Disconnected));
    assert_eq!(subscriber.get(b"x"), Some(&b"v"[..]));
}

#[test]
fn failed_live_put_keeps_the_last_visible_head_and_value() {
    let mut slots = [Slot::EMPTY; 1];
    let mut subscriber = Subscriber::new(&mut slots, std::alloc::System, 4, 0).unwrap();
    subscriber.apply(put(1, b"a")).unwrap();
    subscriber.apply(Frame::Ready { head: 1 }).unwrap();
    assert_eq!(
        subscriber.apply(put(2, b"b")),
        Err(Error::Storage(StorageError::KeysFull))
    );
    assert!(!subscriber.is_live());
    assert_eq!(subscriber.head(), Some(1));
    assert_eq!(subscriber.get(b"a"), Some(&b"v"[..]));
    assert_eq!(subscriber.apply(put(2, b"a")), Err(Error::Disconnected));
}

#[test]
fn live_sequence_cannot_wrap() {
    let mut slots = [Slot::EMPTY; 2];
    let mut client = Subscriber::new(&mut slots, std::alloc::System, 4, 0).unwrap();
    client.apply(Frame::Ready { head: u64::MAX }).unwrap();
    assert_eq!(
        client.apply(put(0, b"a")),
        Err(Error::Protocol(WireError::OutOfOrder))
    );
    assert_eq!(client.head(), Some(u64::MAX));
    assert!(!client.is_live());
    assert!(client.is_empty());
}

#[test]
fn expiry_is_monotone_before_ready_and_after_disconnect() {
    let mut slots = [Slot::EMPTY];
    let mut client = Subscriber::new(&mut slots, std::alloc::System, 2, 0).unwrap();
    client.apply(put(1, b"a")).unwrap();
    client.advance(9).unwrap();
    assert_eq!(client.advance(8), Err(StorageError::TimeReversed));
    client.apply(Frame::Ready { head: 1 }).unwrap();
    assert!(client.is_empty());
    client
        .apply(Frame::Put(Entry {
            seq: 2,
            key: b"b",
            value: b"v",
            expires_at: 12,
        }))
        .unwrap();
    client.disconnect();
    assert_eq!(client.len(), 1);
    client.advance(12).unwrap();
    assert!(client.is_empty());
    assert_eq!(client.head(), Some(2));
}

#[test]
fn replacement_expiring_mid_frame_suppresses_the_old_value() {
    let mut slots = [Slot::EMPTY];
    let mut client = Subscriber::new(&mut slots, std::alloc::System, 2, 7).unwrap();
    client.apply(put(1, b"k")).unwrap(); // valid until second 9
    client.apply(Frame::Ready { head: 1 }).unwrap();
    let mut bytes = [0; HEADER + 1 + 128];
    let n = Frame::Put(Entry {
        seq: 2,
        key: b"k",
        value: &[42; 128],
        expires_at: 8,
    })
    .encode_into(&mut bytes)
    .unwrap();
    assert_eq!(Frame::decode(&bytes[..n / 2]), Ok(None));
    client.advance(8).unwrap();
    assert_eq!(client.get(b"k"), Some(&b"v"[..]));
    let (frame, rest) = Frame::decode(&bytes[..n]).unwrap().unwrap();
    assert!(rest.is_empty());
    client.apply(frame).unwrap();
    assert_eq!(client.head(), Some(2));
    assert_eq!(client.get(b"k"), None);
    assert!(client.is_live());
}

#[test]
fn resume_hides_the_retained_map_and_validates_the_requested_sequence() {
    let mut slots = [Slot::EMPTY; 2];
    let mut view = Subscriber::new(&mut slots, std::alloc::System, 4, 0).unwrap();
    assert!(view.resume().is_err());
    view.apply(put(1, b"a")).unwrap();
    view.apply(Frame::Ready { head: 2 }).unwrap();
    assert!(view.resume().is_err());
    view.disconnect();
    assert_eq!(view.resume(), Ok(2));
    assert_eq!(view.head(), None);
    assert_eq!(view.get(b"a"), None);
    view.apply(put(4, b"b")).unwrap();
    view.apply(Frame::Ready { head: 4 }).unwrap();
    assert_eq!(view.len(), 2);
    view.disconnect();
    assert_eq!(view.resume(), Ok(4));
    assert_eq!(
        view.apply(put(4, b"b")),
        Err(Error::Protocol(WireError::OutOfOrder))
    );
    assert!(view.resume().is_err());
    assert_eq!(view.len(), 0);
}

mod recovery;
