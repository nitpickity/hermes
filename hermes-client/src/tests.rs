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
fn repeated_resyncs_replace_the_whole_view_only_at_ready() {
    let mut slots = [Slot::default(); 4];
    let mut buf = [0; 8];
    let mut subscriber = Subscriber::new(&mut slots, &mut buf, 0).unwrap();
    subscriber.apply(put(1, b"a")).unwrap();
    subscriber.apply(put(2, b"b")).unwrap();
    assert!(subscriber.is_empty());
    assert_eq!(subscriber.head(), None);
    subscriber.apply(Frame::Ready { head: 2 }).unwrap();
    subscriber.apply(Frame::Resync).unwrap();
    assert!(!subscriber.is_live());
    subscriber.apply(put(1, b"a")).unwrap();
    assert_eq!(subscriber.get(b"b"), Some(&b"v"[..]));
    assert_eq!(subscriber.head(), Some(2));
    subscriber.apply(Frame::Ready { head: 3 }).unwrap();
    assert_eq!(subscriber.get(b"b"), None);
    subscriber.apply(put(4, b"c")).unwrap();
    assert_eq!(subscriber.len(), 2);
    subscriber.advance(1).unwrap();
    subscriber.apply(Frame::Resync).unwrap();
    subscriber.apply(Frame::Ready { head: 8 }).unwrap();
    assert!(subscriber.is_empty());
    assert!(subscriber.is_live());
    subscriber.apply(put(9, b"x")).unwrap();
    subscriber
        .apply(Frame::Delete { key: b"x", seq: 10 })
        .unwrap();
    assert!(subscriber.is_empty());
    assert_eq!(subscriber.head(), Some(10));
}

#[test]
fn both_views_expire_while_waiting_for_ready() {
    let mut slots = [Slot::default(); 2];
    let mut buf = [0; 4];
    let mut subscriber = Subscriber::new(&mut slots, &mut buf, 0).unwrap();
    subscriber.apply(put(1, b"a")).unwrap();
    subscriber.apply(Frame::Ready { head: 1 }).unwrap();
    subscriber.advance(1).unwrap();
    subscriber.apply(Frame::Resync).unwrap();
    subscriber.apply(put(2, b"b")).unwrap();
    subscriber.advance(9).unwrap();
    assert!(subscriber.is_empty());
    subscriber.apply(Frame::Ready { head: 2 }).unwrap();
    assert!(subscriber.is_empty());
}

#[test]
fn failed_replacement_cannot_be_exposed_and_reconnect_starts_empty() {
    let mut slots = [Slot::default(); 2];
    let mut buf = [0; 4];
    let mut subscriber = Subscriber::new(&mut slots, &mut buf, 0).unwrap();
    subscriber.apply(put(1, b"a")).unwrap();
    subscriber.apply(Frame::Ready { head: 1 }).unwrap();
    subscriber.advance(1).unwrap();
    subscriber.apply(Frame::Resync).unwrap();
    subscriber.apply(put(2, b"b")).unwrap();
    assert_eq!(
        subscriber.apply(put(3, b"c")),
        Err(Error::Storage(StorageError::KeysFull))
    );
    assert_eq!(
        subscriber.apply(Frame::Ready { head: 3 }),
        Err(Error::Disconnected)
    );
    assert_eq!(subscriber.get(b"a"), Some(&b"v"[..]));
    assert_eq!(subscriber.head(), Some(1));
    let mut fresh = Subscriber::new(&mut slots, &mut buf, 1).unwrap();
    fresh.apply(Frame::Ready { head: 0 }).unwrap();
    assert!(fresh.is_empty());
}

#[test]
fn live_gap_is_terminal() {
    let mut slots = [Slot::default(); 2];
    let mut buf = [0; 4];
    let mut subscriber = Subscriber::new(&mut slots, &mut buf, 0).unwrap();
    subscriber.apply(Frame::Ready { head: 1 }).unwrap();
    assert_eq!(
        subscriber.apply(put(3, b"x")),
        Err(Error::Protocol(WireError::OutOfOrder))
    );
    assert!(!subscriber.is_live());
    assert_eq!(subscriber.apply(put(2, b"x")), Err(Error::Disconnected));
    assert!(subscriber.is_empty());
}

#[test]
fn failed_live_put_keeps_the_last_visible_head_and_value() {
    let mut slots = [Slot::default(); 2];
    let mut buf = [0; 4];
    let mut subscriber = Subscriber::new(&mut slots, &mut buf, 0).unwrap();
    subscriber.apply(put(1, b"a")).unwrap();
    subscriber.apply(Frame::Ready { head: 1 }).unwrap();
    assert_eq!(
        subscriber.apply(put(2, b"b")),
        Err(Error::Storage(StorageError::KeysFull))
    );
    assert!(!subscriber.is_live());
    assert_eq!(subscriber.head(), Some(1));
    assert_eq!(subscriber.get(b"a"), Some(&b"v"[..]));
    assert_eq!(subscriber.apply(Frame::Resync), Err(Error::Disconnected));
}

#[test]
fn resync_uses_current_time_and_a_reversed_clock_is_retryable() {
    let mut slots = [Slot::default(); 2];
    let mut bytes = [0; 4];
    let mut client = Subscriber::new(&mut slots, &mut bytes, 0).unwrap();
    client.apply(put(1, b"a")).unwrap();
    client.apply(Frame::Ready { head: 1 }).unwrap();
    client.advance(9).unwrap();
    client.apply(Frame::Resync).unwrap();
    // The spare log was idle at time zero. An already expired put must
    // leave its only slot free even before the next advance.
    client.apply(put(1, b"a")).unwrap();
    client
        .apply(Frame::Put(Entry {
            seq: 2,
            key: b"b",
            value: b"",
            expires_at: 10,
        }))
        .unwrap();
    assert_eq!(client.advance(8), Err(StorageError::TimeReversed));
    assert_eq!(client.head(), Some(1));
    assert!(client.is_empty());
    client.apply(Frame::Ready { head: 2 }).unwrap();
    assert_eq!(client.get(b"b"), Some(&b""[..]));
    client.advance(10).unwrap();
    assert!(client.is_empty());
}

#[test]
fn failed_resync_at_sequence_limit_preserves_the_expiring_view() {
    let mut slots = [Slot::default(); 2];
    let mut bytes = [0; 4];
    let mut client = Subscriber::new(&mut slots, &mut bytes, 0).unwrap();
    client.apply(Frame::Ready { head: u64::MAX - 1 }).unwrap();
    client.apply(put(u64::MAX, b"a")).unwrap();
    client.apply(Frame::Resync).unwrap();
    client.apply(put(1, b"b")).unwrap();
    assert_eq!(
        client.apply(Frame::Ready { head: u64::MAX - 1 }),
        Err(Error::Protocol(WireError::OutOfOrder))
    );
    assert_eq!(
        client.apply(Frame::Ready { head: u64::MAX }),
        Err(Error::Disconnected)
    );
    assert_eq!(client.get(b"a"), Some(&b"v"[..]));
    assert_eq!(client.get(b"b"), None);
    client.advance(9).unwrap();
    assert!(client.is_empty());
    assert_eq!(client.head(), Some(u64::MAX));
}

#[test]
fn live_sequence_cannot_wrap() {
    let mut slots = [Slot::default(); 2];
    let mut bytes = [0; 4];
    let mut client = Subscriber::new(&mut slots, &mut bytes, 0).unwrap();
    client.apply(Frame::Ready { head: u64::MAX }).unwrap();
    assert_eq!(
        client.apply(put(0, b"a")),
        Err(Error::Protocol(WireError::OutOfOrder))
    );
    assert_eq!(client.head(), Some(u64::MAX));
    assert!(!client.is_live());
    assert!(client.is_empty());
}
