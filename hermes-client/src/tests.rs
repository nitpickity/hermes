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
    assert_eq!(replies.pending(), 1);
}

#[test]
fn repeated_resyncs_replace_the_whole_view_only_at_ready() {
    let mut slots = [Slot::default(); 4];
    let mut buf = [0; 8];
    let mut subscriber = Subscriber::new(&mut slots, &mut buf, 0).unwrap();
    subscriber.apply(put(1, b"a"), 0).unwrap();
    subscriber.apply(put(2, b"b"), 0).unwrap();
    assert!(subscriber.is_empty());
    assert_eq!(subscriber.head(), None);
    subscriber.apply(Frame::Ready { head: 2 }, 0).unwrap();
    subscriber.apply(Frame::Resync, 0).unwrap();
    assert!(!subscriber.is_live());
    subscriber.apply(put(1, b"a"), 0).unwrap();
    assert_eq!(subscriber.get(b"b"), Some(&b"v"[..]));
    assert_eq!(subscriber.head(), Some(2));
    subscriber.apply(Frame::Ready { head: 3 }, 0).unwrap();
    assert_eq!(subscriber.get(b"b"), None);
    subscriber.apply(put(4, b"c"), 0).unwrap();
    assert_eq!(subscriber.len(), 2);
    subscriber.apply(Frame::Resync, 1).unwrap();
    subscriber.apply(Frame::Ready { head: 8 }, 1).unwrap();
    assert!(subscriber.is_empty());
    assert!(subscriber.is_live());
    subscriber.apply(put(9, b"x"), 1).unwrap();
    subscriber
        .apply(Frame::Delete { key: b"x", seq: 10 }, 1)
        .unwrap();
    assert!(subscriber.is_empty());
    assert_eq!(subscriber.head(), Some(10));
}

#[test]
fn both_views_expire_while_waiting_for_ready() {
    let mut slots = [Slot::default(); 2];
    let mut buf = [0; 4];
    let mut subscriber = Subscriber::new(&mut slots, &mut buf, 0).unwrap();
    subscriber.apply(put(1, b"a"), 0).unwrap();
    subscriber.apply(Frame::Ready { head: 1 }, 0).unwrap();
    subscriber.apply(Frame::Resync, 1).unwrap();
    subscriber.apply(put(2, b"b"), 1).unwrap();
    subscriber.advance(9).unwrap();
    assert!(subscriber.is_empty());
    subscriber.apply(Frame::Ready { head: 2 }, 9).unwrap();
    assert!(subscriber.is_empty());
}

#[test]
fn failed_replacement_cannot_be_exposed_and_reconnect_starts_empty() {
    let mut slots = [Slot::default(); 2];
    let mut buf = [0; 4];
    let mut subscriber = Subscriber::new(&mut slots, &mut buf, 0).unwrap();
    subscriber.apply(put(1, b"a"), 0).unwrap();
    subscriber.apply(Frame::Ready { head: 1 }, 0).unwrap();
    subscriber.apply(Frame::Resync, 1).unwrap();
    subscriber.apply(put(2, b"b"), 1).unwrap();
    assert_eq!(
        subscriber.apply(put(3, b"c"), 1),
        Err(Error::Storage(StorageError::KeysFull))
    );
    assert_eq!(
        subscriber.apply(Frame::Ready { head: 3 }, 1),
        Err(Error::Disconnected)
    );
    assert_eq!(subscriber.get(b"a"), Some(&b"v"[..]));
    assert_eq!(subscriber.head(), Some(1));
    let mut fresh = Subscriber::new(&mut slots, &mut buf, 1).unwrap();
    fresh.apply(Frame::Ready { head: 0 }, 1).unwrap();
    assert!(fresh.is_empty());
}

#[test]
fn live_gap_is_terminal() {
    let mut slots = [Slot::default(); 2];
    let mut buf = [0; 4];
    let mut subscriber = Subscriber::new(&mut slots, &mut buf, 0).unwrap();
    subscriber.apply(Frame::Ready { head: 1 }, 0).unwrap();
    assert_eq!(
        subscriber.apply(put(3, b"x"), 0),
        Err(Error::Protocol(WireError::OutOfOrder))
    );
    assert!(!subscriber.is_live());
    assert_eq!(subscriber.apply(put(2, b"x"), 0), Err(Error::Disconnected));
    assert!(subscriber.is_empty());
}

#[test]
fn failed_live_put_keeps_the_last_visible_head_and_value() {
    let mut slots = [Slot::default(); 2];
    let mut buf = [0; 4];
    let mut subscriber = Subscriber::new(&mut slots, &mut buf, 0).unwrap();
    subscriber.apply(put(1, b"a"), 0).unwrap();
    subscriber.apply(Frame::Ready { head: 1 }, 0).unwrap();
    assert_eq!(
        subscriber.apply(put(2, b"b"), 0),
        Err(Error::Storage(StorageError::KeysFull))
    );
    assert!(!subscriber.is_live());
    assert_eq!(subscriber.head(), Some(1));
    assert_eq!(subscriber.get(b"a"), Some(&b"v"[..]));
    assert_eq!(subscriber.apply(Frame::Resync, 0), Err(Error::Disconnected));
}
