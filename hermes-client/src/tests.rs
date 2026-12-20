use super::*;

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
fn repeated_resets_replace_the_whole_view_only_at_ready() {
    let mut slots = [Slot::default(); 4];
    let mut buf = [0; 8];
    let mut r = Replica::new(&mut slots, &mut buf, 0).unwrap();
    r.apply(put(1, b"a"), 0).unwrap();
    r.apply(put(2, b"b"), 0).unwrap();
    assert!(r.is_empty());
    assert_eq!(r.head(), None);
    r.apply(Frame::Ready { head: 2 }, 0).unwrap();
    r.apply(Frame::Reset, 0).unwrap();
    assert!(!r.is_live());
    r.apply(put(1, b"a"), 0).unwrap();
    assert_eq!(r.get(b"b"), Some(&b"v"[..]));
    assert_eq!(r.head(), Some(2));
    r.apply(Frame::Ready { head: 3 }, 0).unwrap();
    assert_eq!(r.get(b"b"), None);
    r.apply(put(4, b"c"), 0).unwrap();
    assert_eq!(r.len(), 2);
    r.apply(Frame::Reset, 1).unwrap();
    r.apply(Frame::Ready { head: 8 }, 1).unwrap();
    assert!(r.is_empty());
    assert!(r.is_live());
    r.apply(put(9, b"x"), 1).unwrap();
    r.apply(Frame::Delete { key: b"x", seq: 10 }, 1).unwrap();
    assert!(r.is_empty());
    assert_eq!(r.head(), Some(10));
}

#[test]
fn both_views_expire_while_waiting_for_ready() {
    let mut slots = [Slot::default(); 2];
    let mut buf = [0; 4];
    let mut r = Replica::new(&mut slots, &mut buf, 0).unwrap();
    r.apply(put(1, b"a"), 0).unwrap();
    r.apply(Frame::Ready { head: 1 }, 0).unwrap();
    r.apply(Frame::Reset, 1).unwrap();
    r.apply(put(2, b"b"), 1).unwrap();
    r.advance(9).unwrap();
    assert!(r.is_empty());
    r.apply(Frame::Ready { head: 2 }, 9).unwrap();
    assert!(r.is_empty());
}

#[test]
fn failed_replacement_cannot_be_exposed_and_reconnect_starts_empty() {
    let mut slots = [Slot::default(); 2];
    let mut buf = [0; 4];
    let mut r = Replica::new(&mut slots, &mut buf, 0).unwrap();
    r.apply(put(1, b"a"), 0).unwrap();
    r.apply(Frame::Ready { head: 1 }, 0).unwrap();
    r.apply(Frame::Reset, 1).unwrap();
    r.apply(put(2, b"b"), 1).unwrap();
    assert_eq!(
        r.apply(put(3, b"c"), 1),
        Err(Error::Storage(StorageError::KeysFull))
    );
    assert_eq!(
        r.apply(Frame::Ready { head: 3 }, 1),
        Err(Error::Disconnected)
    );
    assert_eq!(r.get(b"a"), Some(&b"v"[..]));
    assert_eq!(r.head(), Some(1));
    let mut fresh = Replica::new(&mut slots, &mut buf, 1).unwrap();
    fresh.apply(Frame::Ready { head: 0 }, 1).unwrap();
    assert!(fresh.is_empty());
}

#[test]
fn live_gap_is_terminal() {
    let mut slots = [Slot::default(); 2];
    let mut buf = [0; 4];
    let mut r = Replica::new(&mut slots, &mut buf, 0).unwrap();
    r.apply(Frame::Ready { head: 1 }, 0).unwrap();
    assert_eq!(
        r.apply(put(3, b"x"), 0),
        Err(Error::Protocol(WireError::OutOfOrder))
    );
    assert!(!r.is_live());
    assert_eq!(r.apply(put(2, b"x"), 0), Err(Error::Disconnected));
    assert!(r.is_empty());
}
