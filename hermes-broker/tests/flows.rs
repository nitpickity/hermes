use hermes_broker::{Error, HEADER, Publisher, Slot, Snapshot, Subscriber, Topic, TopicError};
use hermes_core::{Entry, Frame};
fn put(seq: u64, key: &[u8]) -> Frame<'_> {
    Frame::Put(Entry {
        seq,
        key,
        value: b"v",
        expires_at: u64::MAX,
    })
}
fn wire(frame: Frame<'_>) -> Vec<u8> {
    frame.encode(&mut [0; HEADER]).unwrap().concat()
}
#[test]
fn live_chunks_across_every_wrap_preserve_the_byte_stream() {
    const PUT: usize = HEADER + 2;
    const BOTH: usize = PUT + HEADER + 1;
    for rotation in 0..BOTH {
        let mut slots = [Slot::EMPTY];
        let mut history = [0; BOTH];
        let mut topic = Topic::new(&mut slots, std::alloc::System, 2, &mut history, 0).unwrap();
        // The two frame lengths are consecutive, so steps of PUT visit
        // every byte offset modulo BOTH.
        for _ in 0..rotation {
            topic.put(b"k", b"v", 0).unwrap();
        }
        let mut start = topic.subscribe();
        topic.read(&mut start, &mut [0; HEADER]).unwrap();
        topic.put(b"k", b"v", u64::MAX).unwrap();
        topic.delete(b"k").unwrap();
        let seq = rotation as u64 + 1;
        let expected = [
            wire(put(seq, b"k")),
            wire(Frame::Delete {
                seq: seq + 1,
                key: b"k",
            }),
        ]
        .concat();
        for capacity in 0..=BOTH {
            let mut out = vec![0; capacity];
            let mut reader = start;
            if capacity == 0 {
                assert_eq!(
                    topic.read(&mut reader, &mut out),
                    Err(TopicError::FrameTooLarge)
                );
                assert!(reader == start);
                continue;
            }
            let mut received = Vec::new();
            while topic.has_pending(&reader).unwrap() {
                let n = topic.read(&mut reader, &mut out).unwrap();
                assert!(n > 0);
                received.extend_from_slice(&out[..n]);
            }
            assert_eq!(received, expected);
        }
    }
}

#[test]
fn malformed_suffix_and_rejection_keep_the_accepted_prefix_at_every_split() {
    let a = wire(put(0, b"a"));
    let b = wire(put(0, b"b"));
    let input = [
        &a[..],
        &b,
        &wire(Frame::Ready { head: 0 }),
        &wire(Frame::Delete { seq: 0, key: b"a" }),
    ]
    .concat();
    for split in 1..=input.len() {
        let mut slots = [Slot::EMPTY];
        let mut history = [0; 128];
        let mut topic = Topic::new(&mut slots, std::alloc::System, 2, &mut history, 0).unwrap();
        let mut cursor = topic.subscribe();
        topic.read(&mut cursor, &mut [0; HEADER]).unwrap();
        let mut publisher =
            Publisher::new(vec![0; 128], vec![0; 128 / HEADER], HEADER + 2).unwrap();
        let mut replies = Vec::new();
        for part in input.chunks(split) {
            publisher.input()[..part.len()].copy_from_slice(part);
            let result = publisher.received(&mut topic, part.len());
            if publisher.is_closed() {
                assert_eq!(result, Err(Error::InvalidCommand));
            } else {
                result.unwrap();
            }
            while let Some(&ack) = publisher.pending().first() {
                assert!(publisher.input().is_empty());
                assert_eq!(publisher.written(3), Err(Error::InvalidProgress));
                replies.push(ack);
                publisher.written(1).unwrap();
            }
            if publisher.is_closed() {
                break;
            }
        }
        assert_eq!(publisher.received(&mut topic, 0), Err(Error::Closed));
        assert_eq!(replies, [0, 1]);
        assert_eq!(topic.pending(&cursor).unwrap(), wire(put(1, b"a")));
    }
}

#[test]
fn invalid_limits_and_progress_have_no_effect() {
    for (bytes, acks, limit) in [
        (HEADER, 1, HEADER - 1),
        (HEADER, 1, HEADER + 1),
        (HEADER * 2, 1, HEADER),
    ] {
        assert!(matches!(
            Publisher::new(vec![0; bytes], vec![0; acks], limit),
            Err(Error::InvalidCapacity)
        ));
    }
    assert!(matches!(
        Subscriber::new(vec![0; HEADER - 1]),
        Err(Error::InvalidCapacity)
    ));
    let mut slots = [Slot::EMPTY];
    let mut history = [0; 128];
    let mut topic = Topic::new(&mut slots, std::alloc::System, 2, &mut history, 0).unwrap();
    let mut p = Publisher::new(vec![0; HEADER * 2], vec![0; 2], HEADER).unwrap();
    for dst in p.input().chunks_mut(HEADER) {
        Frame::Delete { seq: 0, key: b"" }.encode_into(dst).unwrap();
    }
    assert_eq!(
        p.received(&mut topic, HEADER * 2 + 1),
        Err(Error::InvalidProgress)
    );
    assert!(p.pending().is_empty());
    p.received(&mut topic, HEADER * 2).unwrap();
    assert_eq!(p.received(&mut topic, 1), Err(Error::InvalidProgress));
    assert_eq!(p.pending(), [0, 0]);
    p.written(2).unwrap();
    assert_eq!(p.input().len(), HEADER * 2);
}

#[test]
fn shared_join_short_writes_lag_and_fresh_recovery() {
    let mut slots = [Slot::EMPTY];
    let mut history = [0; HEADER + 2];
    let mut topic = Topic::new(&mut slots, std::alloc::System, 2, &mut history, 0).unwrap();
    topic.put(b"a", b"v", u64::MAX).unwrap();
    let mut snapshot = Snapshot::new(&topic);
    let mut bytes = [0; 128];
    assert_eq!(
        snapshot.step(&topic, &mut bytes[..HEADER], 1),
        Err(TopicError::FrameTooLarge)
    );
    assert_eq!(snapshot.used(), 0);
    snapshot.step(&topic, &mut bytes, 1).unwrap();
    let mut early = Subscriber::new(vec![0; 128]).unwrap();
    let mut late = Subscriber::new(vec![0; 128]).unwrap();
    let partial = snapshot.image(&bytes).unwrap();
    assert_eq!(
        early.pending(&topic, Some(partial)).unwrap(),
        wire(put(1, b"a"))
    );
    early.written(1).unwrap();
    topic.delete(b"a").unwrap();
    snapshot.step(&topic, &mut bytes, 16).unwrap();
    let full = snapshot.image(&bytes).unwrap();
    let expected = [
        wire(put(1, b"a")),
        wire(Frame::Delete { seq: 2, key: b"a" }),
        wire(Frame::Ready { head: 2 }),
    ]
    .concat();
    assert_eq!(early.pending(&topic, Some(full)).unwrap(), &expected[1..]);
    assert_eq!(late.pending(&topic, Some(full)).unwrap(), expected);
    early.written(expected.len() - 1).unwrap();
    topic.put(b"b", b"v", u64::MAX).unwrap();
    // One exact-fit publication still leaves the continuation usable.
    assert_eq!(late.pending(&topic, Some(full)).unwrap(), expected);
    assert_eq!(
        early.pending(&topic, None).unwrap(),
        &wire(put(3, b"b"))[..1]
    );
    early.written(1).unwrap();
    for _ in 0..2 {
        topic.put(b"b", b"v", u64::MAX).unwrap();
    }
    assert_eq!(
        late.pending(&topic, Some(full)),
        Err(Error::Topic(TopicError::Lagged))
    );
    assert_eq!(
        early.pending(&topic, None),
        Err(Error::Topic(TopicError::Lagged))
    );
    let mut early = Subscriber::new(vec![0; 128]).unwrap();
    let mut fresh = Snapshot::new(&topic);
    fresh.step(&topic, &mut bytes, 16).unwrap();
    assert_eq!(
        early
            .pending(&topic, Some(fresh.image(&bytes).unwrap()))
            .unwrap(),
        [wire(put(5, b"b")), wire(Frame::Ready { head: 5 })].concat()
    );
}

#[test]
fn handoff_at_every_byte_preserves_the_stream_through_a_delete() {
    let mut slots = [Slot::EMPTY];
    let mut history = [0; HEADER + 2];
    let mut topic = Topic::new(&mut slots, std::alloc::System, 2, &mut history, 0).unwrap();
    let mut end = topic.subscribe();
    assert!(matches!(
        Subscriber::resume(vec![0; HEADER], end, 0),
        Err(Error::InvalidProgress)
    ));
    topic.read(&mut end, &mut [0; HEADER]).unwrap();
    topic.put(b"k", b"v", u64::MAX).unwrap();
    let mut batch = [0; HEADER + 2];
    topic.read(&mut end, &mut batch).unwrap();
    topic.delete(b"k").unwrap();
    let delete = wire(Frame::Delete { seq: 2, key: b"k" });
    assert!(matches!(
        Subscriber::resume(vec![0; HEADER], end, HEADER + 1),
        Err(Error::InvalidProgress)
    ));
    for sent in 0..=batch.len() {
        let mut buf = vec![0; batch.len()];
        let n = batch.len() - sent;
        buf[..n].copy_from_slice(&batch[sent..]);
        let mut reader = Subscriber::resume(buf, end, n).unwrap();
        let mut received = batch[..sent].to_vec();
        while reader.has_pending(&topic, None).unwrap() {
            received.push(reader.pending(&topic, None).unwrap()[0]);
            reader.written(1).unwrap();
        }
        assert_eq!(received, [&batch[..], &delete].concat());
    }
}
