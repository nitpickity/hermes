use hermes_core::broker::{Action, Error, Output, Publisher, Request, Snapshot, Subscriber};
use hermes_core::client::{Join, offer_prefix};
use hermes_core::{Entry, Frame, HEADER, Slot, Topic, TopicError};
fn send(action: Action<'_>) -> Output<'_> {
    let Action::Send(output) = action else {
        panic!("expected output")
    };
    output
}

fn receive(action: Action<'_>) -> Request<'_> {
    let Action::Receive(request) = action else {
        panic!("expected request")
    };
    request
}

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
fn a_missing_removal_key_stops_delivery_before_a_reused_slot() {
    let mut slots = [Slot::EMPTY];
    let mut refs = [0; 40];
    let mut keys = [0; 5];
    let mut topic =
        Topic::with_history(&mut slots, std::alloc::System, 2, &mut refs, &mut keys, 0).unwrap();
    topic.put(b"a", b"v", 9).unwrap();
    let mut storage = [0; HEADER + 2];
    let mut reader = Subscriber::connecting(&mut storage[..]).unwrap();
    let mut request = receive(reader.poll(&topic, None).unwrap());
    request.buffer().copy_from_slice(&1u64.to_be_bytes());
    request.received(&topic, 8).unwrap();
    topic.delete(b"a").unwrap();
    topic.put(b"b", b"v", 9).unwrap();
    topic.delete(b"b").unwrap();
    topic.put(b"c", b"v", 9).unwrap();
    assert_eq!(
        reader.poll(&topic, None).err(),
        Some(Error::Topic(TopicError::Lagged))
    );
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
        let mut buf = [0; HEADER + 2];
        let n = topic.read(&mut cursor, &mut buf).unwrap();
        assert_eq!(&buf[..n], wire(put(1, b"a")));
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
    let output = send(early.poll(&topic, Some(partial)).unwrap());
    assert_eq!(output.bytes(), wire(put(1, b"a")));
    output.written(1).unwrap();
    topic.delete(b"a").unwrap();
    snapshot.step(&topic, &mut bytes, 16).unwrap();
    let full = snapshot.image(&bytes).unwrap();
    let expected = [
        wire(put(1, b"a")),
        wire(Frame::Delete { seq: 2, key: b"a" }),
        wire(Frame::Ready { head: 2 }),
    ]
    .concat();
    let output = send(early.poll(&topic, Some(full)).unwrap());
    assert_eq!(output.bytes(), &expected[1..]);
    assert_eq!(
        send(late.poll(&topic, Some(full)).unwrap()).bytes(),
        expected
    );
    output.written(expected.len() - 1).unwrap();
    topic.put(b"b", b"v", u64::MAX).unwrap();
    // One exact-fit publication still leaves the continuation usable.
    assert_eq!(
        send(late.poll(&topic, Some(full)).unwrap()).bytes(),
        expected
    );
    let output = send(early.poll(&topic, None).unwrap());
    assert_eq!(output.bytes(), wire(put(3, b"b")));
    output.written(1).unwrap();
    for _ in 0..2 {
        topic.put(b"b", b"v", u64::MAX).unwrap();
    }
    assert_eq!(
        late.poll(&topic, Some(full)).err(),
        Some(Error::Topic(TopicError::Lagged))
    );
    assert_eq!(
        early.poll(&topic, None).err(),
        Some(Error::Topic(TopicError::Lagged))
    );
    let mut early = Subscriber::new(vec![0; 128]).unwrap();
    let mut fresh = Snapshot::new(&topic);
    fresh.step(&topic, &mut bytes, 16).unwrap();
    assert_eq!(
        send(
            early
                .poll(&topic, Some(fresh.image(&bytes).unwrap()))
                .unwrap()
        )
        .bytes(),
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
            let output = send(reader.poll(&topic, None).unwrap());
            received.push(output.bytes()[0]);
            output.written(1).unwrap();
        }
        assert_eq!(received, [&batch[..], &delete].concat());
    }
}

#[test]
fn fragmented_subscription_request_never_hands_off_before_ready_is_sent() {
    let mut slots = [Slot::EMPTY];
    let mut history = [0; 16];
    let mut topic = Topic::new(&mut slots, std::alloc::System, 2, &mut history, 0).unwrap();
    topic.put(b"a", b"v", 9).unwrap();
    for split in 0..8 {
        for after in [0u64, 1] {
            let bytes = after.to_be_bytes();
            let mut reader = Subscriber::connecting(vec![0; HEADER + 2]).unwrap();
            let mut request = receive(reader.poll(&topic, None).unwrap());
            request.buffer()[..split].copy_from_slice(&bytes[..split]);
            request.received(&topic, split).unwrap();
            assert!(!reader.joining());
            assert!(!reader.has_pending(&topic, None).unwrap());
            assert_eq!(
                receive(reader.poll(&topic, None).unwrap()).received(&topic, 9 - split),
                Err(Error::InvalidProgress)
            );
            let mut request = receive(reader.poll(&topic, None).unwrap());
            request.buffer().copy_from_slice(&bytes[split..]);
            request.received(&topic, 8 - split).unwrap();
            assert!(!reader.is_connecting());
            assert_eq!(reader.joining(), after == 0);
            if after == 0 {
                assert!(matches!(
                    reader.poll(&topic, None),
                    Ok(Action::AwaitSnapshot)
                ));
                continue;
            }
            assert!(reader.continuation().is_none());
            let output = send(reader.poll(&topic, None).unwrap());
            assert_eq!(output.bytes(), wire(Frame::Ready { head: 1 }));
            output.written(HEADER - 1).unwrap();
            assert!(reader.continuation().is_none());
            send(reader.poll(&topic, None).unwrap()).written(1).unwrap();
            assert!(reader.continuation().is_some());
        }
    }
}

#[test]
fn extended_joins_are_unambiguous_and_incremental() {
    let mut slots = [Slot::EMPTY];
    let mut history = [0; 16];
    let topic = Topic::new(&mut slots, std::alloc::System, 2, &mut history, 0).unwrap();
    for (tag, result) in [
        (0, Err(Error::Topic(TopicError::InvalidProgress))),
        (1, Ok(Some(Join::Replica))),
        (2, Err(Error::InvalidCommand)),
        (255, Err(Error::InvalidCommand)),
    ] {
        let mut reader = Subscriber::connecting(vec![0; HEADER]).unwrap();
        for byte in u64::MAX.to_be_bytes() {
            let mut request = receive(reader.poll(&topic, None).unwrap());
            request.buffer()[0] = byte;
            assert_eq!(request.received(&topic, 1), Ok(None));
        }
        assert!(reader.is_connecting());
        let mut request = receive(reader.poll(&topic, None).unwrap());
        assert_eq!(request.buffer().len(), 1);
        assert_eq!(request.received(&topic, 2), Err(Error::InvalidProgress));
        let mut request = receive(reader.poll(&topic, None).unwrap());
        request.buffer()[0] = tag;
        assert_eq!(request.received(&topic, 1), result);
        assert_eq!(reader.joining(), tag == 1);
        assert!(reader.continuation().is_none());
    }
    let mut bytes = [0; 9];
    assert_eq!(Join::After(0).encode(&mut bytes), &[0; 8]);
    assert_eq!(
        Join::After(u64::MAX - 1).encode(&mut bytes),
        &(u64::MAX - 1).to_be_bytes()
    );
    for (tag, request) in [
        (0, Join::After(u64::MAX).encode(&mut [0; 9])),
        (1, Join::Replica.encode(&mut [0; 9])),
        (2, &offer_prefix(42)[..9]),
    ] {
        assert_eq!(request[..8], u64::MAX.to_be_bytes());
        assert_eq!(request[8..], [tag]);
    }
}

#[test]
fn dropped_offers_and_invalid_counts_do_not_commit_progress() {
    let mut slots = [Slot::EMPTY];
    let mut history = [0; 128];
    let mut topic = Topic::new(&mut slots, std::alloc::System, 2, &mut history, 0).unwrap();
    let mut reader = Subscriber::connecting(vec![0; HEADER + 2]).unwrap();
    receive(reader.poll(&topic, None).unwrap())
        .buffer()
        .fill(42);
    let mut request = receive(reader.poll(&topic, None).unwrap());
    request.buffer().copy_from_slice(&0u64.to_be_bytes());
    request.received(&topic, 8).unwrap();

    let mut snapshot = Snapshot::new(&topic);
    let mut bytes = [0; HEADER];
    assert!(matches!(
        reader.poll(&topic, Some(snapshot.image(&bytes).unwrap())),
        Ok(Action::AwaitSnapshot)
    ));
    snapshot.step(&topic, &mut bytes, 1).unwrap();
    let image = snapshot.image(&bytes).unwrap();
    let output = send(reader.poll(&topic, Some(image)).unwrap());
    assert_eq!(output.written(HEADER + 1), Err(Error::InvalidProgress));
    assert!(reader.joining());
    send(reader.poll(&topic, Some(image)).unwrap())
        .written(HEADER)
        .unwrap();
    assert!(matches!(reader.poll(&topic, None), Ok(Action::Idle)));

    topic.put(b"a", b"v", u64::MAX).unwrap();
    let first = wire(put(1, b"a"));
    assert_eq!(send(reader.poll(&topic, None).unwrap()).bytes(), first);
    let output = send(reader.poll(&topic, None).unwrap());
    topic.delete(b"a").unwrap();
    assert_eq!(output.bytes(), first);
    output.written(1).unwrap();
    let output = send(reader.poll(&topic, None).unwrap());
    assert_eq!(output.bytes(), &first[1..]);
    output.written(first.len() - 1).unwrap();
    assert_eq!(
        send(reader.poll(&topic, None).unwrap()).bytes(),
        wire(Frame::Delete { seq: 2, key: b"a" })
    );
}

#[test]
fn superseded_references_yield_without_waiting_for_a_new_write() {
    let mut slots = [Slot::EMPTY];
    let mut history = [0; 16 * 300];
    let mut topic = Topic::new(&mut slots, std::alloc::System, 2, &mut history, 0).unwrap();
    topic.put(b"a", b"v", u64::MAX).unwrap();
    let mut reader = Subscriber::connecting(vec![0; HEADER + 2]).unwrap();
    let mut request = receive(reader.poll(&topic, None).unwrap());
    request.buffer().copy_from_slice(&1u64.to_be_bytes());
    request.received(&topic, 8).unwrap();
    for _ in 0..300 {
        topic.put(b"a", b"v", u64::MAX).unwrap();
    }
    assert!(matches!(reader.poll(&topic, None), Ok(Action::Retry)));
    let output = send(reader.poll(&topic, None).unwrap());
    assert_eq!(output.bytes(), wire(put(301, b"a")));
    output.written(HEADER + 2).unwrap();
    assert_eq!(
        send(reader.poll(&topic, None).unwrap()).bytes(),
        wire(Frame::Ready { head: 301 })
    );
}

#[test]
fn encoding_failures_preserve_snapshot_and_individual_positions() {
    let mut slots = [Slot::EMPTY];
    let mut history = [0; 128];
    let mut topic = Topic::new(&mut slots, std::alloc::System, 2, &mut history, 0).unwrap();
    topic.put(b"k", b"v", u64::MAX).unwrap();
    let mut scratch = [0; 128];
    let mut image = Snapshot::new(&topic);
    for failure in [Err(Error::InvalidCapacity), Ok(0)] {
        assert!(
            image
                .step_encoded(&topic, &mut scratch, 2, |_| failure)
                .is_err()
        );
        assert_eq!(image.used(), 0);
        assert!(!image.is_ready());
    }
    let raw = [wire(put(1, b"k")), wire(Frame::Ready { head: 1 })].concat();
    image
        .step_encoded(&topic, &mut scratch, 2, |chunk| {
            assert_eq!(chunk, raw);
            Ok(1)
        })
        .unwrap();
    assert_eq!(image.used(), 1);
    assert!(image.is_ready());
    let mut reader = Subscriber::new(vec![0; HEADER + 2]).unwrap();
    let snapshot = image.image(&[42]).unwrap();
    send(
        reader
            .poll_encoded(&topic, Some(snapshot), |_, _| panic!("encoded twice"))
            .unwrap(),
    )
    .written(1)
    .unwrap();
    let start = reader.continuation().unwrap();
    topic.delete(b"k").unwrap();
    for failure in [Err(Error::InvalidCapacity), Ok(0), Ok(usize::MAX)] {
        assert!(reader.poll_encoded(&topic, None, |_, _| failure).is_err());
        assert!(reader.continuation() == Some(start));
    }
    let out = send(
        reader
            .poll_encoded(&topic, None, |buf, n| {
                assert_eq!(&buf[..n], wire(Frame::Delete { seq: 2, key: b"k" }));
                buf[..2].copy_from_slice(b"ok");
                Ok(2)
            })
            .unwrap(),
    );
    assert_eq!(out.bytes(), b"ok");
    out.written(1).unwrap();
    let rest = send(
        reader
            .poll_encoded(&topic, None, |_, _| panic!("encoded twice"))
            .unwrap(),
    );
    assert_eq!(rest.bytes(), b"k");
    rest.written(1).unwrap();
    assert_eq!(
        topic.has_pending(&reader.continuation().unwrap()),
        Ok(false)
    );
}
