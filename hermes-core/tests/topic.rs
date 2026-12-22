use hermes_core::{
    Error, Frame, HEADER, Log, Slot, StreamValidator, Subscription, Topic, TopicError::*,
};

fn capture<'a>(
    topic: &Topic<'_, std::alloc::System>,
    out: &'a mut [u8],
) -> (Vec<Frame<'a>>, Subscription) {
    let mut join = topic.subscribe();
    let mut used = 0;
    while !join.is_ready() {
        used += topic.read(&mut join, &mut out[used..]).unwrap();
    }
    let mut frames = Vec::new();
    let mut input = &out[..used];
    while !input.is_empty() {
        let (frame, rest) = Frame::decode(input).unwrap().unwrap();
        frames.push(frame);
        input = rest;
    }
    (frames, join)
}

fn drain(topic: &Topic<'_, std::alloc::System>, reader: &mut Subscription, out: &mut Vec<u8>) {
    let mut buf = [0; 128];
    while topic.has_pending(reader).unwrap() {
        let n = topic.read(reader, &mut buf).unwrap();
        out.extend_from_slice(&buf[..n]);
    }
}

#[test]
fn combined_history_requires_one_reference_and_key_storage() {
    let mut history = [0; HEADER];
    assert!(matches!(
        Topic::new(&mut [], std::alloc::System, 0, &mut history[..15], 0),
        Err(FrameTooLarge)
    ));
    let topic = Topic::new(&mut [], std::alloc::System, 0, &mut history, 0).unwrap();
    let mut out = [0; HEADER];
    let (frames, cursor) = capture(&topic, &mut out);
    assert_eq!(frames, [Frame::Ready { head: 0 }]);
    assert_eq!(topic.has_pending(&cursor), Ok(false));
}

#[test]
fn undersized_history_leaves_preloaded_log_available_for_retry() {
    let mut slots = [Slot::EMPTY];
    let mut log = Log::new(&mut slots, std::alloc::System, 2, 0).unwrap();
    log.put(b"k", b"v", 9).unwrap();
    let mut short = [0; 15];
    let Err(log) = Topic::from_log(log, &mut short) else {
        panic!("undersized history accepted");
    };
    let entry = log.get(b"k").unwrap();
    assert_eq!((entry.value, entry.seq), (&b"v"[..], 1));

    let mut bytes = [0; HEADER + 2];
    let topic = Topic::from_log(log, &mut bytes).unwrap();
    let mut out = [0; 2 * HEADER + 2];
    let (frames, _) = capture(&topic, &mut out);
    assert!(
        matches!(frames.as_slice(), [Frame::Put(e), Frame::Ready { head: 1 }]
        if e.key == b"k" && e.value == b"v" && e.seq == 1)
    );
}

#[test]
fn lag_checks_and_retry_preserve_progress() {
    let mut slots = [Slot::EMPTY];
    let mut ring = [0; HEADER + 2];
    let mut topic = Topic::new(&mut slots, std::alloc::System, 2, &mut ring, 0).unwrap();
    let stalled = topic.subscribe();
    let mut join = topic.subscribe();
    topic.put(b"k", b"v", 9).unwrap();
    assert_eq!(topic.has_pending(&join), Ok(true));
    assert!(!join.is_ready());
    assert_eq!(topic.read(&mut join, &mut []), Err(FrameTooLarge));
    let mut out = [0; HEADER + 2];
    assert_eq!(topic.read(&mut join, &mut out), Ok(out.len()));
    assert!(!join.is_ready());
    topic.delete(b"k").unwrap();
    assert_eq!(topic.has_pending(&stalled), Err(Lagged));
    assert_eq!(topic.has_pending(&join), Ok(true));
    assert_eq!(topic.read(&mut join, &mut out), Ok(HEADER));
    assert_eq!(
        Frame::decode(&out[..HEADER]),
        Ok(Some((Frame::Ready { head: 1 }, &[][..])))
    );
    let n = topic.read(&mut join, &mut out).unwrap();
    let live = &out[..n];
    assert_eq!(
        Frame::decode(live),
        Ok(Some((Frame::Delete { seq: 2, key: b"k" }, &[][..])))
    );
}

#[test]
fn stalled_mid_frame_recovers_from_a_replacement_snapshot() {
    let mut slots = [Slot::EMPTY; 2];
    let mut ring = [0; 2 * (HEADER + 2)];
    let mut topic = Topic::new(&mut slots, std::alloc::System, 12, &mut ring, 0).unwrap();
    let mut buf = [0; HEADER * 2 + 12];
    let (initial, mut fast) = capture(&topic, &mut buf);
    let mut validator = StreamValidator::default();
    for frame in initial {
        validator.accept(frame).unwrap();
    }
    let mut slow = fast;
    topic.put(b"a", b"1", 5).unwrap();
    // A transport can hold a partially sent frame after advancing its cursor.
    let n = topic.read(&mut slow, &mut buf).unwrap();
    assert_eq!(n, HEADER + 2);
    topic.put(b"b", b"2", 6).unwrap();
    let mut received = Vec::new();
    drain(&topic, &mut fast, &mut received);
    for i in 0..30 {
        topic.put(b"a", &b"payload"[..i % 8], 5).unwrap();
        drain(&topic, &mut fast, &mut received);
    }
    assert_eq!(topic.has_pending(&slow), Err(Lagged));
    let mut input = received.as_slice();
    for seq in 1..=32 {
        let (frame, rest) = Frame::decode(input).unwrap().unwrap();
        validator.accept(frame).unwrap();
        let Frame::Put(e) = frame else { panic!() };
        assert_eq!(e.seq, seq);
        if seq > 2 {
            assert_eq!(e.value, &b"payload"[..(seq as usize - 3) % 8]);
        }
        input = rest;
    }
    assert!(input.is_empty());
    topic.advance(5).unwrap();
    let (snapshot, mut fresh) = capture(&topic, &mut buf);
    assert!(
        matches!(snapshot.as_slice(), [Frame::Put(e), Frame::Ready {head:32}] if e.key == b"b")
    );
    topic.delete(b"b").unwrap();
    received.clear();
    drain(&topic, &mut fresh, &mut received);
    assert_eq!(
        Frame::decode(&received),
        Ok(Some((Frame::Delete { seq: 33, key: b"b" }, &[][..])))
    );
}

#[test]
fn keys_must_fit_but_values_can_exceed_history() {
    let mut slots = [Slot::EMPTY];
    let mut index = [0; 8];
    let mut keys = [0; 5];
    let mut topic = Topic::with_history(
        &mut slots,
        std::alloc::System,
        1025,
        &mut index,
        &mut keys,
        0,
    )
    .unwrap();
    let mut r = capture(&topic, &mut [0; HEADER]).1;
    topic.put(b"a", &[7; 1024], 9).unwrap();
    assert_eq!(topic.put(b"bb", b"", 9), Err(FrameTooLarge));
    assert_eq!(topic.put(b"b", b"", 9), Err(Storage(Error::KeysFull)));
    let mut out = [0; HEADER + 1025];
    assert_eq!(topic.read(&mut r, &mut out[..1024]), Err(FrameTooLarge));
    assert_eq!(topic.read(&mut r, &mut out), Ok(out.len()));
    assert!(
        matches!(Frame::decode(&out),Ok(Some((Frame::Put(e),[]))) if e.seq==1 && e.value==[7;1024])
    );
    assert_eq!(topic.has_pending(&r), Ok(false));
}

#[test]
fn exact_fit_put_and_delete_at_every_ring_position() {
    // Four-byte empty removal records visit all 17 offsets of the key buffer.
    const CAPACITY: usize = HEADER + 8;
    for key_len in 0..=8 {
        let key = &[1; 8][..key_len];
        let value = &[2; 8][key_len..];
        for round in 0..CAPACITY {
            let mut slots = [Slot::EMPTY];
            let mut ring = [0; CAPACITY];
            let mut topic = Topic::new(&mut slots, std::alloc::System, 8, &mut ring, 1).unwrap();
            for _ in 0..round {
                topic.put(b"", &[0; 7], 1).unwrap();
            }
            let mut reader = capture(&topic, &mut [0; HEADER * 2 + 8]).1;
            topic.put(key, value, 9).unwrap();
            let mut wire = Vec::new();
            drain(&topic, &mut reader, &mut wire);
            let seq = (round + 1) as u64;
            let (put, rest) = Frame::decode(&wire).unwrap().unwrap();
            assert!(rest.is_empty());
            assert!(
                matches!(put, Frame::Put(e) if e.seq == seq && e.key == key && e.value == value && e.expires_at == 9)
            );
            assert_eq!(
                capture(&topic, &mut [0; HEADER * 2 + 8]).0,
                [put, Frame::Ready { head: seq }]
            );

            topic.delete(key).unwrap();
            wire.clear();
            drain(&topic, &mut reader, &mut wire);
            assert_eq!(
                Frame::decode(&wire),
                Ok(Some((Frame::Delete { seq: seq + 1, key }, &[][..])))
            );
        }
    }
}

#[test]
fn rejected_overwrites_leave_the_previous_frame_and_snapshot_intact() {
    let mut slots = [Slot::EMPTY];
    let mut ring = [0; HEADER + 3];
    let mut topic = Topic::new(&mut slots, std::alloc::System, 2, &mut ring, 10).unwrap();
    let mut reader = capture(&topic, &mut [0; HEADER * 2 + 8]).1;
    topic.put(b"a", b"1", 20).unwrap();
    let mut original = Vec::new();
    let mut copy = reader;
    drain(&topic, &mut copy, &mut original);
    let end = capture(&topic, &mut [0; HEADER * 2 + 8]).1;
    assert_eq!(topic.put(b"a", b"xx", 20), Err(Storage(Error::BytesFull)));
    assert_eq!(topic.put(&[0; 24], b"", 10), Err(FrameTooLarge));
    let mut again = Vec::new();
    drain(&topic, &mut reader, &mut again);
    assert_eq!(again, original);
    assert!(!topic.has_pending(&end).unwrap());
    let (frame, _) = Frame::decode(&original).unwrap().unwrap();
    assert_eq!(
        capture(&topic, &mut [0; HEADER * 2 + 8]).0,
        [frame, Frame::Ready { head: 1 }]
    );

    topic.put(b"a", b"xx", 10).unwrap(); // Fits the ring. Expired puts need no payload allocation.
    assert_eq!(
        capture(&topic, &mut [0; HEADER * 2 + 8]).0,
        [Frame::Ready { head: 2 }]
    );
    let mut reader = end;
    let mut wire = Vec::new();
    drain(&topic, &mut reader, &mut wire);
    assert!(matches!(
        Frame::decode(&wire),
        Ok(Some((Frame::Delete { seq: 2, key: b"a" }, [])))
    ));
}

#[test]
fn retry_after_short_read_follows_the_replacement() {
    let mut slots = [Slot::EMPTY];
    let mut history = [0; 32];
    let mut topic = Topic::new(&mut slots, std::alloc::System, 2, &mut history, 0).unwrap();
    let mut join = topic.subscribe();
    topic.put(b"k", b"v", 9).unwrap();
    assert_eq!(topic.read(&mut join, &mut []), Err(FrameTooLarge));
    topic.delete(b"k").unwrap();
    let mut bytes = Vec::new();
    drain(&topic, &mut join, &mut bytes);
    let (frame, rest) = Frame::decode(&bytes).unwrap().unwrap();
    assert_eq!(frame, Frame::Delete { seq: 2, key: b"k" });
    assert_eq!(
        Frame::decode(rest),
        Ok(Some((Frame::Ready { head: 2 }, &[][..])))
    );
}

#[test]
fn preloaded_keys_survive_oversized_delete() {
    let mut slots = [Slot::EMPTY];
    let mut ring = [0; 16];
    let mut log = Log::new(&mut slots, std::alloc::System, 5, 0).unwrap();
    log.put(b"abcde", b"", 3).unwrap();
    let mut topic = Topic::from_log(log, &mut ring).unwrap();
    let reader = capture(&topic, &mut [0; HEADER * 2 + 8]).1;
    assert_eq!(topic.delete(b"abcde"), Err(FrameTooLarge));
    assert_eq!(topic.delete(b"b"), Ok(()));
    assert!(!topic.has_pending(&reader).unwrap());
    assert!(
        matches!(capture(&topic, &mut [0; HEADER * 2 + 8]).0.as_slice(),
        [Frame::Put(e), Frame::Ready { head: 1 }] if e.key == b"abcde")
    );
    topic.advance(3).unwrap();
    topic.put(b"", b"", 4).unwrap();
    assert!(topic.has_pending(&reader).unwrap());
}

#[test]
fn one_stream_across_overwrite_ready_idle_and_lag() {
    let mut slots = [Slot::EMPTY];
    let mut history = [0; HEADER + 2];
    let mut topic = Topic::new(&mut slots, std::alloc::System, 2, &mut history, 0).unwrap();
    topic.put(b"k", b"1", 10).unwrap();
    let mut stream = topic.subscribe();
    topic.put(b"k", b"2", 10).unwrap();

    // The overwritten slot costs a step but does not mean the stream is idle.
    let mut out = [0; HEADER + 2];
    assert_eq!(topic.read(&mut stream, &mut out), Ok(0));
    assert_eq!(topic.has_pending(&stream), Ok(true));
    assert_eq!(topic.read(&mut stream, &mut out), Ok(out.len()));
    assert!(
        matches!(Frame::decode(&out), Ok(Some((Frame::Put(e), []))) if e.seq == 2 && e.value == b"2")
    );
    topic.delete(b"k").unwrap();
    assert_eq!(topic.read(&mut stream, &mut out), Ok(HEADER));
    assert_eq!(
        Frame::decode(&out[..HEADER]),
        Ok(Some((Frame::Ready { head: 2 }, &[][..])))
    );

    let mut stalled = stream;
    assert_eq!(topic.read(&mut stream, &mut []), Err(FrameTooLarge));
    assert_eq!(topic.read(&mut stream, &mut out), Ok(HEADER + 1));
    assert_eq!(
        Frame::decode(&out[..HEADER + 1]),
        Ok(Some((Frame::Delete { seq: 3, key: b"k" }, &[][..])))
    );
    assert_eq!(topic.has_pending(&stream), Ok(false));
    assert_eq!(topic.read(&mut stream, &mut out), Ok(0));

    topic.put(b"k", b"3", 10).unwrap();
    assert_eq!(topic.read(&mut stalled, &mut out), Err(Lagged));
    assert_eq!(topic.read(&mut stream, &mut out), Ok(out.len()));
    assert!(
        matches!(Frame::decode(&out), Ok(Some((Frame::Put(e), []))) if e.seq == 4 && e.value == b"3")
    );
    assert_eq!(topic.has_pending(&stream), Ok(false));
}

#[test]
fn resume_checks_both_retention_limits() {
    let mut slots = [Slot::EMPTY];
    let mut refs = [0; 32];
    let mut keys = [0; 5];
    let mut topic =
        Topic::with_history(&mut slots, std::alloc::System, 2, &mut refs, &mut keys, 0).unwrap();
    topic.put(b"a", b"1", 10).unwrap();
    topic.delete(b"a").unwrap();
    topic.put(b"b", b"2", 10).unwrap();
    topic.delete(b"b").unwrap();
    // The slot and the key storage were both reused. The first removal
    // must fail explicitly even though all four references still fit.
    let mut old = topic.resume(1).unwrap();
    let mut out = [0; HEADER + 1];
    assert_eq!(topic.read(&mut old, &mut out), Err(Lagged));
    let mut recent = topic.resume(2).unwrap();
    assert_eq!(topic.read(&mut recent, &mut []), Err(FrameTooLarge));
    assert_eq!(topic.read(&mut recent, &mut out), Ok(out.len()));
    assert_eq!(
        Frame::decode(&out),
        Ok(Some((Frame::Delete { seq: 4, key: b"b" }, &[][..])))
    );
    assert!(matches!(topic.resume(5), Err(InvalidProgress)));
    topic.put(b"c", b"3", 10).unwrap();
    assert!(topic.resume(1).is_ok());
    topic.put(b"c", b"4", 10).unwrap();
    assert!(matches!(topic.resume(1), Err(Lagged)));
}

#[test]
fn expiry_suppresses_a_missed_replacement_without_clobbering_reused_cells() {
    let mut slots = [Slot::EMPTY; 2];
    let mut history = [0; 32];
    let mut topic = Topic::new(&mut slots, std::alloc::System, 4, &mut history, 0).unwrap();
    topic.put(b"a", b"1", 10).unwrap();
    let mut reader = topic.resume(1).unwrap();
    topic.put(b"a", b"2", 1).unwrap();
    topic.put(b"b", b"3", 2).unwrap();
    topic.advance(1).unwrap();
    let mut bytes = vec![];
    drain(&topic, &mut reader, &mut bytes);
    let (first, rest) = Frame::decode(&bytes).unwrap().unwrap();
    assert_eq!(first, Frame::Delete { seq: 2, key: b"a" });
    let (second, rest) = Frame::decode(rest).unwrap().unwrap();
    assert!(matches!(second,Frame::Put(e) if e.seq==3));
    assert_eq!(
        Frame::decode(rest),
        Ok(Some((Frame::Ready { head: 3 }, &[][..])))
    );
    topic.put(b"a", b"4", 10).unwrap();
    topic.put(b"a", b"5", 10).unwrap();
    topic.advance(2).unwrap();
    bytes.clear();
    drain(&topic, &mut reader, &mut bytes);
    assert!(matches!(Frame::decode(&bytes),Ok(Some((Frame::Put(e), []))) if e.seq==5));
}

#[test]
fn stale_scan_yields_and_rechecks_the_head_before_ready() {
    let mut slots = [Slot::EMPTY];
    let mut history = [0; 16 * 300];
    let mut topic = Topic::new(&mut slots, std::alloc::System, 2, &mut history, 0).unwrap();
    let mut join = topic.subscribe();
    for _ in 0..299 {
        topic.put(b"k", b"x", 10).unwrap();
    }
    let mut out = [0; HEADER + 2];
    assert_eq!(topic.read(&mut join, &mut out), Ok(0));
    topic.put(b"k", b"y", 10).unwrap();
    let mut bytes = vec![];
    drain(&topic, &mut join, &mut bytes);
    let (first, rest) = Frame::decode(&bytes).unwrap().unwrap();
    assert!(matches!(first,Frame::Put(e) if e.seq==300 && e.value==b"y"));
    assert_eq!(
        Frame::decode(rest),
        Ok(Some((Frame::Ready { head: 300 }, &[][..])))
    );
}

#[test]
fn expiry_during_a_resume_scan_cannot_certify_the_previous_value() {
    let mut slots = [Slot::EMPTY; 2];
    let mut history = [0; 16];
    let mut topic = Topic::new(&mut slots, std::alloc::System, 4, &mut history, 0).unwrap();
    topic.put(b"a", b"1", 10).unwrap();
    topic.put(b"b", b"2", 10).unwrap();
    topic.put(b"a", b"3", 1).unwrap();
    let mut scan = topic.resume(1).unwrap();
    let mut out = [0; HEADER + 2];
    assert_eq!(topic.read(&mut scan, &mut out), Ok(out.len()));
    topic.advance(1).unwrap();
    assert_eq!(topic.read(&mut scan, &mut out), Err(Lagged));
    assert!(matches!(topic.resume(1), Err(Lagged)));
    let mut current = topic.resume(3).unwrap();
    assert_eq!(topic.read(&mut current, &mut out), Ok(HEADER));
    assert_eq!(
        Frame::decode(&out[..HEADER]),
        Ok(Some((Frame::Ready { head: 3 }, &[][..])))
    );
}
