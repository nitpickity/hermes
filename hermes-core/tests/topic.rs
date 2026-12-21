use hermes_core::{
    Error, Frame, HEADER, Log, Slot, StreamValidator, Subscription, Topic, TopicError::*,
};

fn capture<'a>(topic: &Topic<'_>, out: &'a mut [u8]) -> (Vec<Frame<'a>>, Subscription) {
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

// Force a short write at every byte, including headers that straddle the ring edge.
fn drain(topic: &Topic<'_>, reader: &mut Subscription, out: &mut Vec<u8>) {
    while let [byte, ..] = topic.pending(reader).unwrap() {
        out.push(*byte);
        topic.written(reader, 1).unwrap();
    }
}

#[test]
fn history_must_fit_at_least_one_header() {
    let mut history = [0; HEADER];
    assert!(matches!(
        Topic::new(&mut [], &mut [], &mut history[..HEADER - 1], 0),
        Err(FrameTooLarge)
    ));
    let topic = Topic::new(&mut [], &mut [], &mut history, 0).unwrap();
    let mut out = [0; HEADER];
    let (frames, cursor) = capture(&topic, &mut out);
    assert_eq!(frames, [Frame::Ready { head: 0 }]);
    assert!(topic.pending(&cursor).unwrap().is_empty());
}

#[test]
fn undersized_history_leaves_preloaded_log_available_for_retry() {
    let mut slots = [Slot::default()];
    let mut arena = [0; 2];
    let mut log = Log::new(&mut slots, &mut arena, 0).unwrap();
    log.put(b"k", b"v", 9).unwrap();
    let mut short = [0; HEADER - 1];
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
fn lag_checks_and_rejected_zero_copy_reads_preserve_progress() {
    let mut slots = [Slot::default()];
    let mut arena = [0; 2];
    let mut ring = [0; HEADER + 2];
    let mut topic = Topic::new(&mut slots, &mut arena, &mut ring, 0).unwrap();
    let stalled = topic.subscribe();
    let mut join = topic.subscribe();
    topic.put(b"k", b"v", 9).unwrap();
    assert_eq!(topic.has_pending(&join), Ok(true));
    assert!(!join.is_ready());
    assert_eq!(topic.pending(&join), Err(InvalidProgress));
    assert_eq!(topic.written(&mut join, 1), Err(InvalidProgress));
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
    let live = topic.pending(&join).unwrap();
    assert_eq!(
        Frame::decode(live),
        Ok(Some((Frame::Delete { seq: 2, key: b"k" }, &[][..])))
    );
}

#[test]
fn stalled_mid_frame_recovers_from_a_replacement_snapshot() {
    let mut slots = [Slot::default(); 2];
    let mut bytes = [0; 12];
    let mut ring = [0; 2 * (HEADER + 2)];
    let mut topic = Topic::new(&mut slots, &mut bytes, &mut ring, 0).unwrap();
    let mut buf = [0; HEADER * 2 + 12];
    let (initial, mut fast) = capture(&topic, &mut buf);
    let mut validator = StreamValidator::default();
    for frame in initial {
        validator.accept(frame).unwrap();
    }
    let mut slow = fast;
    topic.put(b"a", b"1", 5).unwrap();
    topic.written(&mut slow, 1).unwrap();
    topic.put(b"b", b"2", 6).unwrap();
    let mut received = Vec::new();
    drain(&topic, &mut fast, &mut received);
    for i in 0..30 {
        topic.put(b"a", &b"payload"[..i % 8], 5).unwrap();
        drain(&topic, &mut fast, &mut received);
    }
    assert_eq!(topic.pending(&slow), Err(Lagged));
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
fn rejected_mutations_and_short_writes_preserve_both_sides() {
    let mut slots = [Slot::default()];
    let mut bytes = [0; 8];
    let mut ring = [0; HEADER + 2];
    let mut topic = Topic::new(&mut slots, &mut bytes, &mut ring, 0).unwrap();
    let mut reader = capture(&topic, &mut [0; HEADER * 2 + 8]).1;
    topic.put(b"a", b"x", 1).unwrap();
    topic.delete(b"b").unwrap();
    assert_eq!(topic.put(b"a", b"xx", 2), Err(FrameTooLarge));
    assert_eq!(topic.put(b"b", b"", 2), Err(Storage(Error::KeysFull)));
    assert_eq!(topic.written(&mut reader, HEADER + 3), Err(InvalidProgress));
    topic.written(&mut reader, 0).unwrap();
    let (frame, rest) = Frame::decode(topic.pending(&reader).unwrap())
        .unwrap()
        .unwrap();
    assert!(rest.is_empty());
    assert_eq!(
        capture(&topic, &mut [0; HEADER * 2 + 8]).0,
        [frame, Frame::Ready { head: 1 }]
    );

    // The delete leaves exactly one byte of the put in the ring.
    topic.written(&mut reader, HEADER).unwrap();
    let mut just_in_time = reader;
    topic.written(&mut just_in_time, 1).unwrap();
    topic.delete(b"a").unwrap();
    assert_eq!(topic.pending(&reader), Err(Lagged));
    assert_eq!(topic.pending(&just_in_time), Ok(&b"x"[..]));
}

#[test]
fn exact_fit_put_and_delete_at_every_ring_position() {
    // A one-byte-short priming frame moves the write position back one byte.
    const CAPACITY: usize = HEADER + 8;
    for key_len in 0..=8 {
        let key = &[1; 8][..key_len];
        let value = &[2; 8][key_len..];
        for round in 0..CAPACITY {
            let mut slots = [Slot::default()];
            let mut arena = [0; 8];
            let mut ring = [0; CAPACITY];
            let mut topic = Topic::new(&mut slots, &mut arena, &mut ring, 1).unwrap();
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
    let mut slots = [Slot::default()];
    let mut arena = [0; 2];
    let mut ring = [0; HEADER + 3];
    let mut topic = Topic::new(&mut slots, &mut arena, &mut ring, 10).unwrap();
    let mut reader = capture(&topic, &mut [0; HEADER * 2 + 8]).1;
    topic.put(b"a", b"1", 20).unwrap();
    let original = topic.pending(&reader).unwrap().to_vec();
    let end = capture(&topic, &mut [0; HEADER * 2 + 8]).1;

    assert_eq!(topic.put(b"a", b"xx", 20), Err(Storage(Error::BytesFull)));
    assert_eq!(topic.put(b"a", b"xxx", 10), Err(FrameTooLarge));
    assert_eq!(topic.written(&mut reader, usize::MAX), Err(InvalidProgress));
    assert_eq!(topic.pending(&reader).unwrap(), original);
    assert!(topic.pending(&end).unwrap().is_empty());
    let (frame, _) = Frame::decode(&original).unwrap().unwrap();
    assert_eq!(
        capture(&topic, &mut [0; HEADER * 2 + 8]).0,
        [frame, Frame::Ready { head: 1 }]
    );

    topic.put(b"a", b"xx", 10).unwrap(); // Fits the ring. Expired puts need no arena.
    assert_eq!(
        capture(&topic, &mut [0; HEADER * 2 + 8]).0,
        [Frame::Ready { head: 2 }]
    );
    let mut reader = end;
    let mut wire = Vec::new();
    drain(&topic, &mut reader, &mut wire);
    assert!(
        matches!(Frame::decode(&wire), Ok(Some((Frame::Put(e), []))) if e.seq == 2 && e.key == b"a" && e.value == b"xx" && e.expires_at == 10)
    );
}

#[test]
fn retry_after_empty_replay_buffer_keeps_the_same_handoff() {
    let mut slots = [Slot::default()];
    let mut arena = [0; 2];
    let mut ring = [0; 2 * (HEADER + 2)];
    let mut topic = Topic::new(&mut slots, &mut arena, &mut ring, 0).unwrap();
    let mut join = topic.subscribe();
    topic.put(b"k", b"v", 9).unwrap();
    assert_eq!(topic.read(&mut join, &mut []), Err(FrameTooLarge));
    topic.delete(b"k").unwrap();

    let mut out = [0; HEADER + 2];
    assert_eq!(topic.read(&mut join, &mut out), Ok(out.len()));
    assert!(matches!(Frame::decode(&out), Ok(Some((Frame::Put(e), []))) if e.seq == 1));
    assert_eq!(topic.read(&mut join, &mut out), Ok(HEADER));
    assert_eq!(
        Frame::decode(&out[..HEADER]),
        Ok(Some((Frame::Ready { head: 1 }, &[][..])))
    );
    assert!(join.is_ready());
    let live = topic.pending(&join).unwrap();
    assert_eq!(
        Frame::decode(live),
        Ok(Some((Frame::Delete { seq: 2, key: b"k" }, &[][..])))
    );
}

#[test]
fn header_only_ring_preserves_preloaded_keys_on_oversized_delete() {
    let mut slots = [Slot::default()];
    let mut arena = [0; 1];
    let mut ring = [0; HEADER];
    let mut log = Log::new(&mut slots, &mut arena, 0).unwrap();
    log.put(b"a", b"", 3).unwrap();
    let mut topic = Topic::from_log(log, &mut ring).unwrap();
    let reader = capture(&topic, &mut [0; HEADER * 2 + 8]).1;
    assert_eq!(topic.delete(b"a"), Err(FrameTooLarge));
    assert_eq!(topic.delete(b"b"), Ok(()));
    assert!(topic.pending(&reader).unwrap().is_empty());
    assert!(
        matches!(capture(&topic, &mut [0; HEADER * 2 + 8]).0.as_slice(),
        [Frame::Put(e), Frame::Ready { head: 1 }] if e.key == b"a")
    );
    topic.advance(3).unwrap();
    topic.put(b"", b"", 4).unwrap();
    assert_eq!(topic.pending(&reader).unwrap().len(), HEADER);
}

#[test]
fn one_stream_across_overwrite_ready_idle_and_lag() {
    let mut slots = [Slot::default()];
    let mut arena = [0; 2];
    let mut history = [0; HEADER + 2];
    let mut topic = Topic::new(&mut slots, &mut arena, &mut history, 0).unwrap();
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
    for byte in &mut out[..HEADER + 1] {
        assert_eq!(topic.read(&mut stream, core::slice::from_mut(byte)), Ok(1));
    }
    assert_eq!(
        Frame::decode(&out[..HEADER + 1]),
        Ok(Some((Frame::Delete { seq: 3, key: b"k" }, &[][..])))
    );
    assert_eq!(topic.has_pending(&stream), Ok(false));
    assert_eq!(topic.read(&mut stream, &mut out), Ok(0));

    topic.put(b"k", b"3", 10).unwrap();
    assert_eq!(topic.read(&mut stalled, &mut out), Err(Lagged));
    // The new frame wraps. Borrow the suffix after reading its first byte.
    assert_eq!(topic.read(&mut stream, &mut out), Ok(1));
    out[1..].copy_from_slice(topic.pending(&stream).unwrap());
    topic.written(&mut stream, out.len() - 1).unwrap();
    assert!(
        matches!(Frame::decode(&out), Ok(Some((Frame::Put(e), []))) if e.seq == 4 && e.value == b"3")
    );
    assert_eq!(topic.has_pending(&stream), Ok(false));
}
