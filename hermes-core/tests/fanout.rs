use hermes_core::{Cursor, Error, Fanout, FanoutError::*, Frame, HEADER, Log, Reader, Ring, Slot};

fn capture<'a>(tx: &Fanout<'_>, out: &'a mut [u8]) -> (Vec<Frame<'a>>, Reader) {
    let mut join = tx.rolling();
    let mut used = 0;
    while join.live().is_none() {
        used += tx.stage(&mut join, &mut out[used..]).unwrap();
    }
    let mut frames = Vec::new();
    let mut input = &out[..used];
    while !input.is_empty() {
        let (frame, rest) = Frame::decode(input).unwrap().unwrap();
        frames.push(frame);
        input = rest;
    }
    (frames, join.live().unwrap())
}

// Force a short write at every byte, including headers that straddle the ring edge.
fn drain(tx: &Fanout<'_>, reader: &mut Reader, out: &mut Vec<u8>) {
    while let [byte, ..] = tx.pending(reader).unwrap() {
        out.push(*byte);
        tx.written(reader, 1).unwrap();
    }
}

#[test]
fn rejected_ring_leaves_preloaded_log_available_for_retry() {
    let mut slots = [Slot::default()];
    let mut arena = [0; 2];
    let mut log = Log::new(&mut slots, &mut arena, 0).unwrap();
    log.put(b"k", b"v", 9).unwrap();
    assert!(matches!(
        Ring::new(&mut [0; HEADER - 1]),
        Err(FrameTooLarge)
    ));
    let entry = log.get(b"k").unwrap();
    assert_eq!((entry.value, entry.seq), (&b"v"[..], 1));

    let mut bytes = [0; HEADER + 2];
    let ring = Ring::new(&mut bytes).unwrap();
    let tx = Fanout::new(log, ring);
    let mut out = [0; 2 * HEADER + 2];
    let (frames, _) = capture(&tx, &mut out);
    assert!(
        matches!(frames.as_slice(), [Frame::Put(e), Frame::Ready { head: 1 }]
        if e.key == b"k" && e.value == b"v" && e.seq == 1)
    );
}

#[test]
fn lag_checks_do_not_advance_a_join_or_expose_a_reader_before_ready() {
    let mut slots = [Slot::default()];
    let mut arena = [0; 2];
    let mut ring = [0; HEADER + 2];
    let log = Log::new(&mut slots, &mut arena, 0).unwrap();
    let mut tx = Fanout::new(log, Ring::new(&mut ring).unwrap());
    let stalled = tx.rolling();
    let mut join = tx.rolling();
    tx.put(b"k", b"v", 9).unwrap();
    assert_eq!(tx.check_lag(&join), Ok(()));
    assert!(join.live().is_none());
    let mut out = [0; HEADER + 2];
    assert_eq!(tx.stage(&mut join, &mut out), Ok(out.len()));
    assert!(join.live().is_none());
    tx.remove(b"k").unwrap();
    assert_eq!(tx.check_lag(&stalled), Err(Lagged));
    assert_eq!(tx.check_lag(&join), Ok(()));
    assert_eq!(tx.stage(&mut join, &mut out), Ok(HEADER));
    assert_eq!(
        Frame::decode(&out[..HEADER]),
        Ok(Some((Frame::Ready { head: 1 }, &[][..])))
    );
    let live = tx.pending(&join.live().unwrap()).unwrap();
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
    let log = Log::new(&mut slots, &mut bytes, 0).unwrap();
    let mut tx = Fanout::new(log, Ring::new(&mut ring).unwrap());
    let mut buf = [0; HEADER * 2 + 12];
    let (initial, mut fast) = capture(&tx, &mut buf);
    let mut cursor = Cursor::default();
    for frame in initial {
        cursor.accept(frame).unwrap();
    }
    let mut slow = fast;
    tx.put(b"a", b"1", 5).unwrap();
    tx.written(&mut slow, 1).unwrap();
    tx.put(b"b", b"2", 6).unwrap();
    let mut received = Vec::new();
    drain(&tx, &mut fast, &mut received);
    for i in 0..30 {
        tx.put(b"a", &b"payload"[..i % 8], 5).unwrap();
        drain(&tx, &mut fast, &mut received);
    }
    assert_eq!(tx.pending(&slow), Err(Lagged));
    let mut input = received.as_slice();
    for seq in 1..=32 {
        let (frame, rest) = Frame::decode(input).unwrap().unwrap();
        cursor.accept(frame).unwrap();
        let Frame::Put(e) = frame else { panic!() };
        assert_eq!(e.seq, seq);
        if seq > 2 {
            assert_eq!(e.value, &b"payload"[..(seq as usize - 3) % 8]);
        }
        input = rest;
    }
    assert!(input.is_empty());
    tx.advance(5).unwrap();
    let (snapshot, mut fresh) = capture(&tx, &mut buf);
    assert!(
        matches!(snapshot.as_slice(), [Frame::Put(e), Frame::Ready {head:32}] if e.key == b"b")
    );
    tx.remove(b"b").unwrap();
    received.clear();
    drain(&tx, &mut fresh, &mut received);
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
    let log = Log::new(&mut slots, &mut bytes, 0).unwrap();
    let mut tx = Fanout::new(log, Ring::new(&mut ring).unwrap());
    let mut reader = capture(&tx, &mut [0; HEADER * 2 + 8]).1;
    tx.put(b"a", b"x", 1).unwrap();
    tx.remove(b"b").unwrap();
    assert_eq!(tx.put(b"a", b"xx", 2), Err(FrameTooLarge));
    assert_eq!(tx.put(b"b", b"", 2), Err(Storage(Error::KeysFull)));
    assert_eq!(tx.written(&mut reader, HEADER + 3), Err(InvalidProgress));
    tx.written(&mut reader, 0).unwrap();
    let (frame, rest) = Frame::decode(tx.pending(&reader).unwrap())
        .unwrap()
        .unwrap();
    assert!(rest.is_empty());
    assert_eq!(
        capture(&tx, &mut [0; HEADER * 2 + 8]).0,
        [frame, Frame::Ready { head: 1 }]
    );

    // The delete leaves exactly one byte of the put in the ring.
    tx.written(&mut reader, HEADER).unwrap();
    let mut just_in_time = reader;
    tx.written(&mut just_in_time, 1).unwrap();
    tx.remove(b"a").unwrap();
    assert_eq!(tx.pending(&reader), Err(Lagged));
    assert_eq!(tx.pending(&just_in_time), Ok(&b"x"[..]));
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
            let log = Log::new(&mut slots, &mut arena, 1).unwrap();
            let mut tx = Fanout::new(log, Ring::new(&mut ring).unwrap());
            for _ in 0..round {
                tx.put(b"", &[0; 7], 1).unwrap();
            }
            let mut reader = capture(&tx, &mut [0; HEADER * 2 + 8]).1;
            tx.put(key, value, 9).unwrap();
            let mut wire = Vec::new();
            drain(&tx, &mut reader, &mut wire);
            let seq = (round + 1) as u64;
            let (put, rest) = Frame::decode(&wire).unwrap().unwrap();
            assert!(rest.is_empty());
            assert!(
                matches!(put, Frame::Put(e) if e.seq == seq && e.key == key && e.value == value && e.expires_at == 9)
            );
            assert_eq!(
                capture(&tx, &mut [0; HEADER * 2 + 8]).0,
                [put, Frame::Ready { head: seq }]
            );

            tx.remove(key).unwrap();
            wire.clear();
            drain(&tx, &mut reader, &mut wire);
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
    let log = Log::new(&mut slots, &mut arena, 10).unwrap();
    let mut tx = Fanout::new(log, Ring::new(&mut ring).unwrap());
    let mut reader = capture(&tx, &mut [0; HEADER * 2 + 8]).1;
    tx.put(b"a", b"1", 20).unwrap();
    let original = tx.pending(&reader).unwrap().to_vec();
    let end = capture(&tx, &mut [0; HEADER * 2 + 8]).1;

    assert_eq!(tx.put(b"a", b"xx", 20), Err(Storage(Error::BytesFull)));
    assert_eq!(tx.put(b"a", b"xxx", 10), Err(FrameTooLarge));
    assert_eq!(tx.written(&mut reader, usize::MAX), Err(InvalidProgress));
    assert_eq!(tx.pending(&reader).unwrap(), original);
    assert!(tx.pending(&end).unwrap().is_empty());
    let (frame, _) = Frame::decode(&original).unwrap().unwrap();
    assert_eq!(
        capture(&tx, &mut [0; HEADER * 2 + 8]).0,
        [frame, Frame::Ready { head: 1 }]
    );

    tx.put(b"a", b"xx", 10).unwrap(); // Fits the ring. Expired puts need no arena.
    assert_eq!(
        capture(&tx, &mut [0; HEADER * 2 + 8]).0,
        [Frame::Ready { head: 2 }]
    );
    let mut reader = end;
    let mut wire = Vec::new();
    drain(&tx, &mut reader, &mut wire);
    assert!(
        matches!(Frame::decode(&wire), Ok(Some((Frame::Put(e), []))) if e.seq == 2 && e.key == b"a" && e.value == b"xx" && e.expires_at == 10)
    );
}

#[test]
fn retry_after_empty_replay_buffer_keeps_the_same_handoff() {
    let mut slots = [Slot::default()];
    let mut arena = [0; 2];
    let mut ring = [0; 2 * (HEADER + 2)];
    let log = Log::new(&mut slots, &mut arena, 0).unwrap();
    let mut tx = Fanout::new(log, Ring::new(&mut ring).unwrap());
    let mut join = tx.rolling();
    tx.put(b"k", b"v", 9).unwrap();
    assert_eq!(tx.stage(&mut join, &mut []), Err(FrameTooLarge));
    tx.remove(b"k").unwrap();

    let mut out = [0; HEADER + 2];
    assert_eq!(tx.stage(&mut join, &mut out), Ok(out.len()));
    assert!(matches!(Frame::decode(&out), Ok(Some((Frame::Put(e), []))) if e.seq == 1));
    assert_eq!(tx.stage(&mut join, &mut out), Ok(HEADER));
    assert_eq!(
        Frame::decode(&out[..HEADER]),
        Ok(Some((Frame::Ready { head: 1 }, &[][..])))
    );
    assert_eq!(tx.stage(&mut join, &mut out), Err(InvalidProgress));
    let live = tx.pending(&join.live().unwrap()).unwrap();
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
    let mut tx = Fanout::new(log, Ring::new(&mut ring).unwrap());
    let reader = capture(&tx, &mut [0; HEADER * 2 + 8]).1;
    assert_eq!(tx.remove(b"a"), Err(FrameTooLarge));
    assert_eq!(tx.remove(b"b"), Ok(()));
    assert!(tx.pending(&reader).unwrap().is_empty());
    assert!(
        matches!(capture(&tx, &mut [0; HEADER * 2 + 8]).0.as_slice(),
        [Frame::Put(e), Frame::Ready { head: 1 }] if e.key == b"a")
    );
    tx.advance(3).unwrap();
    tx.put(b"", b"", 4).unwrap();
    assert_eq!(tx.pending(&reader).unwrap().len(), HEADER);
}
