use hermes_transfer::{Cursor, Error, Fanout, FanoutError::*, Frame, HEADER, Log, Reader, Slot};

// Force a short write at every byte, including headers that straddle the ring edge.
fn drain(tx: &Fanout<'_>, reader: &mut Reader, out: &mut Vec<u8>) {
    while let [byte, ..] = tx.pending(reader).unwrap() {
        out.push(*byte);
        tx.written(reader, 1).unwrap();
    }
}

#[test]
fn stalled_mid_frame_recovers_from_a_replacement_snapshot() {
    let mut slots = [Slot::default(); 2];
    let mut bytes = [0; 12];
    let mut ring = [0; 2 * (HEADER + 2)];
    let log = Log::new(&mut slots, &mut bytes, 0).unwrap();
    let mut tx = Fanout::new(log, &mut ring).unwrap();
    let (initial, mut fast) = tx.subscribe();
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
    let (snapshot, mut fresh) = tx.subscribe();
    assert!(
        matches!(snapshot.collect::<Vec<_>>().as_slice(), [Frame::Put(e), Frame::Ready {head:32}] if e.key == b"b")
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
    let mut tx = Fanout::new(log, &mut ring).unwrap();
    let (_, mut reader) = tx.subscribe();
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
        tx.subscribe().0.collect::<Vec<_>>(),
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
