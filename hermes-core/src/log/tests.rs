use super::*;

#[test]
fn exhausted_sequence_still_allows_expiration() {
    let mut slots = [Slot::default()];
    let mut log = Log::new(&mut slots, &mut [], 0).unwrap();
    log.head_seq = u64::MAX - 1;
    assert_eq!(log.put(b"", b"", 1), Ok(u64::MAX));
    assert_eq!(log.put(b"a", b"b", 2), Err(SequenceExhausted));
    assert_eq!(log.delete(b""), Err(SequenceExhausted));
    assert_eq!(log.get(b"").unwrap().seq, u64::MAX);
    log.advance(1).unwrap();
    assert_eq!(log.delete(b""), Ok(None));
}

#[test]
fn expiration_at_the_last_second_reclaims_capacity() {
    let mut slots = [Slot::default()];
    let mut arena = [0; 1];
    let mut log = Log::new(&mut slots, &mut arena, u64::MAX - 1).unwrap();
    assert_eq!(log.put(b"a", b"", u64::MAX), Ok(1));
    assert_eq!(log.advance(u64::MAX), Ok(()));
    assert!(log.is_empty());
    assert_eq!(log.live_bytes, 0);
    assert_eq!(log.advance(0), Err(TimeReversed));
    assert_eq!(log.put(b"oversized", b"", u64::MAX), Ok(2));
    assert!(log.is_empty());
}

// Walk each structure independently. Duplicate visits also detect cycles.
fn check_links(log: &Log<'_>) {
    let mut live = [false; 3];
    let mut prev = NONE;
    let mut seq = 0;
    let mut end = 0;
    let mut bytes = 0;
    let mut index = log.first_slot;
    while index != NONE {
        let slot = log.slots[index as usize];
        assert!(!live[index as usize]);
        live[index as usize] = true;
        assert_eq!(slot.order.prev, prev);
        assert!(seq < slot.seq && slot.seq <= log.head_seq);
        assert!(log.now < slot.expires_at && log.next_expiry <= slot.expires_at);
        let payload = slot.payload;
        assert!(end <= payload.key_start && payload.key_start <= payload.value_start);
        assert!(payload.value_start <= payload.end && payload.end as usize <= log.arena.len());
        bytes += payload.size();
        end = payload.end;
        seq = slot.seq;
        prev = index;
        index = slot.order.next;
    }
    assert_eq!(prev, log.last_slot);
    assert_eq!(bytes, log.live_bytes);
    assert_eq!(live.iter().filter(|&&used| used).count(), log.live_keys);

    let mut indexed = [false; 3];
    for (bucket, slot) in log.slots.iter().enumerate() {
        let mut index = slot.bucket_head;
        while index != NONE {
            let slot = &log.slots[index as usize];
            assert!(!indexed[index as usize]);
            indexed[index as usize] = true;
            assert_eq!(log.bucket_index(log.entry(slot).key), bucket);
            index = slot.bucket_next;
        }
    }
    assert_eq!(indexed, live);

    let mut free = log.free_slot;
    while free != NONE {
        let slot = log.slots[free as usize];
        assert_eq!(slot.seq, 0);
        assert!(!live[free as usize]);
        live[free as usize] = true;
        free = slot.order.next;
    }
    assert!(live[..log.slots.len()].iter().all(|&visited| visited));
}

#[test]
fn tiny_layouts_preserve_links_and_bounds() {
    // All four keys hash to the same bucket with three slots.
    let mut slots = [Slot::default(); 3];
    let mut arena = [0; 5];
    for capacity in 0..=slots.len() {
        for bytes in 0..=arena.len() {
            for mut trace in 0..10_000 {
                let mut log = Log::new(&mut slots[..capacity], &mut arena[..bytes], 0).unwrap();
                for _ in 0..4 {
                    let before = (
                        log.head_seq,
                        log.now,
                        log.live_keys,
                        log.live_bytes,
                        log.next_expiry,
                    );
                    let result = match trace % 10 {
                        0 => log.put(b"", b"", 2).map(drop),
                        1 => log.put(b"a", b"1", 1).map(drop),
                        2 => log.put(b"b", b"2", 2).map(drop),
                        3 => log.put(b"d", b"", 2).map(drop),
                        4 => log.put(b"b", b"123", 2).map(drop),
                        5 => log.put(b"a", b"expired", 0).map(drop),
                        6 => log.delete(b"").map(drop),
                        7 => log.delete(b"a").map(drop),
                        8 => log.advance(1),
                        _ => log.advance(0),
                    };
                    if result.is_err() {
                        assert_eq!(
                            before,
                            (
                                log.head_seq,
                                log.now,
                                log.live_keys,
                                log.live_bytes,
                                log.next_expiry
                            )
                        );
                    }
                    check_links(&log);
                    trace /= 10;
                }
            }
        }
    }
}

#[test]
fn stale_scan_cannot_read_a_free_slot_after_storage_reuse() {
    let mut slots = [Slot::default()];
    let mut scan = {
        let mut arena = [0; 2];
        let mut log = Log::new(&mut slots, &mut arena, 0).unwrap();
        log.put(b"A", b"x", 10).unwrap();
        log.scan()
    };
    // Scan has no lifetime parameter. Even an invalid cross-log resume
    // must not use the old offsets against a new, smaller arena.
    let log = Log::new(&mut slots, &mut [], 0).unwrap();
    assert!(matches!(log.step(&mut scan), Step::Seek | Step::Done));
    assert!(matches!(log.step(&mut scan), Step::Done));
}

#[test]
fn consumed_log_returns_reusable_storage() {
    let mut slots = [Slot::default()];
    let mut bytes = [0; 2];
    let mut log = Log::new(&mut slots, &mut bytes, 10).unwrap();
    log.put(b"a", b"v", 11).unwrap();
    let (slots, bytes) = log.into_storage();
    let mut next = Log::new(slots, bytes, 0).unwrap();
    assert_eq!(next.get(b"a"), None);
    assert_eq!(next.put(b"b", b"v", 1), Ok(1));
}
