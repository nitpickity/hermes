use hermes_core::{Entry, Error::*, Log, Slot};
use std::collections::HashMap;

#[test]
fn replacement_in_a_full_arena_is_atomic() {
    let mut slots = [Slot::default(); 2];
    let mut bytes = [0; 4];
    let mut log = Log::new(&mut slots, &mut bytes, 10).unwrap();
    assert_eq!(log.put(b"A", b"x", 90), Ok(1));
    assert_eq!(log.put(b"B", b"y", 20), Ok(2));
    assert_eq!(log.put(b"C", b"zzzzz", 30), Err(KeysFull));
    assert_eq!(log.put(b"A", b"zz", 30), Err(BytesFull));
    assert_eq!(log.head(), 2);
    assert_eq!(
        log.iter().next(),
        Some(Entry {
            key: b"A",
            value: b"x",
            expires_at: 90,
            seq: 1
        })
    );
    assert_eq!(log.put(b"A", b"z", 30), Ok(3));
    assert_eq!(log.get(b"B").unwrap().value, b"y");
    assert_eq!(log.put(b"A", b"oversized", 10), Ok(4));
    assert_eq!(log.since(2).next(), None);
    log.advance(20).unwrap();
    assert!(log.is_empty());
    assert_eq!(log.head(), 4);
}

#[test]
fn churn_matches_a_map_sorted_by_last_write() {
    let mut slots = [Slot::default(); 8];
    let mut bytes = [0; 40];
    let mut log = Log::new(&mut slots, &mut bytes, 0).unwrap();
    let mut map = HashMap::<&[u8], Entry>::new();
    let (mut head, mut now) = (0, 0);
    let mut seed = 42u64;
    let mut draw = |n| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed % n
    };
    for _ in 0..10_000 {
        let key = &b"\0abcdefghi"[..draw(11) as usize];
        match draw(10) {
            0 => {
                now += draw(4);
                log.advance(now).unwrap();
                map.retain(|_, e| e.expires_at > now);
                if now > 0 {
                    assert_eq!(log.advance(now - 1), Err(TimeReversed));
                }
            }
            1 => {
                let removed = map.remove(key).map(|_| {
                    head += 1;
                    head
                });
                assert_eq!(log.delete(key), Ok(removed));
            }
            _ => {
                let value = &b"payload"[..draw(8) as usize];
                let expires_at = now + draw(10);
                let result = log.put(key, value, expires_at);
                let mut next = map.clone();
                if expires_at == now {
                    next.remove(key);
                } else {
                    next.insert(
                        key,
                        Entry {
                            key,
                            value,
                            expires_at,
                            seq: head + 1,
                        },
                    );
                }
                if next.len() > 8 {
                    assert_eq!(result, Err(KeysFull));
                } else if next
                    .values()
                    .map(|e| e.key.len() + e.value.len())
                    .sum::<usize>()
                    > 40
                {
                    assert_eq!(result, Err(BytesFull));
                } else {
                    map = next;
                    head += 1;
                    assert_eq!(result, Ok(head));
                }
            }
        }
        let mut expected: Vec<_> = map.values().copied().collect();
        expected.sort_by_key(|e| e.seq);
        assert_eq!(log.head(), head);
        assert_eq!(log.len(), expected.len());
        assert_eq!(log.get(key).as_ref(), map.get(key));
        assert!(log.iter().eq(expected.iter().copied()));
        let after = (head + 1).saturating_sub(draw(12));
        assert!(
            log.since(after)
                .eq(expected.into_iter().filter(|e| e.seq > after))
        );
    }
}
