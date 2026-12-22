use hermes_core::{Frame, HEADER, StreamValidator, Subscription, Topic};

pub(super) const KIB: usize = 1024;
pub(super) const KEYS: usize = 32_768;
pub(super) const WARM: usize = KEYS / 4;
pub(super) const RING: usize = 64 * 1024 * KIB;
pub(super) const BUDGET: usize = 256 * KIB;
pub(super) const MAX_VALUE: usize = 2048 * KIB;
pub(super) const MAX_FRAME: usize = HEADER + 8 + MAX_VALUE;

pub(super) struct Put {
    pub(super) key: usize,
    pub(super) size: usize,
}

pub(super) fn schedule(mut seed: u64, range: usize) -> Vec<Put> {
    let mut random = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed as usize
    };
    let mut puts = Vec::new();
    for block in 0..3 {
        let mut sizes: Vec<_> = (0..KEYS)
            .map(|i| match i {
                0..2 => 2048,
                2..34 => 300,
                _ => [1, 2, 3, 4, 4, 5, 6, 7][i % 8],
            })
            .collect();
        for i in (1..KEYS).rev() {
            sizes.swap(i, random() % (i + 1));
        }
        for (i, size) in sizes.into_iter().enumerate() {
            let key = if block == 0 { i } else { random() % range };
            puts.push(Put {
                key,
                size: size * KIB,
            });
        }
    }
    puts
}

// Verify delivered frames outside the writer timer, including partial replay.
pub(super) fn receive(
    input: &mut Vec<u8>,
    validator: &mut StreamValidator,
    view: &mut [usize],
    puts: &[Put],
    value: &[u8],
) -> bool {
    let mut ready = false;
    let mut rest = input.as_slice();
    while let Some((frame, suffix)) = Frame::decode(rest).unwrap() {
        validator.accept(frame).unwrap();
        if let Frame::Put(entry) = frame {
            let seq = entry.seq as usize;
            let put = &puts[seq - 1];
            assert_eq!(entry.key, (put.key as u64).to_le_bytes());
            assert_eq!(entry.value.len(), put.size);
            assert_eq!(entry.value[..8], entry.seq.to_le_bytes());
            assert!(entry.value[8..] == value[8..put.size]);
            assert_eq!(entry.expires_at, u64::MAX);
            view[put.key] = seq;
        } else {
            let Frame::Ready { head } = frame else {
                panic!("unexpected delete")
            };
            let mut expected = vec![0; KEYS];
            for (index, put) in puts[..head as usize].iter().enumerate() {
                expected[put.key] = index + 1;
            }
            assert!(view == expected);
            ready = true;
        }
        rest = suffix;
    }
    input.drain(..input.len() - rest.len());
    ready
}

// Benchmark control only. Finish the same rolling scan in a single turn.
pub(super) fn one_turn(
    topic: &Topic<'_, std::alloc::System>,
    out: &mut [u8],
) -> (Subscription, usize) {
    let mut scan = topic.subscribe();
    let mut used = 0;
    loop {
        used += topic.read(&mut scan, &mut out[used..]).unwrap();
        if scan.is_ready() {
            return (scan, used);
        }
    }
}
