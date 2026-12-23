//! Single-generation crash model with idealized catch-up confirmation.
use super::*;
use crate::{Subscription, Topic};
use std::{alloc::System, vec};

const KEYS: usize = 8;
type State = [Option<(u8, u64)>; KEYS];

struct Reader<'a> {
    sub: Subscriber<'a, System>,
    cursor: Subscription,
    consistent: bool,
}

impl Reader<'_> {
    fn step(&mut self, source: &Topic<'_, System>) {
        if !source.has_pending(&self.cursor).unwrap() {
            // Model an immediate same-generation resume after a gap. The
            // source emits Ready through its normal catch-up path.
            if self.consistent {
                return;
            }
            self.sub.disconnect();
            self.cursor = source.resume(self.sub.resume().unwrap()).unwrap();
        }
        let mut bytes = [0; HEADER + 2];
        let n = source.read(&mut self.cursor, &mut bytes).unwrap();
        if n == 0 {
            return;
        }
        let (frame, rest) = Frame::decode(&bytes[..n]).unwrap().unwrap();
        assert!(rest.is_empty());
        let before = self.sub.head();
        self.sub.apply(frame).unwrap();
        self.consistent = matches!(frame, Frame::Ready { .. })
            || (self.consistent && before.unwrap() + 1 == self.sub.head().unwrap());
    }
}

fn matches_state(view: &Subscriber<'_, System>, state: State, now: u64) -> bool {
    state.into_iter().enumerate().all(|(key, entry)| {
        let expected = entry.filter(|&(_, deadline)| deadline > now);
        let actual = view
            .view
            .get(&[key as u8])
            .map(|e| (e.value[0], e.expires_at));
        actual == expected
    })
}

fn restore(donor: &Subscriber<'_, System>, expected: State, now: u64) {
    let mut slots = [Slot::EMPTY; KEYS];
    let mut importer = Subscriber::new(&mut slots, System, KEYS * 2, now).unwrap();
    for frame in donor.recovery().unwrap().frames() {
        importer.apply(frame).unwrap();
    }
    let mut history = [0; 512];
    let recovered = Topic::from_log(importer.view, &mut history).ok().unwrap();
    let mut fresh = [Slot::EMPTY; KEYS];
    let mut reader = Reader {
        sub: Subscriber::new(&mut fresh, System, KEYS * 2, now).unwrap(),
        cursor: recovered.subscribe(),
        consistent: false,
    };
    for _ in 0..=KEYS {
        reader.step(&recovered);
        if reader.sub.is_live() {
            assert!(matches_state(&reader.sub, expected, now));
            return;
        }
    }
    panic!("restored topic never sent Ready");
}

#[test]
fn recover_from_the_freshest_consistent_survivor() {
    let stats = simulate::<3>(1000);
    assert!(stats.naive_mismatches > 0);
    assert!(stats.current > 0 && !stats.lag.is_empty() && stats.unavailable > 0);
}

#[derive(Default)]
struct Stats {
    current: usize,
    unavailable: usize,
    empty: usize,
    lag: std::vec::Vec<usize>,
    naive_mismatches: usize,
}

#[test]
#[ignore = "consumer count sweep"]
fn recovery_matrix() {
    for s in [
        simulate::<3>(10000),
        simulate::<10>(10000),
        simulate::<20>(10000),
        simulate::<30>(10000),
        simulate::<40>(10000),
        simulate::<50>(10000),
    ] {
        assert_eq!(s.current + s.lag.len() + s.unavailable, 10000);
    }
}

fn simulate<const N: usize>(trials: usize) -> Stats {
    let mut seed = 41_u64;
    let mut draw = |limit: u64| {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        (seed >> 32) % limit
    };
    // Preserve the original three-reader trace, including crash timing.
    // Extra readers repeat the three speed classes using separate draws.
    let mut extra = 123456789_u64;
    let mut stats = Stats::default();
    for _ in 0..trials {
        let mut slots = [Slot::EMPTY; KEYS];
        let mut history = [0; 4096];
        let mut source = Topic::new(&mut slots, System, KEYS * 2, &mut history, 0).unwrap();
        let mut buffers = [const { [Slot::EMPTY; KEYS] }; N];
        let mut readers = buffers.each_mut().map(|slots| Reader {
            sub: Subscriber::new(slots, System, KEYS * 2, 0).unwrap(),
            cursor: source.subscribe(),
            consistent: false,
        });
        // Independent source history, for assertions only.
        let mut state: State = [None; KEYS];
        let mut versions = vec![state];
        let mut now = 0;
        for value in 1..=1 + draw(120) {
            now += draw(4) / 3;
            source.advance(now).unwrap();
            let k = draw(KEYS as u64) as usize;
            let key = [k as u8];
            if draw(5) == 0 {
                source.delete(&key).unwrap();
                if state[k].take().is_some_and(|(_, deadline)| deadline > now) {
                    versions.push(state);
                }
            } else {
                let deadline = now + draw(24);
                source.put(&key, &[value as u8], deadline).unwrap();
                state[k] = Some((value as u8, deadline));
                versions.push(state);
            }
            for (i, reader) in readers.iter_mut().enumerate() {
                reader.sub.advance(now).unwrap();
                let limit = 2 + (i % 3) as u64;
                let steps = if i < 3 {
                    draw(limit)
                } else {
                    extra = extra.wrapping_mul(6364136223846793005).wrapping_add(1);
                    (extra >> 32) % limit
                };
                for _ in 0..steps {
                    reader.step(&source);
                }
            }
        }
        drop(source);
        now += draw(6);
        for reader in &mut readers {
            reader.sub.disconnect();
            reader.sub.advance(now).unwrap();
            assert_eq!(
                reader.sub.recovery().is_some(),
                reader.consistent && reader.sub.head() != Some(0)
            );
            if reader.consistent {
                assert!(matches_state(
                    &reader.sub,
                    versions[reader.sub.head().unwrap() as usize],
                    now,
                ));
            }
        }
        // Control: pick solely by the last applied sequence.
        if let Some(reader) = readers.iter().max_by_key(|r| r.sub.head())
            && let Some(head) = reader.sub.head()
            && !matches_state(&reader.sub, versions[head as usize], now)
        {
            stats.naive_mismatches += 1;
        }
        let candidate = readers
            .iter()
            .filter(|r| r.consistent && r.sub.head() != Some(0))
            .max_by_key(|r| r.sub.head());
        let Some(donor) = candidate else {
            stats.unavailable += 1;
            stats.empty += usize::from(versions.len() == 1);
            continue;
        };
        let head = donor.sub.head().unwrap() as usize;
        restore(&donor.sub, versions[head], now);
        if head + 1 == versions.len() {
            stats.current += 1;
        } else {
            stats.lag.push(versions.len() - 1 - head);
        }
    }
    stats.lag.sort_unstable();
    std::println!(
        "{N} readers: {} current, {} behind, {} unavailable ({} without writes), {} naive mismatches, lag p50/p95/max {:?}",
        stats.current,
        stats.lag.len(),
        stats.unavailable,
        stats.empty,
        stats.naive_mismatches,
        [50, 95, 100].map(|p| stats
            .lag
            .get((stats.lag.len() * p).div_ceil(100).saturating_sub(1))
            .copied())
    );
    stats
}

#[test]
fn only_disconnected_consistent_views_can_export() {
    let mut slots = [Slot::EMPTY; 2];
    let mut sub = Subscriber::new(&mut slots, System, 16, 0).unwrap();
    sub.apply(put(1, b"a")).unwrap();
    sub.apply(Frame::Ready { head: 1 }).unwrap();
    assert!(sub.recovery().is_none());
    sub.apply(put(3, b"b")).unwrap();
    sub.apply(put(4, b"a")).unwrap();
    sub.disconnect();
    assert!(sub.recovery().is_none());
    assert_eq!(sub.resume(), Ok(4));
    assert!(sub.recovery().is_none());
    sub.apply(Frame::Ready { head: 4 }).unwrap();
    sub.disconnect();
    assert!(sub.recovery().unwrap().frames().eq([
        put(1, b"b"),
        put(2, b"a"),
        Frame::Ready { head: 4 }
    ]));
    sub.advance(9).unwrap();
    assert!(
        sub.recovery()
            .unwrap()
            .frames()
            .eq([Frame::Ready { head: 4 }])
    );
}

#[test]
fn cursor_matches_borrowed_frames_after_replacement_and_expiry() {
    let mut slots = [Slot::EMPTY; 3];
    let mut sub = Subscriber::new(&mut slots, System, 16, 0).unwrap();
    for frame in [
        put(1, b"a"),
        put(3, b"b"),
        put(4, b"a"),
        Frame::Ready { head: 12 },
    ] {
        sub.apply(frame).unwrap();
    }
    sub.disconnect();
    for time in [0, 9] {
        sub.advance(time).unwrap();
        let recovery = sub.recovery().unwrap();
        let mut cursor = recovery.cursor();
        for frame in recovery.frames() {
            assert_eq!(
                sub.recovery().unwrap().next_frame(&mut cursor),
                Ok(Some(frame))
            );
        }
        assert_eq!(recovery.next_frame(&mut cursor), Ok(None));
        assert_eq!(recovery.next_frame(&mut cursor), Ok(None));
    }
}
