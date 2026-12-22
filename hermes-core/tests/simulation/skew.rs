//! Fixed-capacity receiver. Clock offset is receiver time minus source time.
use super::*;
use hermes_core::Error::{self, BytesFull, KeysFull};

const LIVE: usize = 1_000;
const RATE: usize = 10;
const START: u64 = 100;

// Assign the same deadline to each batch. Average turnover stays at RATE.
fn publish(topic: &mut Topic<'_, std::alloc::System>, model: &mut Model, interval: usize) {
    let key = model.head() as u32;
    let value = !key;
    let batch = key as usize / (RATE * interval);
    let deadline = START + ((batch + 1) * interval) as u64;
    topic
        .put(&key.to_be_bytes(), &value.to_be_bytes(), deadline)
        .unwrap();
    model.changes.push((key, Some((value, deadline))));
    model.bytes += PUT_BYTES;
}

// These schedules deliver whole frames. Stop at the first failed local write.
// The validator has already accepted its sequence and must be discarded on failure.
fn apply(session: &mut Session, log: &mut Log<'_, std::alloc::System>) -> Result<(), (u64, Error)> {
    let mut input = session.input.as_slice();
    while !input.is_empty() {
        let (frame, rest) = Frame::decode(input).unwrap().unwrap();
        session.validator.accept(frame).unwrap();
        match frame {
            Frame::Resync => panic!("a topic never initiates transport recovery"),
            Frame::Put(e) => {
                log.put(e.key, e.value, e.expires_at)
                    .map_err(|err| (e.seq, err))?;
                if session.applied.is_some() {
                    session.applied = Some(e.seq);
                }
            }
            Frame::Ready { head } => session.applied = Some(head),
            Frame::Delete { seq, key } => {
                log.delete(key).map_err(|err| (seq, err))?;
                session.applied = Some(seq);
            }
        }
        input = rest;
    }
    session.input.clear();
    Ok(())
}

fn check(log: &Log<'_, std::alloc::System>, model: &Model, seq: u64, now: u64) {
    let expected = model.at_time(seq, now);
    assert_eq!(log.len(), expected.len());
    for (key, (value, deadline)) in expected {
        let entry = log.get(&key.to_be_bytes()).unwrap();
        assert_eq!(entry.value, value.to_be_bytes());
        assert_eq!(entry.expires_at, deadline);
    }
}

fn simulate(
    mode: Mode,
    interval: usize,
    offset: i64,
    slots: usize,
    bytes: usize,
) -> Result<(), (u64, Error)> {
    let batch = RATE * interval;
    let ring_bytes = batch * PUT_BYTES;
    let mut source_slots = (0..LIVE).map(|_| Slot::EMPTY).collect::<Vec<_>>();
    let mut ring = vec![0; ring_bytes];
    let mut topic = Topic::new(
        &mut source_slots,
        std::alloc::System,
        LIVE * 8,
        &mut ring,
        START,
    )
    .unwrap();
    let mut model = Model {
        now: START,
        ..Model::default()
    };
    for _ in 0..LIVE {
        publish(&mut topic, &mut model, interval);
    }

    let mut slots = (0..slots).map(|_| Slot::EMPTY).collect::<Vec<_>>();
    let mut local = START.checked_add_signed(offset).unwrap();
    let mut view = Log::new(&mut slots, std::alloc::System, bytes, local).unwrap();
    let mut stats = Stats::default();
    let mut session = Session::join(&topic, &model, mode, 2 * LIVE, &mut stats);
    // Pause before Ready. The first batch is live for an image and replay for a scan.
    session.collect(&topic, &model, ring_bytes, LIVE * PUT_BYTES, &mut stats);
    apply(&mut session, &mut view).unwrap();
    assert_eq!(session.applied, None);
    check(&view, &model, model.head(), local);

    for _ in 0..60 / interval {
        model.now += interval as u64;
        local += interval as u64;
        topic.advance(model.now).unwrap();
        view.advance(local).unwrap();
        for _ in 0..batch {
            publish(&mut topic, &mut model, interval);
        }
        session.collect(&topic, &model, ring_bytes, usize::MAX, &mut stats);
        assert!(stats.caught_up && stats.overruns == 0);
        if let Err((seq, err)) = apply(&mut session, &mut view) {
            check(&view, &model, seq - 1, local);
            // Reuse the same buffers and clock. A fresh snapshot omits keys
            // already expired at the source, even if the receiver is behind.
            drop(view);
            view = Log::new(&mut slots, std::alloc::System, bytes, local).unwrap();
            session = Session::join(&topic, &model, mode, 2 * LIVE, &mut stats);
            session.collect(&topic, &model, ring_bytes, usize::MAX, &mut stats);
            apply(&mut session, &mut view).unwrap();
            assert_eq!(session.applied, Some(model.head()));
            check(&view, &model, model.head(), model.now);

            // The new validator must accept the next live frame at the source sequence.
            let key = model.head() as u32 - 1;
            topic.delete(&key.to_be_bytes()).unwrap();
            model.changes.push((key, None));
            model.bytes += DELETE_BYTES;
            session.collect(&topic, &model, ring_bytes, usize::MAX, &mut stats);
            apply(&mut session, &mut view).unwrap();
            assert_eq!(session.applied, Some(model.head()));
            assert_eq!(stats.overruns, 0);
            check(&view, &model, model.head(), model.now);
            return Err((seq, err));
        }
        assert_eq!(session.applied, Some(model.head()));
        let expired = local.saturating_sub(START) as usize / interval * batch;
        assert_eq!(view.len(), model.head() as usize - expired);
    }

    check(&view, &model, model.head(), local);
    let aligned = model.now.max(local);
    topic.advance(aligned).unwrap();
    view.advance(aligned).unwrap();
    check(&view, &model, model.head(), aligned);
    Ok(())
}

#[test]
fn bounded_view_under_clock_skew() {
    for mode in [Image, Incremental] {
        for interval in [1, 10] {
            for offset in [-60, -11, -10, -2, -1, 0, 1, 60] {
                let lag = (-offset).max(0) as usize;
                let needed = LIVE + lag.div_ceil(interval) * RATE * interval;
                for slots in [1_000, 1_010, 1_100, 1_600] {
                    let expected = if slots < needed {
                        Err((slots as u64 + 1, KeysFull))
                    } else {
                        Ok(())
                    };
                    assert_eq!(
                        simulate(mode, interval, offset, slots, 1_600 * 8),
                        expected,
                        "{mode:?} interval={interval} offset={offset} slots={slots}"
                    );
                }
                assert_eq!(simulate(mode, interval, offset, 1_600, needed * 8), Ok(()));
                if offset < 0 {
                    assert_eq!(
                        simulate(mode, interval, offset, 1_600, needed * 8 - 1),
                        Err((needed as u64, BytesFull)),
                        "{mode:?} interval={interval} offset={offset} one byte short"
                    );
                }
            }
        }
    }
}
