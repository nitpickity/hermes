//! Deterministic one-turn and interleaved scans. No sockets, sleeps or wall clock.
use hermes_core::{Cursor, Fanout, FanoutError, Frame, HEADER, Log, Reader, Ring, Rolling, Slot};
use std::collections::BTreeMap;

#[path = "simulation/bench.rs"]
mod bench;
#[path = "simulation/skew.rs"]
mod skew;

const KEYS: usize = 3;
const DELETE_BYTES: usize = HEADER + 4;
const PUT_BYTES: usize = DELETE_BYTES + 4;
type Value = (u32, u64); // payload, deadline

#[derive(Clone, Copy, Debug)]
enum Action {
    Put(u32, u32, u64), // key, value, absolute deadline
    Delete(u32),
    Advance(u64),
    Join(usize),
    Transfer(usize, usize), // reader, byte budget
    Disconnect(usize),
}
use Action::*;

#[derive(Clone, Copy, Debug)]
enum Mode {
    Image,
    Incremental,
}
use Mode::*;

// Test-only history. The last mutation wins, even if its deadline has passed.
#[derive(Default)]
struct Model {
    now: u64,
    check_each_view: bool,
    changes: Vec<(u32, Option<Value>)>,
    bytes: usize,
}

impl Model {
    fn head(&self) -> u64 {
        self.changes.len() as u64
    }

    fn at(&self, seq: u64) -> BTreeMap<u32, Value> {
        self.at_time(seq, self.now)
    }

    fn at_time(&self, seq: u64, now: u64) -> BTreeMap<u32, Value> {
        let mut map = BTreeMap::new();
        for &(key, change) in &self.changes[..seq as usize] {
            if let Some(pair) = change.filter(|&(_, deadline)| deadline > now) {
                map.insert(key, pair);
            } else {
                map.remove(&key);
            }
        }
        map
    }
}

#[derive(Default, Debug)]
struct Stats {
    bytes: usize,
    overruns: usize,
    seeks: usize,
    scanned: usize,
    last_ready: Option<u64>,
    caught_up: bool,
}

enum Delivery {
    Joining { scan: Rolling, replay: bool },
    Live(Reader),
}

struct Session {
    mode: Mode,
    delivery: Delivery,
    position: usize,
    image: Vec<u8>,
    sent: usize,
    input: Vec<u8>,
    cursor: Cursor,
    view: BTreeMap<u32, Value>,
    snapshot_head: u64,
    step_budget: usize,
    applied: Option<u64>,
}

impl Session {
    fn join(
        tx: &Fanout<'_>,
        model: &Model,
        mode: Mode,
        step_budget: usize,
        stats: &mut Stats,
    ) -> Self {
        let mut image = Vec::new();
        let mut scan = tx.rolling();
        let delivery = match mode {
            // Control schedule. Drain the same scan before any more writes.
            Image => {
                let mut out = [0; PUT_BYTES];
                while scan.live().is_none() {
                    let n = tx.stage(&mut scan, &mut out).unwrap();
                    stats.scanned += usize::from(scan.live().is_none());
                    image.extend_from_slice(&out[..n]);
                }
                Delivery::Live(scan.live().unwrap())
            }
            Incremental => Delivery::Joining {
                scan,
                replay: false,
            },
        };
        Self {
            mode,
            delivery,
            position: model.bytes,
            image,
            sent: 0,
            input: Vec::new(),
            cursor: Cursor::default(),
            view: BTreeMap::new(),
            snapshot_head: model.head(),
            step_budget,
            applied: None,
        }
    }

    fn receive(&mut self, model: &Model, stats: &mut Stats) {
        let mut input = self.input.as_slice();
        while let Some((frame, rest)) = Frame::decode(input).unwrap() {
            self.cursor.accept(frame).unwrap();
            match frame {
                Frame::Reset => panic!("the core fanout never initiates transport recovery"),
                Frame::Ready { head } => {
                    stats.last_ready = Some(head);
                    match self.mode {
                        Image => assert_eq!(head, self.snapshot_head),
                        Incremental => assert!((self.snapshot_head..=model.head()).contains(&head)),
                    }
                    assert_eq!(self.view, model.at(head), "Ready at {head}");
                    self.applied = Some(head);
                }
                Frame::Put(e) => {
                    let key = u32::from_be_bytes(e.key.try_into().unwrap());
                    let value = u32::from_be_bytes(e.value.try_into().unwrap());
                    assert_eq!(
                        model.changes[e.seq as usize - 1],
                        (key, Some((value, e.expires_at)))
                    );
                    if e.expires_at > model.now {
                        self.view.insert(key, (value, e.expires_at));
                    } else {
                        self.view.remove(&key);
                    }
                    if self.applied.is_some() {
                        self.applied = Some(e.seq);
                    }
                }
                Frame::Delete { seq, key } => {
                    let key = u32::from_be_bytes(key.try_into().unwrap());
                    assert_eq!(model.changes[seq as usize - 1], (key, None));
                    self.view.remove(&key);
                    if self.applied.is_some() {
                        self.applied = Some(seq);
                    }
                }
            }
            if let Some(seq) = self.applied
                && model.check_each_view
            {
                // On short traces also compare the full map after every frame.
                assert_eq!(self.view, model.at(seq), "source sequence {seq}");
            }
            input = rest;
        }
        self.input.drain(..self.input.len() - input.len());
    }

    fn transfer(
        &mut self,
        tx: &Fanout<'_>,
        model: &Model,
        ring: usize,
        budget: usize,
        stats: &mut Stats,
    ) {
        self.collect(tx, model, ring, budget, stats);
        self.receive(model, stats);
        if stats.caught_up {
            assert!(self.input.is_empty());
            assert_eq!(self.applied, Some(model.head()));
            assert_eq!(self.view, model.at(model.head()));
        }
    }

    // Both the reference map and the bounded replica consume this byte stream.
    fn collect(
        &mut self,
        tx: &Fanout<'_>,
        model: &Model,
        ring: usize,
        budget: usize,
        stats: &mut Stats,
    ) {
        // Check retention even while sending the image. Retry from an empty view.
        let retained = match &self.delivery {
            Delivery::Joining { scan, .. } => tx.check_lag(scan),
            Delivery::Live(reader) => tx.pending(reader).map(|_| ()),
        };
        let lagged = retained == Err(FanoutError::Lagged);
        assert_eq!(lagged, model.bytes - self.position > ring);
        if lagged {
            stats.overruns += 1;
            *self = Self::join(tx, model, self.mode, self.step_budget, stats);
        }
        let mut left = budget;
        let mut steps = self.step_budget;
        while left > 0 {
            if self.sent < self.image.len() {
                let n = left.min(self.image.len() - self.sent);
                self.input
                    .extend_from_slice(&self.image[self.sent..self.sent + n]);
                self.sent += n;
                left -= n;
                continue;
            }
            let reader = match &mut self.delivery {
                Delivery::Live(reader) => reader,
                Delivery::Joining { scan, replay } => {
                    if steps == 0 {
                        break;
                    }
                    steps -= 1;
                    self.image.resize(PUT_BYTES, 0);
                    let n = tx.stage(scan, &mut self.image).unwrap();
                    self.image.truncate(n);
                    self.sent = 0;
                    if let Some(reader) = scan.live() {
                        self.delivery = Delivery::Live(reader);
                    } else if n == 0 {
                        stats.seeks += 1;
                    } else if !*replay
                        && matches!(Frame::decode(&self.image).unwrap(),
                    Some((Frame::Put(e), [])) if e.seq <= self.snapshot_head)
                    {
                        stats.scanned += 1;
                    } else {
                        // Replay can start with a partial frame. Every replay byte consumes retention.
                        *replay = true;
                        self.position += n;
                    }
                    continue;
                }
            };
            let pending = tx.pending(reader).unwrap();
            if pending.is_empty() {
                break;
            }
            let n = left.min(pending.len());
            self.input.extend_from_slice(&pending[..n]);
            tx.written(reader, n).unwrap();
            self.position += n;
            left -= n;
        }
        stats.bytes += budget - left;
        stats.caught_up = match &self.delivery {
            Delivery::Joining { .. } => false,
            Delivery::Live(reader) => {
                let empty = tx.pending(reader).unwrap().is_empty();
                assert_eq!(empty, self.position == model.bytes);
                self.sent == self.image.len() && empty
            }
        };
    }
}

fn run(mode: Mode, ring_bytes: usize, trace: &[Action]) -> [Stats; 2] {
    let mut slots = [Slot::default(); KEYS];
    let mut arena = [0; KEYS * 8];
    let mut ring = vec![0; ring_bytes];
    let log = Log::new(&mut slots, &mut arena, 0).unwrap();
    let mut tx = Fanout::new(log, Ring::new(&mut ring).unwrap());
    let mut model = Model {
        check_each_view: true,
        ..Model::default()
    };
    let mut sessions: [Option<Session>; 2] = [None, None];
    let mut stats = [Stats::default(), Stats::default()];
    for &action in trace {
        match action {
            Put(k, v, deadline) => {
                tx.put(&k.to_be_bytes(), &v.to_be_bytes(), deadline)
                    .unwrap();
                model.changes.push((k, Some((v, deadline))));
                model.bytes += PUT_BYTES;
            }
            Delete(k) => {
                tx.remove(&k.to_be_bytes()).unwrap();
                if model.at(model.head()).contains_key(&k) {
                    model.changes.push((k, None));
                    model.bytes += DELETE_BYTES;
                } else {
                    continue;
                }
            }
            Advance(now) => {
                tx.advance(now).unwrap();
                model.now = now;
                for s in sessions.iter_mut().flatten() {
                    s.view.retain(|_, pair| pair.1 > now);
                }
                continue;
            }
            Join(i) => {
                sessions[i] = Some(Session::join(
                    &tx,
                    &model,
                    mode,
                    2 * KEYS + 2,
                    &mut stats[i],
                ));
                stats[i].caught_up = false;
                continue;
            }
            Disconnect(i) => {
                sessions[i] = None;
                stats[i].caught_up = false;
                continue;
            }
            Transfer(i, budget) => {
                sessions[i].as_mut().unwrap().transfer(
                    &tx,
                    &model,
                    ring_bytes,
                    budget,
                    &mut stats[i],
                );
                continue;
            }
        }
        for s in &mut stats {
            s.caught_up = false;
        }
    }
    stats
}

#[test]
fn short_schedules_converge_after_writes_stop() {
    let choices = [
        Put(0, 2, 9),
        Put(0, 3, 0),
        Put(1, 4, 2),
        Delete(0),
        Advance(2),
        Transfer(0, 1),
        Transfer(0, PUT_BYTES),
    ];
    for mut id in 0..choices.len().pow(4) {
        let mut trace = vec![Put(0, 1, 2), Join(0), Transfer(0, HEADER - 1)];
        for _ in 0..4 {
            trace.push(choices[id % choices.len()]);
            id /= choices.len();
        }
        trace.push(Transfer(0, 6 * PUT_BYTES));
        for mode in [Image, Incremental] {
            assert!(
                run(mode, 2 * PUT_BYTES, &trace)[0].caught_up,
                "{mode:?} {trace:?}"
            );
        }
    }
}

#[test]
fn lag_during_live_frame_and_disconnect_during_snapshot() {
    let trace = [
        Join(0),
        Join(1),
        Transfer(0, HEADER),
        Transfer(1, HEADER),
        Put(0, 1, 4),
        Transfer(0, PUT_BYTES),
        Transfer(1, 1),
        Delete(0),
        Transfer(0, PUT_BYTES),
        Transfer(1, 1),
        Disconnect(1),
        Put(1, 2, 5),
        Join(1),
        Advance(5),
        Transfer(0, PUT_BYTES),
        Transfer(1, 2 * PUT_BYTES),
    ];
    for mode in [Image, Incremental] {
        let [fast, slow] = run(mode, PUT_BYTES, &trace);
        assert_eq!((fast.overruns, slow.overruns), (0, 1));
        assert!(fast.caught_up && slow.caught_up);
    }
}

#[test]
fn bootstrap_can_fail_even_at_twice_the_live_rate() {
    let mut trace = vec![Put(0, 0, 9), Put(1, 0, 9), Put(2, 0, 9), Join(0)];
    for v in 1..=12 {
        trace.extend([Put(0, v, 9), Transfer(0, 2 * PUT_BYTES)]);
    }
    // A retry starts after the triggering write, with the full transfer budget.
    let [small, _] = run(Image, PUT_BYTES, &trace);
    let [medium, _] = run(Image, 2 * PUT_BYTES, &trace);
    let [large, _] = run(Image, 3 * PUT_BYTES, &trace);
    assert!(!small.caught_up && small.overruns > 1);
    assert!(medium.caught_up && medium.overruns == 1);
    assert!(large.caught_up && large.overruns == 0);
    assert_eq!(large.bytes, HEADER + 15 * PUT_BYTES);
    // The first hot-key version vanishes before the incremental scan visits it.
    // Two frames of retention now suffice for this particular schedule.
    let [rolling, _] = run(Incremental, 2 * PUT_BYTES, &trace);
    assert!(rolling.caught_up && rolling.overruns == 0, "{rolling:?}");
    assert_eq!(rolling.bytes, large.bytes - PUT_BYTES);
    trace.push(Transfer(0, 6 * PUT_BYTES));
    assert!(run(Image, PUT_BYTES, &trace)[0].caught_up);
}

#[test]
fn reuse_next_slot_then_delete_sent_key_and_write_during_replay() {
    let trace = [
        Put(0, 0, 9),
        Put(1, 1, 9),
        Put(2, 2, 9),
        Join(0),
        Transfer(0, PUT_BYTES),
        Put(1, 3, 9), // invalidates the next slot and forces a pack
        Delete(0),
        Transfer(0, PUT_BYTES), // surviving key 2
        Put(2, 4, 0),           // expired superseding put
        Transfer(0, 1),         // replay cut at 6, first byte in flight
        Put(1, 5, 9),           // must follow Ready(6)
        Transfer(0, 6 * PUT_BYTES),
    ];
    let [stats, _] = run(Incremental, 4 * PUT_BYTES, &trace);
    assert_eq!(stats.overruns, 0);
    assert_eq!(stats.last_ready, Some(6));
    assert!(stats.caught_up && stats.seeks > 0);
    assert_eq!(stats.bytes, 5 * PUT_BYTES + DELETE_BYTES + HEADER);
}

#[test]
fn expired_next_slot_is_skipped_without_a_ring_event() {
    let trace = [
        Put(0, 0, 9),
        Put(1, 1, 1),
        Put(2, 2, 9),
        Join(0),
        Transfer(0, PUT_BYTES),
        Advance(1),
        Transfer(0, 2 * PUT_BYTES),
    ];
    let [stats, _] = run(Incremental, PUT_BYTES, &trace);
    assert!(stats.caught_up && stats.seeks > 0);
    assert_eq!(stats.bytes, 2 * PUT_BYTES + HEADER);
}

#[test]
fn overrun_during_replay_discards_partial_input() {
    let trace = [
        Join(0),
        Put(0, 0, 9),
        Put(1, 1, 9),
        Transfer(0, 1), // one byte sent from a staged replay frame
        Delete(0),
        Put(2, 2, 9), // overwrite the next unread frame
        Transfer(0, 3 * PUT_BYTES),
    ];
    let [stats, _] = run(Incremental, 2 * PUT_BYTES, &trace);
    assert!(stats.caught_up);
    assert_eq!(stats.overruns, 1);
    assert_eq!(stats.last_ready, Some(4));
}

#[test]
fn short_buffer_does_not_skip_entries_or_ready() {
    let mut slots = [Slot::default()];
    let mut arena = [0; 2];
    let mut ring = [0; PUT_BYTES];
    let log = Log::new(&mut slots, &mut arena, 0).unwrap();
    let mut tx = Fanout::new(log, Ring::new(&mut ring).unwrap());
    tx.put(b"k", b"v", 9).unwrap();
    let mut join = tx.rolling();
    let mut buf = [0; PUT_BYTES];
    for len in [HEADER + 2, HEADER] {
        assert_eq!(
            tx.stage(&mut join, &mut buf[..len - 1]),
            Err(FanoutError::FrameTooLarge)
        );
        assert!(join.live().is_none());
        assert_eq!(tx.stage(&mut join, &mut buf), Ok(len));
    }
    assert_eq!(tx.pending(&join.live().unwrap()), Ok(&[][..]));
}
