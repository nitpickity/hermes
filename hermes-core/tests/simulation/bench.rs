//! Deterministic join workloads. Run convergence_matrix in release mode with --ignored.
use super::*;

const INITIAL: usize = 4096;
const UPDATES: usize = INITIAL * 8;

#[derive(Clone, Copy, Debug)]
enum Workload {
    Uniform,
    Hot,
    Deletes,
    Expiry,
}

fn run_case(
    mode: Mode,
    workload: Workload,
    seed: u64,
    writes: usize,
    reads: usize,
    retention: usize,
    steps: usize,
) {
    let mut slots = vec![Slot::default(); INITIAL];
    let mut arena = vec![0; INITIAL * 12];
    let mut ring = vec![0; retention * PUT_BYTES];
    let mut log = Log::new(&mut slots, &mut arena, 0).unwrap();
    let mut model = Model::default();
    let mut deadlines = vec![u64::MAX; INITIAL];
    for key in 0..INITIAL as u32 {
        log.put(&key.to_be_bytes(), &0u32.to_be_bytes(), u64::MAX)
            .unwrap();
        model.changes.push((key, Some((0, u64::MAX))));
    }
    // Preload affects sequence numbers but predates the ring.
    let mut topic = Topic::from_log(log, &mut ring).unwrap();
    let mut stats = Stats::default();
    let mut session = Session::join(&topic, &model, mode, steps, &mut stats);
    let mut random = seed;
    let horizon = UPDATES / writes;
    let mut ticks = 0;
    for tick in 1..=horizon {
        ticks = tick;
        model.now = tick as u64;
        topic.advance(model.now).unwrap();
        if matches!(workload, Workload::Expiry) {
            session.view.retain(|_, pair| pair.1 > model.now);
        }
        for index in 1..=writes {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            let range = if matches!(workload, Workload::Hot) {
                40
            } else {
                INITIAL
            };
            let slot = (random % range as u64) as usize;
            let key = slot as u32;
            if matches!(workload, Workload::Deletes)
                && index % 4 == 0
                && deadlines[slot] > model.now
            {
                topic.delete(&key.to_be_bytes()).unwrap();
                deadlines[slot] = 0;
                model.changes.push((key, None));
                model.bytes += DELETE_BYTES;
            } else {
                let value = ((tick - 1) * writes + index) as u32;
                let deadline = if matches!(workload, Workload::Expiry) && index % 4 == 0 {
                    model.now + 8
                } else {
                    u64::MAX
                };
                topic
                    .put(&key.to_be_bytes(), &value.to_be_bytes(), deadline)
                    .unwrap();
                deadlines[slot] = deadline;
                model.changes.push((key, Some((value, deadline))));
                model.bytes += PUT_BYTES;
            }
        }
        session.transfer(
            &topic,
            &model,
            retention * PUT_BYTES,
            reads * PUT_BYTES,
            &mut stats,
        );
        if stats.caught_up {
            break;
        }
    }

    let live = stats.caught_up;
    let Stats {
        bytes,
        scanned,
        seeks,
        overruns,
        ..
    } = stats;
    // Freeze time and drain without resetting the session or increasing its budget.
    let mut recovery = 0;
    while !stats.caught_up {
        recovery += 1;
        assert!(recovery <= 4 * INITIAL.div_ceil(reads) + 10);
        session.transfer(
            &topic,
            &model,
            retention * PUT_BYTES,
            reads * PUT_BYTES,
            &mut stats,
        );
    }
    let published = model.bytes;
    println!(
        "join,{workload:?},{seed},{writes},{reads},{retention},{mode:?},{live},{ticks},{published},{bytes},{scanned},{seeks},{overruns},{recovery},{steps}"
    );
}

#[test]
#[ignore = "deterministic join benchmark"]
fn convergence_matrix() {
    println!(
        "join,workload,seed,writes,reads,ring,mode,caught_up,ticks,published_bytes,sent_bytes,scanned,seeks,restarts,recovery_ticks,stage_budget"
    );
    for workload in [
        Workload::Uniform,
        Workload::Hot,
        Workload::Deletes,
        Workload::Expiry,
    ] {
        for seed in [42, 137, 7919] {
            for writes in [8, 32] {
                for reads in [writes, writes * 3 / 2, writes * 2, writes * 4] {
                    for retention in [1024, 1792, 2048, 4096] {
                        for mode in [Image, Incremental] {
                            let steps = match mode {
                                Image => 0,
                                Incremental => 2 * reads,
                            };
                            run_case(mode, workload, seed, writes, reads, retention, steps);
                        }
                    }
                }
            }
        }
    }
    // Follow-up controls: same updates, byte grants and retries. Vary only the stage limit.
    for workload in [
        Workload::Uniform,
        Workload::Hot,
        Workload::Deletes,
        Workload::Expiry,
    ] {
        for seed in [42, 137, 7919] {
            for retention in [1792, 2048, 4096] {
                for steps in [16, 64, 128, 256] {
                    run_case(Incremental, workload, seed, 8, 16, retention, steps);
                }
            }
        }
    }
}
