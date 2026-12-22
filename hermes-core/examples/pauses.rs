//! Measure snapshot work on one writer. Zero calls means a scan completed
//! in a single turn. Timings exclude publication and receiver checks.
use hermes_core::{Frame, HEADER, Slot, StreamValidator, Topic, TopicError};
use std::time::Instant;

mod join;
use join::*;

fn run(puts: &[Put], writes: usize, calls: usize) {
    let mut slots = (0..KEYS).map(|_| Slot::EMPTY).collect::<Vec<_>>();
    let mut history = vec![0; RING];
    let mut topic = Topic::new(
        &mut slots,
        std::alloc::System,
        puts.iter().map(|p| p.size + 8).sum(),
        &mut history,
        0,
    )
    .unwrap();
    let mut value = vec![0x5a; MAX_VALUE];
    let mut source = vec![0; KEYS];
    let mut view = vec![0; KEYS];
    let mut validator = StreamValidator::default();
    let mut input = Vec::new();
    let mut times = Vec::new();
    let mut seeks = 0;
    let mut scanned = 0;
    let mut large_max = 0;
    let mut huge_max = 0;
    let mut large_count = 0;
    let mut huge_count = 0;
    let mut ready = false;
    let mut replay_max = 0;
    let mut replaying = false;
    let mut ordinary_max = 0;
    let mut total_bytes = 0;
    let mut published = 0;
    let mut head = 0;
    let mut batch = Vec::new();
    let mut used = 0;
    let mut sent = 0;
    let mut subscription = None;
    let mut image_bytes = 0;
    let mut caught_up = false;
    let mut turn = 0;

    loop {
        let count = if turn == 0 { KEYS + WARM } else { writes };
        for put in &puts[head..head + count] {
            head += 1;
            value[..8].copy_from_slice(&(head as u64).to_le_bytes());
            topic
                .put(
                    &(put.key as u64).to_le_bytes(),
                    &value[..put.size],
                    u64::MAX,
                )
                .unwrap();
            source[put.key] = head;
            if turn != 0 {
                published += HEADER + 8 + put.size;
            }
        }
        if turn == 0 {
            image_bytes = HEADER
                + source
                    .iter()
                    .map(|&seq| HEADER + 8 + puts[seq - 1].size)
                    .sum::<usize>();
            let capacity = if calls == 0 {
                image_bytes
            } else {
                BUDGET + MAX_FRAME
            };
            // Warm the destination pages for both methods before timing.
            batch.resize(capacity, 1);
            std::hint::black_box(&batch);
        }
        if let Some(stream) = &subscription {
            match topic.has_pending(stream) {
                Err(TopicError::Lagged) => break,
                Ok(_) => (),
                Err(e) => panic!("{e:?}"),
            }
        }

        // One uninterrupted snapshot task per writer turn. A large staged
        // frame can span several sends. Never stage again until it drains.
        let n = BUDGET.min(used - sent);
        input.extend_from_slice(&batch[sent..sent + n]);
        sent += n;
        let mut left = BUDGET - n;
        if turn == 0 || (subscription.is_some_and(|s| !s.is_ready()) && left > 0) {
            let start = Instant::now();
            if calls == 0 {
                let (position, len) = one_turn(&topic, &mut batch);
                subscription = Some(position);
                scanned = KEYS;
                used = len;
            } else {
                let scan = subscription.get_or_insert_with(|| topic.subscribe());
                used = 0;
                for _ in 0..calls {
                    let n = topic
                        .read(scan, &mut batch[used..used + MAX_FRAME])
                        .unwrap();
                    used += n;
                    if n == 0 {
                        seeks += 1;
                    }
                    if scan.is_ready() || used >= left {
                        break;
                    }
                }
            }
            let ns = start.elapsed().as_nanos();
            times.push(ns);
            // Classify stages outside the timer. The scan emits whole puts through
            // the initial head. Replay may start or end with a partial frame.
            let mut largest = 0;
            let mut replay = false;
            if calls != 0 {
                let ready_bytes = if subscription.is_some_and(|s| s.is_ready()) {
                    HEADER
                } else {
                    0
                };
                let mut data = &batch[..used - ready_bytes];
                while !data.is_empty() && !replaying {
                    match Frame::decode(data).unwrap() {
                        Some((Frame::Put(e), rest)) if e.seq <= (KEYS + WARM) as u64 => {
                            scanned += 1;
                            largest = largest.max(data.len() - rest.len());
                            data = rest;
                        }
                        _ => replaying = true,
                    }
                }
                replay = !data.is_empty();
            }
            if largest == MAX_FRAME {
                huge_count += 1;
                huge_max = huge_max.max(ns);
            } else if largest > BUDGET {
                large_count += 1;
                large_max = large_max.max(ns);
            } else if replay {
                replay_max = replay_max.max(ns);
            } else {
                ordinary_max = ordinary_max.max(ns);
            }
            let n = left.min(used);
            input.extend_from_slice(&batch[..n]);
            sent = n;
            left -= n;
        }

        if let Some(position) = &mut subscription
            && position.is_ready()
        {
            if batch.len() < MAX_FRAME {
                batch.resize(MAX_FRAME, 0);
            }
            while left != 0 {
                used = topic.read(position, &mut batch).unwrap();
                sent = left.min(used);
                input.extend_from_slice(&batch[..sent]);
                left -= sent;
                if used == 0 {
                    break;
                }
            }
            caught_up = sent == used && !topic.has_pending(position).unwrap();
        }
        total_bytes += BUDGET - left;
        ready |= receive(&mut input, &mut validator, &mut view, puts, &value);
        turn += 1;
        if caught_up {
            assert!(input.is_empty());
            assert!(ready && source == view);
            break;
        }
        if head + writes > puts.len() {
            break;
        }
    }
    times.sort_unstable();
    let result = if caught_up {
        "live"
    } else if head + writes > puts.len() {
        "limit"
    } else {
        "lag"
    };
    println!(
        "{writes},{calls},{image_bytes},{result},{turn},{published},{total_bytes},{scanned},{seeks},{},{},{},{},{ordinary_max},{large_max},{huge_max},{replay_max},{large_count},{huge_count}",
        times.len(),
        times.iter().sum::<u128>(),
        times[(times.len() * 99).div_ceil(100) - 1],
        times.last().unwrap()
    );
}

fn main() {
    println!(
        "seed,pattern,writes,calls,image_bytes,result,turns,published_bytes,sent_bytes,scanned,seeks,tasks,total_ns,p99_ns,max_ns,ordinary_max_ns,large_max_ns,huge_max_ns,replay_max_ns,large_tasks,huge_tasks"
    );
    for (round, seed) in [42, 127, 997, 1337, 7919].into_iter().enumerate() {
        let mut budgets = [0, 16, 64, 256];
        budgets.rotate_left(round % 4);
        for (pattern, range) in [("uniform", KEYS), ("hot", KEYS / 100)] {
            let puts = schedule(seed, range);
            for writes in [8, 24, 28, 32] {
                for calls in budgets {
                    print!("{seed},{pattern},");
                    run(&puts, writes, calls);
                }
            }
        }
    }
}
