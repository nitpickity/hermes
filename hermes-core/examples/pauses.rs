//! Measure snapshot work on one writer. Zero calls means a scan completed
//! in a single turn. Timings exclude publication and receiver checks.
use hermes_core::{Cursor, Fanout, FanoutError, Frame, HEADER, Log, Ring, Slot};
use std::time::Instant;

mod join;
use join::*;

fn run(puts: &[Put], writes: usize, calls: usize) {
    let mut slots = vec![Slot::default(); KEYS];
    // Enough append space for preload, warmup and the whole run without packing.
    let mut arena = vec![0; puts.iter().map(|p| p.size + 8).sum()];
    let mut ring = vec![0; RING];
    let log = Log::new(&mut slots, &mut arena, 0).unwrap();
    let mut tx = Fanout::new(log, Ring::new(&mut ring).unwrap());
    let mut value = vec![0x5a; MAX_VALUE];
    let mut source = vec![0; KEYS];
    let mut replica = vec![0; KEYS];
    let mut cursor = Cursor::default();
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
    let mut join = None;
    let mut reader = None;
    let mut image_bytes = 0;
    let mut caught_up = false;
    let mut turn = 0;

    loop {
        let count = if turn == 0 { KEYS + WARM } else { writes };
        for put in &puts[head..head + count] {
            head += 1;
            value[..8].copy_from_slice(&(head as u64).to_le_bytes());
            tx.put(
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
        let retained = match (&reader, &join) {
            (Some(reader), _) => tx.pending(reader).map(|_| ()),
            (_, Some(scan)) => tx.check_lag(scan),
            _ => Ok(()),
        };
        match retained {
            Err(FanoutError::Lagged) => break,
            Ok(()) => (),
            Err(e) => panic!("{e:?}"),
        }

        // One uninterrupted snapshot task per writer turn. A large staged
        // frame can span several sends. Never stage again until it drains.
        let n = BUDGET.min(used - sent);
        input.extend_from_slice(&batch[sent..sent + n]);
        sent += n;
        let mut left = BUDGET - n;
        if turn == 0 || (join.is_some() && left > 0) {
            let start = Instant::now();
            if calls == 0 {
                let (position, len) = one_turn(&tx, &mut batch);
                reader = Some(position);
                scanned = KEYS;
                used = len;
            } else {
                let scan = join.get_or_insert_with(|| tx.rolling());
                used = 0;
                for _ in 0..calls {
                    let n = tx.stage(scan, &mut batch[used..used + MAX_FRAME]).unwrap();
                    used += n;
                    if n == 0 {
                        seeks += 1;
                    }
                    if let Some(position) = scan.live() {
                        reader = Some(position);
                        join = None;
                        break;
                    }
                    if used >= left {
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
                let ready_bytes = if reader.is_some() { HEADER } else { 0 };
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

        if let Some(position) = &mut reader {
            while left != 0 {
                let live = tx.pending(position).unwrap();
                if live.is_empty() {
                    break;
                }
                let n = left.min(live.len());
                input.extend_from_slice(&live[..n]);
                tx.written(position, n).unwrap();
                left -= n;
            }
            caught_up = sent == used && tx.pending(position).unwrap().is_empty();
        }
        total_bytes += BUDGET - left;
        ready |= receive(&mut input, &mut cursor, &mut replica, puts, &value);
        turn += 1;
        if caught_up {
            assert!(input.is_empty());
            assert!(ready && source == replica);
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
