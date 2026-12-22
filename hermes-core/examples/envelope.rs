//! Storage and ring measurements. Example arguments:
//! `storage 10000 128 75 uniform` or `distribution 10 65536 0 copy`.
use hermes_core::{HEADER, Log, Slot, Topic, TopicError};
use std::hint::black_box;
use std::mem::size_of;
use std::time::Instant;

// Latencies are service times for a single operation (or one complete broadcast).
fn measure(name: &str, count: usize, mut run: impl FnMut(usize) -> usize) {
    let mut times = Vec::with_capacity(count);
    let mut bytes = 0;
    let start = Instant::now();
    for i in 0..count {
        let t = Instant::now();
        bytes += run(i);
        times.push(t.elapsed().as_nanos());
    }
    let elapsed = start.elapsed();
    times.sort_unstable();
    println!(
        "{name},{count},{bytes},{},{},{},{}",
        elapsed.as_nanos(),
        times[count / 2],
        times[count * 99 / 100],
        times[count - 1]
    );
}

fn storage(n: usize, size: usize, occupancy: usize, mode: &str) {
    let mut seed = 42u64;
    let mut random = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed as usize
    };
    let len = |i: usize| {
        if mode == "mixed" {
            [32, 256, 4096][i % 3]
        } else {
            size
        }
    };
    let live: usize = (0..n).map(|i| 8 + len(i)).sum();
    let mut slots = (0..n).map(|_| Slot::EMPTY).collect::<Vec<_>>();
    eprintln!(
        "live={live} logical_limit_plus_slots={}",
        live * 100 / occupancy + n * size_of::<Slot<std::alloc::System>>()
    );
    let mut log = Log::new(&mut slots, std::alloc::System, live * 100 / occupancy, 0).unwrap();
    let value = [3; 4096];
    measure("fill", n, |i| {
        let expiry = match mode {
            "storm" => 1,
            "stagger" => (i % 100 + 1) as u64,
            _ => 3600,
        };
        log.put(&(i as u64).to_le_bytes(), &value[..len(i)], expiry)
            .unwrap();
        8 + len(i)
    });
    if matches!(mode, "storm" | "stagger" | "none") {
        measure("advance", if mode == "storm" { 1 } else { 100 }, |i| {
            log.advance((i + 1) as u64).unwrap();
            0
        });
        assert_eq!(log.len(), if mode == "none" { n } else { 0 });
        return;
    }
    let mut choose = || {
        let range = if mode == "hot" && random() % 10 != 0 {
            n / 100
        } else {
            n
        };
        ((random() % range) as u64).to_le_bytes()
    };
    measure("lookup", 50000, |_| {
        let e = black_box(log.get(&choose()).unwrap());
        e.key.len() + e.value.len()
    });
    measure("replace", if occupancy == 100 { 256 } else { 50000 }, |i| {
        let key = choose();
        if mode == "churn" {
            log.delete(&key).unwrap().unwrap();
        }
        let length = len(i);
        log.put(&key, &value[..length], 4000).unwrap();
        8 + length
    });
    assert_eq!(log.len(), n);
    measure("scan", 8, |_| {
        log.iter()
            .map(|e| {
                black_box(&e);
                e.key.len() + e.value.len()
            })
            .sum()
    });
}

fn distribution(n: usize, size: usize, mode: &str) {
    assert!(size > HEADER);
    let mut history = [0; 128]; // eight references
    let mut slots = [Slot::EMPTY; 9];
    let mut topic = Topic::new(&mut slots, std::alloc::System, 9 * size, &mut history, 0).unwrap();
    let value = vec![42; size - HEADER - 1];
    let stalled = topic.subscribe();
    for key in 0..8 {
        topic.put(&[key], &value, 1).unwrap();
    }
    if mode == "stall" {
        topic.put(&[8], &value, 1).unwrap();
    }
    let mut buffers = vec![vec![0; size]; n];
    let rounds = (512 * 1024 * 1024 / (size * n)).clamp(64, 16384);
    measure("broadcast", rounds, |round| {
        let mut delivered = 0;
        for (i, dst) in buffers.iter_mut().enumerate() {
            if mode == "stall" && i % 10 == 0 {
                assert!(matches!(
                    topic.has_pending(&stalled),
                    Err(TopicError::Lagged)
                ));
                continue;
            }
            let mut reader = topic
                .resume((round % 8 + usize::from(mode == "stall")) as u64)
                .unwrap();
            if mode != "cursor" {
                assert_eq!(topic.read(&mut reader, dst), Ok(size));
                black_box(dst);
                delivered += size;
            }
            black_box(reader);
        }
        delivered
    });
}

fn main() {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let n = args[1].parse().unwrap();
    let size = args[2].parse().unwrap();
    match args[0].as_str() {
        "storage" => storage(n, size, args[3].parse().unwrap(), &args[4]),
        "distribution" => distribution(n, size, &args[4]),
        _ => panic!("unknown layer"),
    }
}
