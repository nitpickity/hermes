//! Storage and ring measurements. Example arguments:
//! `storage 10000 128 75 uniform` or `distribution 10 65536 0 copy`.
use hermes_core::{Fanout, FanoutError, HEADER, Log, Ring, Slot};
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
    let mut slots = vec![Slot::default(); n];
    let mut bytes = vec![0; live * 100 / occupancy];
    eprintln!(
        "live={live} reserved={}",
        bytes.len() + n * size_of::<Slot>()
    );
    let mut log = Log::new(&mut slots, &mut bytes, 0).unwrap();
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
            log.remove(&key).unwrap().unwrap();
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
    let log = Log::new(&mut [], &mut [], 0).unwrap();
    let mut ring = vec![0; size * 8];
    let mut tx = Fanout::new(log, Ring::new(&mut ring).unwrap());
    let mut join = tx.rolling();
    tx.stage(&mut join, &mut [0; HEADER]).unwrap();
    let start = join.live().unwrap();
    // Expired puts are transmitted but require no storage. Populate the entire
    // ring before timing and replay each batch from its immutable position.
    let value = vec![42; size - HEADER];
    let mut positions = Vec::new();
    let mut reader = start;
    for _ in 0..8 {
        positions.push(reader);
        tx.put(&[], &value, 0).unwrap();
        tx.written(&mut reader, size).unwrap();
    }
    if mode == "stall" {
        tx.put(&[], &value, 0).unwrap();
    }
    let mut readers = vec![start; n];
    let mut buffers = vec![vec![0u8; if mode == "cursor" { 0 } else { size }]; n];
    let rounds = (512 * 1024 * 1024 / (size * n)).clamp(64, 16384);
    measure("broadcast", rounds, |round| {
        let mut delivered = 0;
        for (i, reader) in readers.iter_mut().enumerate() {
            if mode == "stall" && i % 10 == 0 {
                assert_eq!(tx.pending(reader), Err(FanoutError::Lagged));
                continue;
            }
            *reader = positions[if mode == "stall" {
                1 + round % 7
            } else {
                round % 8
            }];
            let src = &tx.pending(reader).unwrap()[..size];
            if mode != "cursor" {
                buffers[i].copy_from_slice(src);
                black_box(&buffers[i]);
            }
            tx.written(reader, size).unwrap();
            black_box(reader);
            delivered += size;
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
