use hermes_core::{Log, Slot};
use std::time::Instant;

fn main() {
    let n: usize = std::env::args().nth(1).unwrap().parse().unwrap();
    let mut slots = (0..n).map(|_| Slot::EMPTY).collect::<Vec<_>>();
    let mut log = Log::new(&mut slots, std::alloc::System, (n + 500) * 3334, 0).unwrap();
    let start = Instant::now();
    for i in 0..n {
        log.put(&(i as u64).to_le_bytes(), &[1; 3326], 10).unwrap();
    }
    println!("{n} keys: fill {:?}", start.elapsed());
    let start = Instant::now();
    for i in 0..500 {
        let key = (i * 7919 % n) as u64;
        log.put(&key.to_le_bytes(), &[2; 3326], 11).unwrap();
    }
    println!("500 overwrites {:?}", start.elapsed());
    let start = Instant::now();
    log.put(&0u64.to_le_bytes(), &[3; 3326], 11).unwrap();
    println!("forced pack {:?}", start.elapsed());
    assert_eq!(log.len(), n);
    assert_eq!(log.iter().count(), n);
}
