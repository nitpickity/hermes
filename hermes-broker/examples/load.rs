use hermes_broker::{MAX_FRAME, now, serve};
use hermes_core::{Entry, Frame, HEADER, Log, Slot, StreamValidator, Topic};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    mpsc,
};
use std::thread;
use std::time::{Duration, Instant};

const KEYS: usize = 300_000;
const SIZE: usize = 3326;

fn receive(
    mut socket: TcpStream,
    report: mpsc::Sender<Vec<u64>>,
    epoch: Instant,
    counts: &[usize],
) {
    socket
        .set_read_timeout(Some(Duration::from_secs(180)))
        .unwrap();
    let mut buf = vec![0; MAX_FRAME];
    let mut used = 0;
    let mut validator = StreamValidator::default();
    let mut latencies = Vec::new();
    let mut stage = 0;
    let mut total = 0;
    let mut count = 0;
    while stage < counts.len() {
        let n = match socket.read(&mut buf[used..]) {
            Ok(0) | Err(_) => return,
            Ok(n) => n,
        };
        used += n;
        let mut input = &buf[..used];
        while let Some((frame, rest)) = Frame::decode(input).unwrap() {
            validator.accept(frame).unwrap();
            match frame {
                Frame::Ready { head } => {
                    assert_eq!(head, KEYS as u64);
                    assert_eq!(count, KEYS);
                    report.send(Vec::new()).unwrap();
                }
                Frame::Put(e) => {
                    let key = u64::from_le_bytes(e.key.try_into().unwrap());
                    assert_eq!(e.value.len(), SIZE);
                    if count < KEYS {
                        assert_eq!(key, count as u64);
                        count += 1;
                    } else {
                        assert_eq!(key, (total * 7919 % KEYS) as u64);
                        let start = u64::from_le_bytes(e.value[..8].try_into().unwrap());
                        latencies.push(epoch.elapsed().as_micros() as u64 - start);
                        total += 1;
                        if latencies.len() == counts[stage] {
                            if report.send(std::mem::take(&mut latencies)).is_err() {
                                return;
                            }
                            stage += 1;
                        }
                    }
                }
                _ => panic!("unexpected delete"),
            }
            input = rest;
        }
        let left = input.len();
        buf.copy_within(used - left..used, 0);
        used = left;
    }
}

fn main() {
    let clients: usize = std::env::args()
        .nth(1)
        .unwrap_or("300".into())
        .parse()
        .unwrap();
    let seconds: usize = std::env::var("STAGE_SECONDS").map_or(5, |s| s.parse().unwrap());
    let mut rates: Vec<usize> = std::env::args()
        .skip(2)
        .map(|r| r.parse().unwrap())
        .collect();
    if rates.is_empty() {
        rates.push(500);
    }
    assert!((1..=512).contains(&clients) && rates.iter().all(|r| (1..=100_000).contains(r)));
    assert!((1..=120).contains(&seconds));
    let counts: Vec<_> = rates.iter().map(|rate| rate * seconds).collect();
    let incoming = TcpListener::bind("127.0.0.1:0").unwrap();
    let outgoing = TcpListener::bind("127.0.0.1:0").unwrap();
    let publisher = incoming.local_addr().unwrap();
    let subscriber = outgoing.local_addr().unwrap();
    let mut slots = (0..KEYS).map(|_| Slot::EMPTY).collect::<Vec<_>>();
    let arena =
        std::env::var("ARENA_BYTES").map_or((KEYS + 1000) * (SIZE + 8), |s| s.parse().unwrap());
    let mut history = vec![0; 16 << 20];
    let mut log = Log::new(&mut slots, std::alloc::System, arena, now()).unwrap();
    let expiry = now() + 3600;
    for i in 0..KEYS as u64 {
        log.put(&i.to_le_bytes(), &[1; SIZE], expiry).unwrap();
    }
    println!(
        "{} keys, {} raw bytes, {arena} logical byte limit, {clients} TCP clients, {seconds}s stages",
        log.len(),
        KEYS * (SIZE + 8)
    );
    struct Shutdown<'a>(&'a AtomicBool);
    impl Drop for Shutdown<'_> {
        fn drop(&mut self) {
            self.0.store(false, Ordering::Relaxed);
        }
    }
    let running = AtomicBool::new(true);
    let epoch = Instant::now();
    let mut topic = Topic::from_log(log, &mut history).unwrap();
    thread::scope(|scope| {
        let server = scope.spawn(|| {
            serve(incoming, outgoing, &mut topic, || {
                running.load(Ordering::Relaxed)
            })
            .unwrap()
        });
        let _shutdown = Shutdown(&running);
        let (ready, rx) = mpsc::channel();
        let counts = &counts;
        for _ in 0..clients {
            let mut socket = TcpStream::connect(subscriber).unwrap();
            socket.write_all(&[0; 8]).unwrap();
            let ready = ready.clone();
            scope.spawn(move || receive(socket, ready, epoch, counts));
        }
        drop(ready);
        for _ in 0..clients {
            rx.recv_timeout(Duration::from_secs(180)).unwrap();
        }
        println!("all snapshots verified in {:?}", epoch.elapsed());
        let mut writer = TcpStream::connect(publisher).unwrap();
        writer.set_nodelay(true).unwrap();
        let mut value = [2; SIZE];
        let mut packet = [0; HEADER + SIZE + 8];
        writer
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        writer
            .set_write_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let mut total = 0;
        for (rate, &mutations) in rates.into_iter().zip(counts) {
            let started = Instant::now();
            for i in 0..mutations {
                let due = started + Duration::from_secs_f64(i as f64 / rate as f64);
                thread::sleep(due.saturating_duration_since(Instant::now()));
                value[..8]
                    .copy_from_slice(&(due.duration_since(epoch).as_micros() as u64).to_le_bytes());
                let key = (((total + i) * 7919 % KEYS) as u64).to_le_bytes();
                let frame = Frame::Put(Entry {
                    seq: 0,
                    key: &key,
                    value: &value,
                    expires_at: expiry,
                });
                let mut dst = packet.as_mut_slice();
                for part in frame.encode(&mut [0; HEADER]).unwrap() {
                    dst.write_all(part).unwrap();
                }
                writer.write_all(&packet).unwrap();
            }
            total += mutations;
            let submitted = started.elapsed();
            let mut ack = vec![0; mutations];
            writer.read_exact(&mut ack).unwrap();
            let accepted = started.elapsed();
            assert!(ack.iter().all(|&a| a == 0));
            let mut latencies = Vec::with_capacity(clients * mutations);
            for _ in 0..clients {
                let Ok(samples) = rx.recv_timeout(Duration::from_secs(5)) else {
                    panic!(
                        "{rate}/s: only {} of {clients} readers completed",
                        latencies.len() / mutations
                    );
                };
                latencies.extend(samples);
            }
            let drained = started.elapsed();
            latencies.sort_unstable();
            let n = latencies.len();
            assert_eq!(n, clients * mutations);
            println!(
                "{rate}/s: sent {submitted:.3?}, ack {accepted:.3?}, drained {drained:.3?}; {n} verified deliveries; scheduled-to-decode ms: p50 {:.2} p99 {:.2} max {:.2}",
                latencies[n / 2] as f64 / 1000.,
                latencies[n * 99 / 100] as f64 / 1000.,
                latencies[n - 1] as f64 / 1000.
            );
            assert!(
                latencies[n - 1] < 1_000_000,
                "{rate}/s: live latency exceeded one second"
            );
        }
        running.store(false, Ordering::Relaxed);
        server.join().unwrap();
    });
}
