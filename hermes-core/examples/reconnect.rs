//! Simulate reconnects with a shared link budget. Each CSV row reports
//! logical catch-up time in ms and measured writer work in ns. No TCP.
use hermes_core::{Cursor, Fanout, FanoutError, Log, Reader, Ring, Rolling, Slot};
use std::time::Instant;

mod join;
use join::*;

#[derive(Clone, Copy, PartialEq, Debug)]
enum Method {
    Image,
    Rolling,
    Lockstep,
    Shared,
}

struct Case {
    name: &'static str,
    readers: usize,
    spacing_ms: usize,
    writes_per_ms: usize,
    kib_per_ms: usize,
}

#[derive(Default)]
struct Cache {
    image: Vec<u8>,
    used: usize,
    scan: Option<Rolling>,
    start: Option<Reader>,
    builds: usize,
}

fn stage(tx: &Fanout<'_>, scan: &mut Rolling, dst: &mut [u8], budget: usize) -> usize {
    let mut used = 0;
    for _ in 0..256 {
        used += tx.stage(scan, &mut dst[used..used + MAX_FRAME]).unwrap();
        if used >= budget || scan.live().is_some() {
            break;
        }
    }
    used
}

impl Cache {
    // All arrivals are inside the demo's 30 second cache lifetime.
    fn admit(&mut self, tx: &Fanout<'_>, method: Method) -> Source {
        if let Some(scan) = &self.scan
            && tx.check_lag(scan).is_ok()
        {
            return Source::Shared;
        }
        if let Some(reader) = self.start
            && tx.pending(&reader).is_ok()
        {
            return Source::Live(reader);
        }
        self.builds += 1;
        self.used = 0;
        if method == Method::Image {
            let (reader, used) = one_turn(tx, &mut self.image);
            self.used = used;
            self.start = Some(reader);
            Source::Live(reader)
        } else {
            self.scan = Some(tx.rolling());
            self.start = None;
            Source::Shared
        }
    }

    fn fill(&mut self, tx: &Fanout<'_>, work: &mut u128) {
        if let Some(scan) = &mut self.scan {
            let start = Instant::now();
            self.used += stage(tx, scan, &mut self.image[self.used..], BUDGET);
            if let Some(reader) = scan.live() {
                self.start = Some(reader);
                self.scan = None;
            }
            *work += start.elapsed().as_nanos();
        }
    }
}

enum Source {
    Shared,
    Scan(Rolling),
    Live(Reader),
}

// One independently advancing stream. Lockstep readers share every byte,
// including partial writes. Verify their identical stream once.
struct Stream {
    source: Source,
    batch: Vec<u8>,
    unsent: std::ops::Range<usize>,
    input: Vec<u8>,
    cursor: Cursor,
    ready: bool,
    replica: Vec<usize>,
}

impl Stream {
    fn new(tx: &Fanout<'_>, cache: &mut Cache, method: Method, work: &mut u128) -> Self {
        let image = matches!(method, Method::Image | Method::Shared);
        let batch = if image {
            Vec::new()
        } else {
            vec![1; BUDGET + MAX_FRAME]
        };
        std::hint::black_box(&batch);
        let start = Instant::now();
        let (source, used) = if image {
            (cache.admit(tx, method), cache.used)
        } else {
            (Source::Scan(tx.rolling()), 0)
        };
        *work += start.elapsed().as_nanos();
        Self {
            source,
            batch,
            unsent: 0..used,
            input: Vec::new(),
            cursor: Cursor::default(),
            ready: false,
            replica: vec![0; KEYS],
        }
    }

    // Follow the growing cached prefix until Ready pins the live position.
    fn follow(&mut self, cache: &Cache) {
        if matches!(self.source, Source::Shared) {
            self.unsent.end = cache.used;
            if let Some(reader) = cache.start {
                self.source = Source::Live(reader);
            }
        }
    }

    fn lagged(&self, tx: &Fanout<'_>, cache: &Cache) -> bool {
        let retained = match &self.source {
            Source::Shared => tx.check_lag(cache.scan.as_ref().unwrap()),
            Source::Scan(scan) => tx.check_lag(scan),
            Source::Live(reader) => tx.pending(reader).map(|_| ()),
        };
        retained == Err(FanoutError::Lagged)
    }

    fn send(&mut self, tx: &Fanout<'_>, image: &[u8], budget: usize, work: &mut u128) -> usize {
        let mut left = budget;
        let mut staged = false;
        while left > 0 {
            if !self.unsent.is_empty() {
                let buf = if self.batch.is_empty() {
                    image
                } else {
                    &self.batch
                };
                let n = left.min(self.unsent.len());
                let start = self.unsent.start;
                self.input.extend_from_slice(&buf[start..start + n]);
                self.unsent.start += n;
                left -= n;
            } else {
                match &mut self.source {
                    Source::Shared => break,
                    Source::Scan(_) if staged => break,
                    Source::Scan(scan) => {
                        let start = Instant::now();
                        self.unsent = 0..stage(tx, scan, &mut self.batch, left);
                        if let Some(reader) = scan.live() {
                            self.source = Source::Live(reader);
                        }
                        staged = true;
                        *work += start.elapsed().as_nanos();
                    }
                    Source::Live(reader) => {
                        let live = tx.pending(reader).unwrap();
                        if live.is_empty() {
                            break;
                        }
                        let n = left.min(live.len());
                        self.input.extend_from_slice(&live[..n]);
                        tx.written(reader, n).unwrap();
                        left -= n;
                    }
                }
            }
        }
        budget - left
    }
}

fn run(case: &Case, method: Method, puts: &[Put]) {
    let mut slots = vec![Slot::default(); KEYS];
    let mut arena = vec![0; puts.iter().map(|p| p.size + 8).sum()];
    let mut ring = vec![0; RING];
    let log = Log::new(&mut slots, &mut arena, 0).unwrap();
    let mut tx = Fanout::new(log, Ring::new(&mut ring).unwrap());
    let mut source = vec![0; KEYS];
    let mut value = vec![0x5a; MAX_VALUE];
    let mut cache = Cache::default();
    if matches!(method, Method::Image | Method::Shared) {
        // Pre-touch space for the largest image. Report actual image bytes used.
        cache.image.resize(160 * 1024 * KIB, 1);
        std::hint::black_box(&cache.image);
    }
    let copies = if method == Method::Lockstep {
        case.readers
    } else {
        1
    };
    let mut streams: Vec<Option<Stream>> = (0..case.readers / copies).map(|_| None).collect();
    let mut arrivals: Vec<_> = (0..streams.len()).map(|i| i * case.spacing_ms).collect();
    let mut retries = vec![0; streams.len()];
    let mut head = 0;
    let mut bytes = 0;
    let mut first = 0;
    let mut live = 0;
    let mut failed = 0;
    let mut peak_bytes = 0;
    let mut times = Vec::new();
    let mut slowest = 0;
    let mut healthy = 0;
    for ms in 0..25_000 {
        let count = if ms == 0 {
            KEYS + WARM
        } else {
            case.writes_per_ms
        };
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
        }
        let mut work = 0;
        // Drop invalid readers before reusing a stale image. Retry once.
        for (i, slot) in streams.iter_mut().enumerate() {
            if let Some(stream) = slot
                && stream.lagged(&tx, &cache)
            {
                *slot = None;
                if retries[i] == 0 {
                    arrivals[i] = ms + 250;
                    retries[i] = 1;
                } else {
                    failed += copies;
                }
            }
        }
        for (i, slot) in streams.iter_mut().enumerate() {
            if arrivals[i] == ms {
                *slot = Some(Stream::new(&tx, &mut cache, method, &mut work));
            }
        }
        cache.fill(&tx, &mut work);
        let staged: usize = streams.iter().flatten().map(|s| s.batch.len()).sum();
        peak_bytes = peak_bytes.max(cache.used + staged);
        for (i, slot) in streams.iter_mut().enumerate() {
            let Some(stream) = slot else { continue };
            stream.follow(&cache);
            // Reader zero stops consuming. A lockstep group shares the stall.
            if case.name == "stall" && i == 0 && (1_000..7_000).contains(&ms) {
                continue;
            }
            bytes += copies * stream.send(&tx, &cache.image, case.kib_per_ms * KIB, &mut work);
            stream.ready |= receive(
                &mut stream.input,
                &mut stream.cursor,
                &mut stream.replica,
                puts,
                &value,
            );
            if let Source::Live(reader) = &stream.source
                && stream.unsent.is_empty()
                && tx.pending(reader).unwrap().is_empty()
            {
                assert!(stream.ready && stream.input.is_empty() && stream.replica == source);
                let elapsed = ms + 1 - i * case.spacing_ms;
                slowest = slowest.max(elapsed);
                if i != 0 || copies > 1 {
                    healthy = healthy.max(elapsed);
                }
                live += copies;
                if retries[i] == 0 {
                    first += copies;
                }
                *slot = None;
            }
        }
        times.push(work);
        if live + failed == case.readers {
            break;
        }
    }
    assert_eq!(live + failed, case.readers);
    times.sort_unstable();
    println!(
        "{},{method:?},{},{first},{live},{slowest},{healthy},{bytes},{peak_bytes},{},{},{},{},{}",
        case.name,
        case.readers,
        cache.builds,
        times.iter().sum::<u128>(),
        times[(times.len() * 99).div_ceil(100) - 1],
        times.last().unwrap(),
        times.iter().filter(|&&t| t > 1_000_000).count()
    );
}

fn main() {
    println!(
        "seed,case,method,readers,first,live,last_ms,others_ms,bytes,buffer_bytes,builds,total_ns,p99_ns,max_ns,over_ms"
    );
    for (round, seed) in [42, 127, 997].into_iter().enumerate() {
        let puts = schedule(seed, KEYS);
        let mut methods = [
            Method::Image,
            Method::Rolling,
            Method::Lockstep,
            Method::Shared,
        ];
        methods.rotate_left(round);
        for (name, readers, spacing_ms, writes_per_ms, kib_per_ms) in [
            ("burst", 8, 0, 2, 64),
            ("fleet", 80, 0, 1, 12),
            ("restart", 8, 1_000, 2, 64),
            ("warm", 5, 3_000, 1, 64),
            ("stall", 8, 0, 2, 64),
        ] {
            let case = Case {
                name,
                readers,
                spacing_ms,
                writes_per_ms,
                kib_per_ms,
            };
            assert!(readers * kib_per_ms <= 1024);
            for method in methods {
                if spacing_ms != 0 && method == Method::Lockstep {
                    continue;
                }
                print!("{seed},");
                run(&case, method, &puts);
            }
        }
    }
}

#[test]
fn shared_scan_replays_deletes_for_a_reader_joining_mid_build() {
    use hermes_core::Frame;
    let mut slots = [Slot::default(); 3];
    let mut arena = vec![0; BUDGET + 16];
    let mut ring = vec![0; BUDGET + 256];
    let mut log = Log::new(&mut slots, &mut arena, 0).unwrap();
    let value = vec![1; BUDGET / 2];
    log.put(b"a", &value, 9).unwrap();
    log.put(b"b", &value, 9).unwrap();
    log.put(b"c", b"v", 9).unwrap();
    let mut tx = Fanout::new(log, Ring::new(&mut ring).unwrap());
    let mut cache = Cache {
        image: vec![0; 2 * BUDGET + MAX_FRAME],
        ..Cache::default()
    };
    let mut work = 0;
    let mut early = Stream::new(&tx, &mut cache, Method::Shared, &mut work);
    cache.fill(&tx, &mut work);
    early.follow(&cache);
    assert!(matches!(early.source, Source::Shared));
    assert_eq!(early.send(&tx, &cache.image, 7, &mut work), 7);
    tx.remove(b"a").unwrap();
    let late = Stream::new(&tx, &mut cache, Method::Shared, &mut work);
    cache.fill(&tx, &mut work);
    assert_eq!(cache.builds, 1);
    assert!(cache.scan.is_none());
    tx.remove(b"b").unwrap();

    for mut stream in [early, late] {
        stream.follow(&cache);
        stream.send(&tx, &cache.image, 2 * BUDGET, &mut work);
        let mut input = stream.input.as_slice();
        let mut frames = std::iter::from_fn(|| {
            let (frame, rest) = Frame::decode(input).unwrap()?;
            stream.cursor.accept(frame).unwrap();
            input = rest;
            Some(frame)
        });
        for seq in 1..=3 {
            assert!(matches!(frames.next(), Some(Frame::Put(e)) if e.seq == seq));
        }
        assert_eq!(frames.next(), Some(Frame::Delete { seq: 4, key: b"a" }));
        assert_eq!(frames.next(), Some(Frame::Ready { head: 4 }));
        assert_eq!(frames.next(), Some(Frame::Delete { seq: 5, key: b"b" }));
        assert!(input.is_empty());
    }
}
