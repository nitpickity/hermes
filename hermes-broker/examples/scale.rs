//! Linux loopback benchmark. Build hermes-broker in the same profile first.
use hermes_broker::MAX_FRAME;
use hermes_core::{Entry, Frame, HEADER, StreamValidator};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

struct Broker(Child);
impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
impl Broker {
    fn start(capacity: usize) -> (Self, SocketAddr, SocketAddr) {
        let path = std::env::current_exe()
            .unwrap()
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .join("hermes-broker");
        let mut command = Command::new(path);
        if let Some(depth) = std::env::var_os("IO_QUEUE") {
            command.arg("--io-queue").arg(depth);
        }
        if let Some(workers) = std::env::var_os("IO_WORKERS") {
            command.arg("--io-workers").arg(workers);
        }
        let mut broker = Self(
            command
                .args(["--publish", "127.0.0.1:0", "--subscribe", "127.0.0.1:0"])
                .arg("--subscribers")
                .arg(capacity.to_string())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap(),
        );
        let mut line = String::new();
        BufReader::new(broker.0.stderr.as_mut().unwrap())
            .read_line(&mut line)
            .unwrap();
        let fields: Vec<_> = line.split_whitespace().collect();
        assert_eq!(fields.first(), Some(&"publish"), "{line}");
        (
            broker,
            fields[1].parse().unwrap(),
            fields[3].parse().unwrap(),
        )
    }
    fn cpu_ns(&self) -> u64 {
        // Include all broker threads. 100% is one logical CPU.
        std::fs::read_dir(format!("/proc/{}/task", self.0.id()))
            .unwrap()
            .map(|task| {
                std::fs::read_to_string(task.unwrap().path().join("schedstat"))
                    .unwrap()
                    .split_whitespace()
                    .next()
                    .unwrap()
                    .parse::<u64>()
                    .unwrap()
            })
            .sum()
    }
}

fn connect(addr: SocketAddr) -> TcpStream {
    let s = TcpStream::connect_timeout(&addr, Duration::from_secs(5)).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    s.set_write_timeout(Some(Duration::from_secs(10))).unwrap();
    s.set_nodelay(true).unwrap();
    s
}

fn batch(start: u32, count: usize, size: usize) -> Vec<u8> {
    let mut bytes = Vec::new();
    let value = vec![42; size];
    for i in 0..count {
        let frame = Frame::Put(Entry {
            seq: 0,
            key: &(start + i as u32).to_be_bytes(),
            value: &value,
            expires_at: u64::MAX,
        });
        for part in frame.encode(&mut [0; HEADER]).unwrap() {
            bytes.extend_from_slice(part);
        }
    }
    bytes
}

fn publish(writer: &mut TcpStream, data: &[u8], acks: &mut [u8]) {
    writer.write_all(data).unwrap();
    writer.read_exact(acks).unwrap();
    assert!(acks.iter().all(|&b| b == 0));
}

fn ready(socket: &mut TcpStream) {
    socket.write_all(&[0; 8]).unwrap();
    let mut buf = [0; HEADER];
    socket.read_exact(&mut buf).unwrap();
    assert_eq!(
        Frame::decode(&buf).unwrap(),
        Some((Frame::Ready { head: 0 }, &[][..]))
    );
}

fn receive(socket: TcpStream, size: usize, count: usize) -> u64 {
    let mut reader = BufReader::with_capacity(128 << 10, socket);
    let mut buf = vec![0; HEADER + 4 + size];
    let mut seq = 0;
    let value = vec![42; size];
    loop {
        reader.read_exact(&mut buf).unwrap();
        let Some((Frame::Put(e), [])) = Frame::decode(&buf).unwrap() else {
            panic!("invalid live frame")
        };
        assert_eq!(e.seq, seq + 1);
        assert!(e.value == value);
        if e.key == u32::MAX.to_be_bytes() {
            return seq;
        }
        assert_eq!(e.key, ((seq % count as u64) as u32).to_be_bytes());
        seq = e.seq;
    }
}

fn snapshot(addr: SocketAddr, size: usize) -> Duration {
    let start = Instant::now();
    let mut socket = BufReader::with_capacity(128 << 10, connect(addr));
    socket.get_mut().write_all(&[0; 8]).unwrap();
    let mut buf = vec![0; HEADER + 4 + size];
    let mut validator = StreamValidator::default();
    let mut seen = vec![false; 4096];
    loop {
        socket.read_exact(&mut buf[..HEADER]).unwrap();
        let n = if buf[0] == 3 {
            HEADER
        } else {
            socket.read_exact(&mut buf[HEADER..]).unwrap();
            buf.len()
        };
        let Some((frame, [])) = Frame::decode(&buf[..n]).unwrap() else {
            panic!("invalid snapshot")
        };
        validator.accept(frame).unwrap();
        match frame {
            Frame::Put(e) => seen[u32::from_be_bytes(e.key.try_into().unwrap()) as usize] = true,
            Frame::Ready { .. } => {
                assert!(seen.iter().all(|x| *x));
                return start.elapsed();
            }
            _ => panic!("unexpected delete"),
        }
    }
}

fn run(size: usize, readers: usize, count: usize, ms: u64, mode: &str) {
    assert!(matches!(mode, "live" | "stall" | "storm" | "preload"));
    assert!(size <= MAX_FRAME - HEADER - 4 && (1..=4096).contains(&count));
    assert!(readers <= 512 && ms > 0);
    // Keep requests small enough that the writer can read replies after sending.
    assert!(count * (HEADER + 4 + size) <= 1 << 20);
    assert!(mode != "stall" || readers <= 508);
    if matches!(mode, "storm" | "preload") {
        assert!(readers == 0 && count == 64 && size <= 4096);
    }
    let (broker, publish_addr, addr) = Broker::start(512);
    let mut writer = connect(publish_addr);
    let data = batch(0, count, size);
    let mut acks = vec![1; count];
    let mut live = Vec::new();
    for _ in 0..readers {
        let mut socket = connect(addr);
        ready(&mut socket);
        live.push(thread::spawn(move || receive(socket, size, count)));
    }
    let mut stalled = Vec::new();
    if mode == "stall" {
        for _ in 0..4 {
            let mut socket = connect(addr);
            ready(&mut socket);
            stalled.push(socket);
        }
    }
    let storm = mode == "storm";
    if storm || mode == "preload" {
        for key in (0..4096).step_by(count) {
            publish(&mut writer, &batch(key, count, size), &mut acks);
        }
    }
    let mut warm = 0;
    // Keep stalled readers within retention until the measurement starts.
    for _ in 0..8 {
        publish(&mut writer, &data, &mut acks);
        warm += count;
    }
    let mut samples = Vec::new();
    let cpu = broker.cpu_ns();
    let start = Instant::now();
    let mut joins = Vec::new();
    if storm {
        for _ in 0..16 {
            joins.push(thread::spawn(move || {
                (0..4).map(|_| snapshot(addr, size)).collect::<Vec<_>>()
            }));
        }
    }
    let mut during = Vec::new();
    while samples.is_empty()
        || start.elapsed() < Duration::from_millis(ms)
        || joins.iter().any(|j| !j.is_finished())
    {
        let t = Instant::now();
        publish(&mut writer, &data, &mut acks);
        let sample = t.elapsed().as_micros();
        samples.push(sample);
        if storm && joins.iter().any(|j| !j.is_finished()) {
            during.push(sample);
        }
    }
    // A final reserved key lets each reader prove it consumed the whole stream.
    let puts = samples.len() * count;
    let ack_time = start.elapsed();
    if readers > 0 {
        publish(&mut writer, &batch(u32::MAX, 1, size), &mut [1]);
        for worker in live {
            assert_eq!(worker.join().unwrap(), (puts + warm) as u64);
        }
    }
    let elapsed = start.elapsed();
    let cpu = (broker.cpu_ns() - cpu) as f64 / elapsed.as_nanos() as f64;
    let mut join_times: Vec<_> = joins.into_iter().flat_map(|j| j.join().unwrap()).collect();
    join_times.sort_unstable();
    samples.sort_unstable();
    during.sort_unstable();
    println!(
        "{mode},{size},{readers},{count},{},{:.0},{},{},{:.1},{},{},{},{}",
        samples.len(),
        puts as f64 / elapsed.as_secs_f64(),
        samples[samples.len() / 2],
        samples[samples.len() * 99 / 100],
        cpu * 100.,
        (elapsed - ack_time).as_micros(),
        during.len(),
        during
            .get(during.len() * 99 / 100)
            .copied()
            .unwrap_or_default(),
        join_times.last().copied().unwrap_or_default().as_millis()
    );
}

// A fixed number of client threads can drain thousands of sockets. Each
// group checks a complete broadcast before reading the next sequence.
fn paced(size: usize, readers: usize, rate: u32, seconds: u32) -> std::io::Result<()> {
    assert!((1..=10000).contains(&readers) && (1..=1000).contains(&rate));
    assert!((1..=60).contains(&seconds) && size <= MAX_FRAME - HEADER - 4);
    let (broker, publish_addr, addr) = Broker::start(readers);
    let mut sockets = Vec::with_capacity(readers);
    // Bound the admission burst and avoid timing out an idle publisher during setup.
    while sockets.len() < readers {
        let start = sockets.len();
        for _ in 0..256.min(readers - start) {
            sockets.push(connect(addr));
        }
        for socket in &mut sockets[start..] {
            ready(socket);
        }
    }
    let mut writer = connect(publish_addr);
    let total = (seconds * rate) as usize;
    let data = batch(0, 1, size);
    let mut ack = writer.try_clone().unwrap();
    let mut completed = vec![Instant::now(); total];
    let mut sent = Vec::with_capacity(total);
    let (replies, cpu, start) = thread::scope(|scope| -> std::io::Result<_> {
        let mut workers = Vec::new();
        for group in sockets.chunks_mut(readers.div_ceil(8)) {
            workers.push(scope.spawn(move || {
                let mut times = Vec::with_capacity(total);
                let mut buf = vec![0; HEADER + 4 + size];
                let expected = vec![42; size];
                for seq in 1..=total {
                    for socket in &mut *group {
                        socket.read_exact(&mut buf).map_err(|e| {
                            std::io::Error::new(
                                e.kind(),
                                format!("subscriber failed reading sequence {seq} of {total}: {e}"),
                            )
                        })?;
                        let Some((Frame::Put(e), [])) = Frame::decode(&buf).unwrap() else {
                            panic!("invalid frame")
                        };
                        assert_eq!(e.seq, seq as u64);
                        assert_eq!(e.key, 0u32.to_be_bytes());
                        assert!(e.value == expected);
                    }
                    times.push(Instant::now());
                }
                Ok::<_, std::io::Error>(times)
            }));
        }
        let receiver = scope.spawn(move || {
            let mut times = Vec::with_capacity(total);
            for _ in 0..total {
                let mut reply = [1];
                ack.read_exact(&mut reply).unwrap();
                assert_eq!(reply, [0]);
                times.push(Instant::now());
            }
            times
        });
        let cpu = broker.cpu_ns();
        let start = Instant::now();
        for i in 0..total {
            let at = start + Duration::from_secs_f64(i as f64 / rate as f64);
            thread::sleep(at.saturating_duration_since(Instant::now()));
            sent.push(Instant::now());
            writer.write_all(&data).unwrap();
        }
        for worker in workers {
            for (end, when) in completed.iter_mut().zip(worker.join().unwrap()?) {
                *end = (*end).max(when);
            }
        }
        Ok((receiver.join().unwrap(), cpu, start))
    })?;
    let window = Duration::from_secs(seconds as u64);
    thread::sleep(window.saturating_sub(start.elapsed()));
    let usage = (broker.cpu_ns() - cpu) as f64 / start.elapsed().as_nanos() as f64;
    let latency = |ends: &[Instant]| {
        let mut us: Vec<_> = ends
            .iter()
            .zip(&sent)
            .map(|(end, begin)| (*end - *begin).as_micros())
            .collect();
        us.sort_unstable();
        (us[total / 2], us[total * 99 / 100])
    };
    let (ack50, ack99) = latency(&replies);
    let (all50, all99) = latency(&completed);
    let within = completed.iter().filter(|&&t| t <= start + window).count();
    let tail = completed[total - 1].saturating_duration_since(start + window);
    println!(
        "bytes,readers,rate,seconds,puts,within_window,cpu_pct,ack50_us,ack99_us,all50_us,all99_us,tail_us"
    );
    println!(
        "{size},{readers},{rate},{seconds},{total},{within},{:.1},{ack50},{ack99},{all50},{all99},{}",
        usage * 100.,
        tail.as_micros()
    );
    Ok(())
}

fn main() -> std::io::Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if args.first().is_some_and(|s| s == "paced") {
        assert_eq!(args.len(), 5, "paced bytes readers puts_per_second seconds");
        return paced(
            args[1].parse().unwrap(),
            args[2].parse().unwrap(),
            args[3].parse().unwrap(),
            args[4].parse().unwrap(),
        );
    }
    println!(
        "mode,bytes,readers,batch,samples,puts_s,p50_us,p99_us,cpu_pct,tail_us,overlap_batches,overlap_p99_us,max_join_ms"
    );
    if args.is_empty() {
        for size in [64, 1024, 4096] {
            for readers in [0, 1, 4, 16, 64, 256] {
                run(size, readers, 64, 600, "live");
            }
        }
        for mode in ["stall", "preload", "storm"] {
            run(1024, if mode == "stall" { 4 } else { 0 }, 64, 600, mode);
        }
    } else {
        assert_eq!(
            args.len(),
            5,
            "bytes readers batch milliseconds live|stall|preload|storm"
        );
        run(
            args[0].parse().unwrap(),
            args[1].parse().unwrap(),
            args[2].parse().unwrap(),
            args[3].parse().unwrap(),
            &args[4],
        );
    }
    Ok(())
}
