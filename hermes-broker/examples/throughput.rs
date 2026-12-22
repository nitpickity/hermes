//! Loopback fanout throughput: readers, writes, optional target writes/s (0 = burst).
use hermes_broker::{now, serve};
use hermes_core::{Entry, Frame, HEADER, Log, Slot, Topic};
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    mpsc,
};
use std::thread;
use std::time::{Duration, Instant};

const KEYS: usize = 300_000;
const FRAME: usize = HEADER + 8 + 8;
const TIMEOUT: Duration = Duration::from_secs(60);

fn encode(out: &mut Vec<u8>, frame: Frame<'_>) {
    for part in frame.encode(&mut [0; HEADER]).unwrap() {
        out.extend_from_slice(part);
    }
}

// Poll a small group of sockets per worker. Compare the full wire stream even
// when reads split frames. Keep one offset per reader and one scratch buffer.
fn receive(
    address: SocketAddr,
    count: usize,
    streams: [&[u8]; 2],
    done: mpsc::Sender<()>,
) -> io::Result<()> {
    let mut sockets = Vec::new();
    for _ in 0..count {
        let mut socket = TcpStream::connect_timeout(&address, TIMEOUT)?;
        socket.write_all(&[0; 8])?;
        socket.set_nonblocking(true)?;
        sockets.push(socket);
    }
    let mut buf = vec![0; 256 << 10];
    for stream in streams {
        let mut offsets = vec![0; count];
        let mut left = count;
        let deadline = Instant::now() + TIMEOUT;
        while left > 0 {
            let mut progress = false;
            for (socket, offset) in sockets.iter_mut().zip(&mut offsets) {
                if *offset == stream.len() {
                    continue;
                }
                let limit = buf.len().min(stream.len() - *offset);
                let read = match socket.read(&mut buf[..limit]) {
                    Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                    result => result?,
                };
                if buf[..read] != stream[*offset..*offset + read] {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                *offset += read;
                progress = true;
                left -= usize::from(*offset == stream.len());
            }
            if Instant::now() > deadline {
                return Err(io::ErrorKind::TimedOut.into());
            }
            if !progress {
                thread::sleep(Duration::from_micros(50));
            }
        }
        done.send(()).map_err(|_| io::ErrorKind::BrokenPipe)?;
    }
    Ok(())
}

fn publish(address: SocketAddr, input: &[u8], rate: usize) -> io::Result<(Instant, f64, f64)> {
    let mut writer = TcpStream::connect(address)?;
    writer.set_nodelay(true)?;
    writer.set_write_timeout(Some(TIMEOUT))?;
    let mut replies = writer.try_clone()?;
    replies.set_read_timeout(Some(TIMEOUT))?;
    let mut acks = vec![0; input.len() / FRAME];
    thread::scope(|scope| {
        let ack = scope.spawn(|| {
            replies.read_exact(&mut acks)?;
            let end = Instant::now();
            if acks.iter().any(|&byte| byte != 0) {
                return Err(io::Error::other("publish rejected"));
            }
            Ok(end)
        });
        let start = Instant::now();
        for (batch, bytes) in input.chunks(4096 * FRAME).enumerate() {
            if rate > 0 {
                let due = Duration::from_secs_f64((batch * 4096) as f64 / rate as f64);
                thread::sleep(due.saturating_sub(start.elapsed()));
            }
            writer.write_all(bytes)?;
        }
        let sent = start.elapsed().as_secs_f64();
        let accepted = ack.join().unwrap()?.duration_since(start).as_secs_f64();
        Ok((start, sent, accepted))
    })
}

fn main() -> io::Result<()> {
    let mut args = std::env::args()
        .skip(1)
        .map(|s| s.parse::<usize>().unwrap());
    let readers = args.next().unwrap_or(1);
    let writes = args.next().unwrap_or(1_000_000);
    let rate = args.next().unwrap_or(0);
    assert!(readers <= 512 && (1..=4_000_000).contains(&writes));
    let incoming = TcpListener::bind("127.0.0.1:0")?;
    let outgoing = TcpListener::bind("127.0.0.1:0")?;
    let publisher = incoming.local_addr()?;
    let subscriber = outgoing.local_addr()?;
    let mut slots = (0..KEYS).map(|_| Slot::EMPTY).collect::<Vec<_>>();
    let mut history = vec![0; 64 << 20];
    let mut log = Log::new(&mut slots, std::alloc::System, 2 * KEYS * 16, now()).unwrap();
    let expires_at = now() + 3600;
    let mut snapshot = Vec::with_capacity(KEYS * FRAME + HEADER);
    for key in 0..KEYS as u64 {
        let key = key.to_le_bytes();
        let seq = log.put(&key, &[0; 8], expires_at).unwrap();
        encode(
            &mut snapshot,
            Frame::Put(Entry {
                key: &key,
                value: &[0; 8],
                expires_at,
                seq,
            }),
        );
    }
    encode(&mut snapshot, Frame::Ready { head: log.head() });
    let mut input = Vec::with_capacity(writes * FRAME);
    let mut live = Vec::with_capacity(writes * FRAME);
    for index in 0..writes as u64 {
        let key = (index * 7919 % KEYS as u64).to_le_bytes();
        let value = (index + 1).to_le_bytes();
        let mut entry = Entry {
            key: &key,
            value: &value,
            expires_at,
            seq: 0,
        };
        encode(&mut input, Frame::Put(entry));
        entry.seq = log.head() + index + 1;
        encode(&mut live, Frame::Put(entry));
    }

    let mut topic = Topic::from_log(log, &mut history).unwrap();
    let running = AtomicBool::new(true);
    thread::scope(|scope| {
        let server = scope.spawn(|| {
            serve(incoming, outgoing, &mut topic, || {
                running.load(Ordering::Relaxed)
            })
        });
        let started = Instant::now();
        let (done, progress) = mpsc::channel();
        let streams = [snapshot.as_slice(), live.as_slice()];
        let workers = readers.min(7);
        let mut clients = Vec::new();
        for worker in 0..workers {
            let count = readers / workers + usize::from(worker < readers % workers);
            let report = done.clone();
            clients.push(scope.spawn(move || receive(subscriber, count, streams, report)));
        }
        drop(done);
        let wait = || -> io::Result<()> {
            for _ in 0..workers {
                progress.recv_timeout(TIMEOUT).map_err(io::Error::other)?;
            }
            Ok(())
        };
        let result = (|| -> io::Result<()> {
            wait()?;
            let bootstrap = started.elapsed().as_secs_f64();
            let (start, sent, accepted) = publish(publisher, &input, rate)?;
            wait()?;
            let drained = start.elapsed().as_secs_f64();
            println!(
                "readers={readers} writes={writes} target={rate} snapshot_s={bootstrap:.4} submit_s={sent:.6} ack_s={accepted:.6} drain_s={drained:.6} ack_per_s={:.0} completed_per_s={:.0} verified={}",
                writes as f64 / accepted,
                writes as f64 / drained,
                readers * writes
            );
            Ok(())
        })();
        running.store(false, Ordering::Relaxed);
        server.join().unwrap()?;
        for client in clients {
            client.join().unwrap()?;
        }
        result
    })
}
