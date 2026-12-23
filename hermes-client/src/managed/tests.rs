use super::*;
use hermes_core::Entry;

fn put<'a>(seq: u64, key: &'a [u8], value: &'a [u8], expires_at: u64) -> Frame<'a> {
    Frame::Put(Entry {
        seq,
        key,
        value,
        expires_at,
    })
}

#[test]
fn clock_reversal_is_visible_and_cannot_revive_a_frozen_key() {
    for donating in [true, false] {
        let mut view = View::new(1, 2).unwrap();
        let deadline = now().unwrap() + 100;
        view.apply(put(1, b"k", b"v", deadline)).unwrap();
        view.apply(Frame::Ready { head: 1 }).unwrap();
        view.disconnect(Error::Disconnected, Phase::Disconnected);
        if donating {
            assert!(view.freeze().unwrap());
        }
        let status = view.read(b"k", deadline - 1).unwrap().status;
        assert!(status.is_stale());
        assert_eq!(view.read(b"k", deadline).unwrap().value, None);
        assert!(matches!(
            view.read(b"k", deadline - 1),
            Err(Error::Storage(StorageError::TimeReversed))
        ));
        assert_eq!(view.sub().unwrap().head(), Some(1));
        assert_eq!(view.sub().unwrap().len(), usize::from(donating));
        view.phase = Phase::Disconnected;
        view.advance(deadline).unwrap();
        assert!(view.sub().unwrap().is_empty());
    }
}

#[test]
#[ignore = "read latency and lock wait under contention"]
fn read_latency() {
    use std::{
        sync::atomic::{AtomicBool, Ordering},
        thread,
    };
    let samples = 50_000;
    for size in [32, 65510] {
        let shared = Shared::new(View::new(1, 65536).unwrap());
        let payload = vec![42; size];
        shared
            .lock()
            .apply(put(1, b"k", &payload, u64::MAX))
            .unwrap();
        shared.lock().apply(Frame::Ready { head: 1 }).unwrap();
        let mut waits = Vec::with_capacity(samples);
        let mut reads = Vec::with_capacity(samples);
        let stop = AtomicBool::new(false);
        let updates = thread::scope(|scope| {
            let writer = scope.spawn(|| {
                let mut seq = 1;
                while !stop.load(Ordering::Acquire) {
                    seq += 1;
                    shared
                        .lock()
                        .apply(put(seq, b"k", &payload, u64::MAX))
                        .unwrap();
                }
                seq - 1
            });
            for _ in 0..samples {
                let start = Instant::now();
                let mut view = shared.lock();
                let wait = start.elapsed().as_nanos();
                let copy = view.read(b"k", now().unwrap()).unwrap();
                drop(view);
                reads.push(start.elapsed().as_nanos());
                waits.push(wait);
                std::hint::black_box(copy);
            }
            stop.store(true, Ordering::Release);
            writer.join().unwrap()
        });
        for (label, mut times) in [("lock", waits), ("read", reads)] {
            times.sort_unstable();
            println!(
                "{size} B {updates} writes {label} p50/p99/max {}/{}/{} ns",
                times[samples / 2],
                times[samples * 99 / 100],
                times[samples - 1]
            );
        }
    }

    for due in [1, 100_000] {
        let mut view = View::new(100_000, 1_000_000).unwrap();
        let time = now().unwrap() + 100;
        for i in 0..100_000u64 {
            view.apply(put(
                i + 1,
                &i.to_be_bytes(),
                b"x",
                if i < due { time } else { u64::MAX },
            ))
            .unwrap();
        }
        view.apply(Frame::Ready { head: 100_000 }).unwrap();
        let shared = Shared::new(view);
        let entered = std::sync::Barrier::new(2);
        thread::scope(|scope| {
            scope.spawn(|| {
                let mut view = shared.lock();
                entered.wait();
                view.advance(time).unwrap();
            });
            entered.wait();
            let start = Instant::now();
            let mut view = shared.lock();
            let wait = start.elapsed();
            view.read(b"k", time).unwrap();
            println!(
                "{due} expired among 100000 keys, lock {wait:?}, read {:?}",
                start.elapsed()
            );
            assert_eq!(view.sub().unwrap().len(), 100_000 - due as usize);
        });
    }
}

#[tokio::test]
async fn idle_task_releases_expired_blocks_without_lookup() {
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = Client::builder()
        .subscribe_addr(listener.local_addr().unwrap())
        .slots(1)
        .build()
        .unwrap();
    let (state, _socket) = tokio::join!(client.subscribe(), async {
        let (mut socket, _) = listener.accept().await.unwrap();
        assert_eq!(socket.read_u64().await.unwrap(), 0);
        let mut bytes = [0; 64];
        for frame in [
            put(1, b"k", b"v", now().unwrap() + 2),
            Frame::Ready { head: 1 },
        ] {
            let n = frame.encode_into(&mut bytes).unwrap();
            socket.write_all(&bytes[..n]).await.unwrap();
        }
        socket
    });
    let state = state.unwrap();
    assert_eq!(state.view.lock().sub().unwrap().len(), 1);
    time::timeout(Duration::from_secs(5), async {
        while !state.view.lock().sub().unwrap().is_empty() {
            time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(state.status().head, Some(1));
    state.close().await.unwrap();
}
