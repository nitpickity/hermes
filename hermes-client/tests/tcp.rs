use hermes_client::{
    Ack, Client, Error, Event, Phase, Replica, StorageError, Subscription, WireError,
};
use hermes_core::{Entry, Frame, HEADER};
use std::io;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{sleep, timeout};
use tokio_stream::StreamExt;

const WAIT: Duration = Duration::from_secs(4);

async fn listener() -> TcpListener {
    TcpListener::bind("127.0.0.1:0").await.unwrap()
}

fn client(peer: &TcpListener) -> hermes_client::Builder {
    let addr = peer.local_addr().unwrap();
    Client::builder()
        .publish_addr(addr)
        .subscribe_addr(addr)
        .slots(4)
        .frame_bytes(64)
}

fn wire(frames: &[Frame<'_>]) -> Vec<u8> {
    frames
        .iter()
        .flat_map(|f| f.encode(&mut [0; HEADER]).unwrap().concat())
        .collect()
}

fn put<'a>(seq: u64, key: &'a [u8], value: &'a [u8]) -> Frame<'a> {
    Frame::Put(Entry {
        seq,
        key,
        value,
        expires_at: u64::MAX,
    })
}

async fn join(peer: &TcpListener, after: u64, frames: &[Frame<'_>]) -> TcpStream {
    timeout(WAIT, async {
        let (mut socket, _) = peer.accept().await.unwrap();
        assert_eq!(socket.read_u64().await.unwrap(), after);
        socket.write_all(&wire(frames)).await.unwrap();
        socket
    })
    .await
    .unwrap()
}

async fn greet(peer: &TcpListener, generation: Option<u128>, frames: &[Frame<'_>]) -> TcpStream {
    let Some(generation) = generation else {
        return join(peer, 0, frames).await;
    };
    timeout(WAIT, async {
        let (mut socket, _) = peer.accept().await.unwrap();
        assert_eq!(socket.read_u64().await.unwrap(), u64::MAX);
        assert_eq!(socket.read_u8().await.unwrap(), 1);
        let mut reply = vec![b'R'];
        reply.extend(generation.to_be_bytes());
        reply.extend(wire(frames));
        socket.write_all(&reply).await.unwrap();
        socket
    })
    .await
    .unwrap()
}

async fn offer(peer: &TcpListener, generation: u128, head: u64, count: u32) -> TcpStream {
    timeout(WAIT, async {
        let (mut socket, _) = peer.accept().await.unwrap();
        assert_eq!(socket.read_u64().await.unwrap(), u64::MAX);
        assert_eq!(socket.read_u8().await.unwrap(), 2);
        assert_eq!(socket.read_u128().await.unwrap(), generation);
        assert_eq!(socket.read_u64().await.unwrap(), head);
        assert_eq!(socket.read_u32().await.unwrap(), count);
        socket
    })
    .await
    .unwrap()
}

async fn wait_for(state: &Subscription, phase: Phase, head: Option<u64>) {
    timeout(WAIT, async {
        loop {
            let status = state.status();
            if status.phase == phase && status.head == head {
                return;
            }
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("last status {:?}", state.status()));
}

#[tokio::test]
async fn validation_precedes_connect() {
    let peer = listener().await;
    for builder in [
        client(&peer).batch_bytes(63),
        client(&peer).frame_bytes(HEADER - 1),
        client(&peer).batch_bytes(usize::MAX),
        client(&peer).slots(usize::MAX),
        client(&peer).connect_timeout(Duration::ZERO),
        client(&peer).publish_timeout(Duration::MAX),
        client(&peer).join_timeout(Duration::ZERO),
        client(&peer).subscribe_addr("invalid"),
    ] {
        assert!(matches!(builder.build(), Err(Error::Config(_))));
    }
    let client = client(&peer).build().unwrap();
    for config in [
        Replica {
            discovery_timeout: Duration::ZERO,
            ..Replica::default()
        },
        Replica {
            transfer_timeout: Duration::MAX,
            ..Replica::default()
        },
    ] {
        assert!(matches!(
            client.subscribe_with_replica(config).await,
            Err(Error::Config(_))
        ));
    }
    assert!(
        timeout(Duration::from_millis(20), peer.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn batch_limits_mixed_replies_and_unknown_suffix() {
    for suffix in [vec![0, 1], vec![0, 1, 42]] {
        let peer = listener().await;
        let mut writer = client(&peer)
            .frame_bytes(HEADER + 1)
            .batch_bytes(3 * HEADER + 2)
            .build()
            .unwrap()
            .publisher()
            .await
            .unwrap();
        let (mut s, _) = peer.accept().await.unwrap();
        let mut batch = writer.batch();
        batch.put(b"", b"v").unwrap();
        assert!(batch.put(b"a", b"v").is_err());
        batch.put_until(b"k", b"", 3).unwrap();
        batch.delete(b"").unwrap();
        assert!(batch.delete(b"").is_err());
        let expected = wire(&[
            put(0, b"", b"v"),
            Frame::Put(Entry {
                seq: 0,
                key: b"k",
                value: b"",
                expires_at: 3,
            }),
            Frame::Delete { seq: 0, key: b"" },
        ]);
        let (result, ()) = tokio::join!(batch.send(), async {
            let mut buf = vec![0; expected.len()];
            s.read_exact(&mut buf).await.unwrap();
            assert_eq!(buf, expected);
            s.write_all(&suffix).await.unwrap();
            s.shutdown().await.unwrap();
        });
        let Error::Interrupted {
            confirmed,
            unknown,
            source,
        } = result.unwrap_err()
        else {
            panic!()
        };
        assert_eq!(confirmed, [Ack::Accepted, Ack::Rejected]);
        assert_eq!(unknown, 1);
        if suffix.len() == 3 {
            assert!(matches!(*source, Error::Protocol(WireError::InvalidHeader)));
        } else {
            assert!(matches!(*source, Error::Disconnected));
        }
        assert!(matches!(writer.delete(b"").await, Err(Error::Closed)));
        assert_eq!(s.read(&mut [0]).await.unwrap(), 0);
    }
}

#[tokio::test]
async fn interrupted_publication_and_cancelled_join_drop_sockets() {
    let peer = listener().await;
    let client = client(&peer).build().unwrap();
    let mut writer = client.publisher().await.unwrap();
    let (mut s, _) = peer.accept().await.unwrap();
    let mut command = [0; HEADER];
    tokio::select! {
        r = writer.delete(b"") => panic!("{r:?}"),
        r = s.read_exact(&mut command) => { r.unwrap(); }
    }
    assert!(matches!(writer.delete(b"").await, Err(Error::Closed)));
    assert_eq!(timeout(WAIT, s.read(&mut [0])).await.unwrap().unwrap(), 0);
    let mut s = tokio::select! {
        _ = client.subscribe() => panic!("missing Ready"),
        s = join(&peer, 0, &[]) => s,
    };
    assert_eq!(timeout(WAIT, s.read(&mut [0])).await.unwrap().unwrap(), 0);
}

#[tokio::test]
async fn both_apis_preserve_partial_frames_coalesced_suffixes_and_legal_gaps() {
    let peer = listener().await;
    let client = client(&peer).build().unwrap();
    let frames = [
        put(3, b"", b""),
        Frame::Ready { head: 4 },
        put(7, b"k", b"new"),
        Frame::Delete { seq: 9, key: b"" },
    ];
    let data = wire(&frames);
    let mut raw = client.stream().await.unwrap();
    let mut s = join(&peer, 0, &[]).await;
    for byte in &data[..HEADER - 1] {
        s.write_u8(*byte).await.unwrap();
        assert!(timeout(Duration::from_millis(1), raw.next()).await.is_err());
    }
    s.write_all(&data[HEADER - 1..]).await.unwrap();
    drop(s);
    let first = raw.next().await.unwrap().unwrap();
    sleep(Duration::from_millis(10)).await;
    assert_eq!(raw.next().await.unwrap().unwrap(), Event::Ready { head: 4 });
    assert_eq!(
        raw.next().await.unwrap().unwrap(),
        Event::Put {
            seq: 7,
            key: b"k".to_vec(),
            value: b"new".to_vec(),
            expires_at: u64::MAX
        }
    );
    assert_eq!(
        raw.next().await.unwrap().unwrap(),
        Event::Delete {
            seq: 9,
            key: vec![]
        }
    );
    assert_eq!(
        first,
        Event::Put {
            seq: 3,
            key: vec![],
            value: vec![],
            expires_at: u64::MAX
        }
    );
    assert!(matches!(raw.next().await, Some(Err(Error::Disconnected))));
    assert!(raw.next().await.is_none());
    let (state, _s) = tokio::join!(client.subscribe(), async {
        let mut s = join(&peer, 0, &[]).await;
        for chunk in data.chunks(7) {
            s.write_all(chunk).await.unwrap();
            tokio::task::yield_now().await;
        }
        s
    });
    let state = state.unwrap();
    wait_for(&state, Phase::Live, Some(9)).await;
    assert_eq!(state.get(b"").unwrap(), None);
    assert_eq!(state.get(b"k").unwrap().unwrap(), b"new");
    state.close().await.unwrap();
}

#[tokio::test]
async fn both_apis_reject_bad_frames_order_and_incomplete_snapshots() {
    let peer = listener().await;
    let client = client(&peer).build().unwrap();
    let mut oversized = wire(&[put(1, b"", &[0; 40])]);
    oversized.truncate(HEADER); // reject from the header alone
    for (bytes, expected) in [
        (vec![42; HEADER], "invalid"),
        (oversized, "large"),
        (vec![], "eof"),
        (vec![1, 0, 0], "truncated"),
        (wire(&[put(1, b"a", b""), put(1, b"k", b"")]), "order"),
        (wire(&[put(4, b"", b""), Frame::Ready { head: 3 }]), "order"),
    ] {
        for managed in [true, false] {
            let (err, ()) = tokio::join!(
                async {
                    if managed {
                        client.subscribe().await.err().unwrap()
                    } else {
                        let mut raw = client.stream().await.unwrap();
                        let err = loop {
                            if let Err(e) = raw.next().await.unwrap() {
                                break e;
                            }
                        };
                        assert!(raw.next().await.is_none());
                        err
                    }
                },
                async {
                    let mut s = join(&peer, 0, &[]).await;
                    s.write_all(&bytes).await.unwrap();
                    if expected == "large" {
                        assert_eq!(timeout(WAIT, s.read(&mut [0])).await.unwrap().unwrap(), 0);
                    }
                }
            );
            match expected {
                "invalid" => assert!(matches!(err, Error::Protocol(WireError::InvalidHeader))),
                "order" => assert!(matches!(err, Error::Protocol(WireError::OutOfOrder))),
                "large" => assert!(matches!(err, Error::Protocol(WireError::TooLarge))),
                "truncated" => {
                    assert!(matches!(err, Error::Io(e) if e.kind()==io::ErrorKind::UnexpectedEof))
                }
                _ => assert!(matches!(err, Error::Disconnected)),
            }
        }
    }
}

#[tokio::test]
async fn failed_growth_preserves_the_visible_value_and_head() {
    let peer = listener().await;
    for (frame, expected) in [
        (put(2, b"k", b"larger"), StorageError::BytesFull),
        (put(2, b"x", b""), StorageError::KeysFull),
    ] {
        let client = client(&peer).slots(1).live_bytes(2).build().unwrap();
        let init = [put(1, b"k", b"v"), Frame::Ready { head: 1 }];
        let (state, mut s) = tokio::join!(client.subscribe(), join(&peer, 0, &init));
        let state = state.unwrap();
        s.write_all(&wire(&[frame])).await.unwrap();
        wait_for(&state, Phase::Terminal, Some(1)).await;
        let old = state.read(b"k").unwrap();
        assert_eq!(old.value.unwrap(), b"v");
        assert!(old.status.is_stale());
        assert!(matches!(old.status.cause.as_deref(), Some(Error::Storage(e)) if *e == expected));
        assert_eq!(s.read(&mut [0]).await.unwrap(), 0);
    }
}

#[tokio::test]
async fn rejoin_hides_partial_replay_then_rebuilds_without_ghosts() {
    fn send_sync<T: Send + Sync>() {}
    send_sync::<Subscription>();
    for same_lifetime in [true, false] {
        let peer = listener().await;
        let mut builder = client(&peer).slots(1);
        if same_lifetime {
            builder = builder.resume_if(|_, _| true);
        }
        let client = builder.build().unwrap();
        let init = [put(1, b"old", b"v"), Frame::Ready { head: 2 }];
        let (state, s) = tokio::join!(client.subscribe(), join(&peer, 0, &init));
        let state = state.unwrap();
        let held = state.get(b"old").unwrap();
        drop(s);
        if same_lifetime {
            let mut s = join(&peer, 2, &[put(3, b"old", b"new")]).await;
            wait_for(&state, Phase::Loading, None).await;
            assert!(matches!(state.get(b"old"), Err(Error::Unavailable)));
            s.write_all(&wire(&[Frame::Ready { head: 3 }]))
                .await
                .unwrap();
            wait_for(&state, Phase::Live, Some(3)).await;
            assert_eq!(state.get(b"old").unwrap().unwrap(), b"new");
            drop(s);
            // Disconnect after one removal but before Ready. No second resume.
            drop(
                join(
                    &peer,
                    3,
                    &[Frame::Delete {
                        seq: 4,
                        key: b"old",
                    }],
                )
                .await,
            );
        }
        let mut fresh = join(&peer, 0, &[put(8, b"other", b"ok")]).await;
        wait_for(&state, Phase::Loading, None).await;
        assert!(matches!(state.get(b"other"), Err(Error::Unavailable)));
        fresh
            .write_all(&wire(&[Frame::Ready { head: 9 }]))
            .await
            .unwrap();
        wait_for(&state, Phase::Live, Some(9)).await;
        assert_eq!(held.unwrap(), b"v");
        assert_eq!(state.get(b"old").unwrap(), None);
        assert_eq!(state.get(b"other").unwrap().unwrap(), b"ok");
        let clone = state.clone();
        let (a, b) = tokio::join!(state.close(), clone.close());
        a.unwrap();
        b.unwrap();
        assert_eq!(fresh.read(&mut [0]).await.unwrap(), 0);
    }
}

#[tokio::test]
async fn head_zero_empty_view_and_last_drop() {
    let peer = listener().await;
    let client = client(&peer)
        .slots(0)
        .live_bytes(0)
        .resume_if(|_, _| panic!("zero checkpoint"))
        .build()
        .unwrap();
    let (state, s) = tokio::join!(
        client.subscribe(),
        join(&peer, 0, &[Frame::Ready { head: 0 }])
    );
    let state = state.unwrap();
    assert_eq!(state.status().head, Some(0));
    assert_eq!(state.get(b"x").unwrap(), None);
    drop(s);
    let mut rejoin = join(&peer, 0, &[]).await;
    let clone = state.clone();
    drop(state);
    wait_for(&clone, Phase::Loading, None).await;
    drop(clone);
    assert_eq!(
        timeout(WAIT, rejoin.read(&mut [0])).await.unwrap().unwrap(),
        0
    );
}

#[tokio::test]
async fn raw_checkpoint_requires_strictly_newer_mutations() {
    let peer = listener().await;
    let client = client(&peer).build().unwrap();
    let mut events = client.stream_from(8).await.unwrap();
    let _s = join(&peer, 8, &[put(8, b"k", b"v")]).await;
    assert!(matches!(
        events.next().await,
        Some(Err(Error::Protocol(WireError::OutOfOrder)))
    ));
    assert!(events.next().await.is_none());

    // The final checkpoint still has a representation distinct from a replica.
    let mut events = client.stream_from(u64::MAX).await.unwrap();
    let mut peer = join(&peer, u64::MAX, &[Frame::Ready { head: u64::MAX }]).await;
    assert_eq!(peer.read_u8().await.unwrap(), 0);
    assert_eq!(
        events.next().await.unwrap().unwrap(),
        Event::Ready { head: u64::MAX }
    );
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_broker_rejection_expiry_and_concurrent_reads() {
    use hermes_core::{Slot, Topic};
    use std::{alloc::System, sync::mpsc};
    let publishers = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let subscribers = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let client = Client::builder()
        .publish_addr(publishers.local_addr().unwrap())
        .subscribe_addr(subscribers.local_addr().unwrap())
        .slots(2)
        .build()
        .unwrap();
    let (stop, running) = mpsc::channel::<()>();
    let broker = std::thread::spawn(move || {
        let mut slots = [Slot::EMPTY; 2];
        let mut ring = vec![0; 65536];
        let mut topic =
            Topic::new(&mut slots, System, 65536, &mut ring, hermes_broker::now()).unwrap();
        hermes_broker::serve(publishers, subscribers, &mut topic, || {
            matches!(running.try_recv(), Err(mpsc::TryRecvError::Empty))
        })
        .unwrap();
    });

    let mut writer = client.publisher().await.unwrap();
    let mut batch = writer.batch();
    batch.put(b"", b"").unwrap();
    batch.put(b"k", b"old").unwrap();
    batch.put(b"extra", b"x").unwrap();
    assert_eq!(
        batch.send().await.unwrap(),
        [Ack::Accepted, Ack::Accepted, Ack::Rejected]
    );
    assert!(matches!(writer.put(b"x", b"").await, Err(Error::Rejected)));
    let state = client.subscribe().await.unwrap();
    assert_eq!(state.status().head, Some(2));
    assert_eq!(state.get(b"").unwrap(), Some(vec![]));
    let held = state.get(b"k").unwrap().unwrap();
    let mut readers = Vec::new();
    for _ in 0..4 {
        let state = state.clone();
        readers.push(tokio::spawn(async move {
            loop {
                let read = state.read(b"k").unwrap();
                let head = read.status.head.unwrap();
                if head > 2 {
                    assert_eq!(read.value.unwrap(), head.to_be_bytes());
                }
                if head == 1002 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        }));
    }
    for start in (3u64..1003).step_by(50) {
        let mut batch = writer.batch();
        for n in start..start + 50 {
            batch.put(b"k", &n.to_be_bytes()).unwrap();
        }
        assert_eq!(batch.send().await.unwrap(), [Ack::Accepted; 50]);
    }
    for reader in readers {
        timeout(WAIT, reader).await.unwrap().unwrap();
    }
    assert_eq!(held, b"old");
    writer
        .put_until(b"k", b"expires", hermes_broker::now() + 2)
        .await
        .unwrap();
    wait_for(&state, Phase::Live, Some(1003)).await;
    assert_eq!(state.get(b"k").unwrap().unwrap(), b"expires");
    sleep(Duration::from_secs(2)).await;
    assert_eq!(state.get(b"k").unwrap(), None);
    assert_eq!(state.status().head, Some(1003));
    writer.delete(b"").await.unwrap();
    wait_for(&state, Phase::Live, Some(1004)).await;
    assert_eq!(state.get(b"").unwrap(), None);
    state.close().await.unwrap();
    drop(stop);
    broker.join().unwrap();
}

#[tokio::test]
async fn replica_requires_a_complete_generation_reply_before_the_snapshot() {
    let peer = listener().await;
    let client = client(&peer).build().unwrap();
    for reply in [vec![b'R'; 16], wire(&[Frame::Ready { head: 1 }])] {
        let (result, ()) = tokio::join!(client.subscribe_with_replica(Replica::default()), async {
            let (mut socket, _) = peer.accept().await.unwrap();
            socket.read_exact(&mut [0; 9]).await.unwrap();
            socket.write_all(&reply).await.unwrap();
        });
        if reply[0] == b'R' {
            assert!(
                matches!(result, Err(Error::Io(e)) if e.kind() == io::ErrorKind::UnexpectedEof)
            );
        } else {
            assert!(matches!(
                result,
                Err(Error::Protocol(WireError::InvalidHeader))
            ));
        }
    }
}

#[tokio::test]
async fn only_eligible_replicas_offer_the_generation_from_the_last_complete_join() {
    let peer = listener().await;
    let client = client(&peer).build().unwrap();
    let mut raw = client.stream().await.unwrap();
    drop(join(&peer, 0, &[Frame::Ready { head: 1 }]).await);
    assert_eq!(raw.next().await.unwrap().unwrap(), Event::Ready { head: 1 });
    assert!(matches!(raw.next().await, Some(Err(Error::Disconnected))));
    assert!(raw.next().await.is_none());
    assert!(
        timeout(Duration::from_millis(15), peer.accept())
            .await
            .is_err()
    );
    for mode in ["ordinary", "gap", "zero", "empty", "unselected", "failed"] {
        let replica = mode != "ordinary";
        let init = [Frame::Ready {
            head: u64::from(mode != "zero"),
        }];
        let (state, mut s) = tokio::join!(
            async {
                if replica {
                    client.subscribe_with_replica(Replica::default()).await
                } else {
                    client.subscribe().await
                }
            },
            greet(&peer, replica.then_some(0x1234), &init)
        );
        let state = state.unwrap();
        if mode == "gap" {
            s.write_all(&wire(&[put(3, b"k", b"v"), put(4, b"b", b"v")]))
                .await
                .unwrap();
            wait_for(&state, Phase::Live, Some(4)).await;
        }
        drop(s);
        if matches!(mode, "empty" | "unselected" | "failed") {
            let mut donor = offer(&peer, 0x1234, 1, 0).await;
            assert_eq!(state.read(b"k").unwrap().status.phase, Phase::Donating);
            assert!(
                timeout(Duration::from_millis(15), donor.read_u8())
                    .await
                    .is_err()
            );
            if mode == "empty" {
                donor.write_u8(1).await.unwrap();
                let mut bytes = Vec::new();
                donor.read_to_end(&mut bytes).await.unwrap();
                assert_eq!(bytes, wire(&init));
            } else if mode == "failed" {
                donor.write_u8(7).await.unwrap();
            }
        }
        let s = greet(
            &peer,
            replica.then_some(0x5678),
            &[Frame::Ready { head: 2 }],
        )
        .await;
        wait_for(&state, Phase::Live, Some(2)).await;
        drop(s);
        if replica {
            drop(offer(&peer, 0x5678, 2, 0).await);
            // A new generation without Ready must never donate a partial map.
            drop(greet(&peer, Some(0x6789), &[put(1, b"partial", b"value")]).await);
        }
        let _s = greet(
            &peer,
            replica.then_some(0x9999),
            &[Frame::Ready { head: 3 }],
        )
        .await;
        wait_for(&state, Phase::Live, Some(3)).await;
        assert_eq!(state.get(b"partial").unwrap(), None);
        assert!(
            timeout(Duration::from_millis(15), peer.accept())
                .await
                .is_err()
        );
        state.close().await.unwrap();
    }
}

#[tokio::test]
async fn close_interrupts_discovery_and_stalled_rejoin() {
    let peer = listener().await;
    let client = client(&peer).build().unwrap();
    let config = Replica {
        discovery_timeout: Duration::from_secs(60),
        ..Replica::default()
    };
    for donate in [true, false] {
        let (state, s) = tokio::join!(
            async {
                if donate {
                    client.subscribe_with_replica(config.clone()).await
                } else {
                    client.subscribe().await
                }
            },
            greet(&peer, donate.then_some(7), &[Frame::Ready { head: 1 }])
        );
        let state = state.unwrap();
        drop(s);
        let mut stalled = if donate {
            offer(&peer, 7, 1, 0).await
        } else {
            join(&peer, 0, &[]).await
        };
        timeout(Duration::from_millis(500), state.close())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stalled.read(&mut [0]).await.unwrap(), 0);
    }
}

#[tokio::test]
async fn timeouts_close_partial_sessions_without_replaying() {
    let peer = listener().await;
    let limit = Duration::from_millis(100);
    let client = client(&peer)
        .join_timeout(limit)
        .publish_timeout(limit)
        .build()
        .unwrap();
    let mut publisher = client.publisher().await.unwrap();
    let (mut socket, _) = peer.accept().await.unwrap();
    let mut batch = publisher.batch();
    batch.delete(b"").unwrap();
    batch.delete(b"").unwrap();
    let (result, ()) = tokio::join!(batch.send(), async {
        socket.read_exact(&mut [0; 2 * HEADER]).await.unwrap();
        socket.write_u8(0).await.unwrap();
    });
    let Err(Error::Interrupted {
        confirmed,
        unknown,
        source,
    }) = result
    else {
        panic!("{result:?}")
    };
    assert_eq!(confirmed, [Ack::Accepted]);
    assert_eq!(unknown, 1);
    assert!(matches!(*source, Error::Timeout(_)));
    assert_eq!(socket.read(&mut [0]).await.unwrap(), 0);
    assert!(matches!(publisher.put(b"", b"").await, Err(Error::Closed)));
    let (result, mut stalled) = tokio::join!(client.subscribe(), join(&peer, 0, &[]));
    assert!(matches!(result, Err(Error::Timeout(_))));
    assert_eq!(stalled.read(&mut [0]).await.unwrap(), 0);
}

#[tokio::test]
async fn live_protocol_error_is_terminal_for_both_receivers() {
    let peer = listener().await;
    let client = client(&peer).build().unwrap();
    for invalid in [
        Frame::Ready { head: 2 },
        put(2, b"a", b"bad"),
        Frame::Delete { seq: 1, key: b"a" },
    ] {
        let frames = [put(1, b"a", b"v"), Frame::Ready { head: 2 }, invalid];
        let mut raw = client.stream().await.unwrap();
        let _socket = join(&peer, 0, &frames).await;
        assert!(raw.next().await.unwrap().is_ok());
        assert!(raw.next().await.unwrap().is_ok());
        assert!(matches!(
            raw.next().await,
            Some(Err(Error::Protocol(WireError::OutOfOrder)))
        ));
        assert!(raw.next().await.is_none());
        let (state, _s) = tokio::join!(client.subscribe(), join(&peer, 0, &frames));
        let state = state.unwrap();
        wait_for(&state, Phase::Terminal, Some(2)).await;
        let old = state.read(b"a").unwrap();
        assert_eq!(old.value.unwrap(), b"v");
        assert!(matches!(
            old.status.cause.as_deref(),
            Some(Error::Protocol(WireError::OutOfOrder))
        ));
    }
}

#[cfg(feature = "zstd")]
#[tokio::test]
async fn compressed_readers_apply_limits_after_decoding_and_reject_mismatches() {
    let peer = listener().await;
    let client = client(&peer).zstd().build().unwrap();
    let mut encoder = hermes_transport::Compression::Zstd.encoder().unwrap();
    let oversized = encoder
        .encode(&wire(&[put(1, b"x", &[3; 2000])]))
        .unwrap()
        .to_vec();
    let plain = wire(&[Frame::Ready { head: 0 }]);
    for (bytes, large) in [(oversized, true), (plain, false)] {
        for managed in [true, false] {
            let (err, _) = tokio::join!(
                async {
                    if managed {
                        client.subscribe().await.err().unwrap()
                    } else {
                        client
                            .stream()
                            .await
                            .unwrap()
                            .next()
                            .await
                            .unwrap()
                            .unwrap_err()
                    }
                },
                async {
                    let mut socket = join(&peer, 0, &[]).await;
                    socket.write_all(&bytes).await.unwrap();
                    socket
                }
            );
            if large {
                assert!(matches!(err, Error::Protocol(WireError::TooLarge)))
            } else {
                assert!(matches!(err,Error::Io(e) if e.kind()==io::ErrorKind::InvalidData))
            }
        }
    }
}

#[tokio::test]
async fn discovery_timeout_unfreezes_and_unselected_donors_rejoin_from_zero() {
    let peer = listener().await;
    let client = client(&peer)
        .resume_if(|_, _| panic!("cannot assume the original lifetime"))
        .build()
        .unwrap();
    let replica = Replica {
        discovery_timeout: Duration::from_millis(150),
        ..Replica::default()
    };
    let (state, s) = tokio::join!(
        client.subscribe_with_replica(replica),
        greet(&peer, Some(1), &[Frame::Ready { head: 1 }])
    );
    let state = state.unwrap();
    drop(s);
    let mut donor = offer(&peer, 1, 1, 0).await;
    assert_eq!(
        timeout(WAIT, donor.read(&mut [0])).await.unwrap().unwrap(),
        0
    );
    let _fresh = greet(&peer, Some(2), &[Frame::Ready { head: 0 }]).await;
    wait_for(&state, Phase::Live, Some(0)).await;
    state.close().await.unwrap();
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test]
async fn same_topic_replays_retained_changes_or_rebuilds_after_lost_removals() {
    use hermes_core::{Slot, Topic};
    use std::{
        alloc::System,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
            mpsc,
        },
    };
    for lost in [false, true] {
        let incoming = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let outgoing = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = outgoing.local_addr().unwrap();
        let attempts = Arc::new(AtomicUsize::new(0));
        let confirmed = attempts.clone();
        let client = Client::builder()
            .slots(1)
            .subscribe_addr(address)
            .resume_if(move |peer, head| {
                assert_eq!(peer, address);
                assert_eq!(head, 1);
                confirmed.fetch_add(1, Ordering::Relaxed);
                true
            })
            .build()
            .unwrap();
        let (restart, rx) = mpsc::channel::<()>();
        let (stop, shutdown) = mpsc::channel::<()>();
        let broker = std::thread::spawn(move || {
            let mut slots = [Slot::EMPTY];
            let mut history = vec![0; if lost { 8 } else { 128 }];
            let mut removed = [0; 5];
            let mut topic = Topic::with_history(
                &mut slots,
                System,
                2,
                &mut history,
                &mut removed,
                hermes_broker::now(),
            )
            .unwrap();
            topic.put(b"k", b"v", u64::MAX).unwrap();
            hermes_broker::serve(incoming, outgoing, &mut topic, || {
                matches!(rx.try_recv(), Err(mpsc::TryRecvError::Empty))
            })
            .unwrap();
            topic.delete(b"k").unwrap();
            topic.put(b"n", b"v", u64::MAX).unwrap();
            assert_eq!(topic.resume(1).is_err(), lost);
            let publishers = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let subscribers = std::net::TcpListener::bind(address).unwrap();
            hermes_broker::serve(publishers, subscribers, &mut topic, || {
                matches!(shutdown.try_recv(), Err(mpsc::TryRecvError::Empty))
            })
            .unwrap();
        });
        let state = client.subscribe().await.unwrap();
        assert_eq!(state.get(b"k").unwrap().unwrap(), b"v");
        drop(restart);
        wait_for(&state, Phase::Live, Some(3)).await;
        assert_eq!(attempts.load(Ordering::Relaxed), 1);
        assert!(state.get(b"k").unwrap().is_none());
        assert_eq!(state.get(b"n").unwrap().unwrap(), b"v");
        state.close().await.unwrap();
        drop(stop);
        broker.join().unwrap();
    }
}

#[test]
fn runtime_shutdown_cannot_leave_a_false_live_status() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let (state, _s) = runtime.block_on(async {
        let peer = listener().await;
        let client = client(&peer).build().unwrap();
        let (state, s) = tokio::join!(
            client.subscribe(),
            join(&peer, 0, &[Frame::Ready { head: 0 }])
        );
        (state.unwrap(), s)
    });
    drop(runtime);
    let status = state.status();
    assert_eq!(status.phase, Phase::Terminal);
    assert!(matches!(status.cause.as_deref(), Some(Error::TaskFailed)));
}

#[tokio::test]
async fn stalled_selected_donor_times_out_and_can_rebuild() {
    let peer = listener().await;
    let client = client(&peer).frame_bytes(65536).slots(256).build().unwrap();
    let replica = Replica {
        transfer_timeout: Duration::from_millis(100),
        ..Replica::default()
    };
    let (state, s) = tokio::join!(client.subscribe_with_replica(replica), async {
        let mut s = greet(&peer, Some(7), &[]).await;
        let data = vec![0; 60000];
        for i in 0..256u64 {
            s.write_all(&wire(&[put(i + 1, &i.to_be_bytes(), &data)]))
                .await
                .unwrap();
        }
        s.write_all(&wire(&[Frame::Ready { head: 256 }]))
            .await
            .unwrap();
        s
    });
    let state = state.unwrap();
    drop(s);
    let mut stalled = offer(&peer, 7, 256, 256).await;
    stalled.write_u8(1).await.unwrap();
    // Never consume the transfer. Rejoining must not depend on the receiver.
    let mut new = greet(&peer, Some(8), &[]).await;
    let status = state.status();
    assert!(matches!(status.cause.as_deref(), Some(Error::Timeout(_))));
    new.write_all(&wire(&[Frame::Ready { head: 0 }]))
        .await
        .unwrap();
    wait_for(&state, Phase::Live, Some(0)).await;
    assert!(state.get(&0u64.to_be_bytes()).unwrap().is_none());
    state.close().await.unwrap();
}
