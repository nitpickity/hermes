//! Run with cargo test -p hermes-broker --test resurrection -- --nocapture
#[path = "../../hermes-core/examples/support/mod.rs"]
mod support;

use hermes_broker::offer_recovery;
use hermes_core::{
    Slot,
    client::{Batch, Join, Subscriber, offer_prefix},
};
use std::{
    alloc::System,
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpStream},
    process::{Child, ChildStderr, Command, Stdio},
    time::Duration,
};
use support::{Reader, publish};

struct Broker(Child, BufReader<ChildStderr>);

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Broker {
    fn start(args: &[&str]) -> Self {
        Self::launch(env!("CARGO_BIN_EXE_hermes-broker"), args)
    }

    fn launch(executable: &str, args: &[&str]) -> Self {
        let mut child = Command::new(executable)
            .args([
                "--publish",
                "127.0.0.1:0",
                "--subscribe",
                "127.0.0.1:0",
                "--slots",
                "8",
                "--subscribers",
                "4",
            ])
            .args(args)
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let stderr = BufReader::new(child.stderr.take().unwrap());
        Self(child, stderr)
    }

    fn line(&mut self) -> String {
        let mut line = String::new();
        assert_ne!(self.1.read_line(&mut line).unwrap(), 0);
        line.trim().to_owned()
    }

    fn addresses(&mut self) -> (SocketAddr, SocketAddr, String) {
        let line = self.line();
        let parts: Vec<_> = line.split_whitespace().collect();
        assert_eq!(parts[0], "publish", "{line}");
        let generation = self.line().strip_prefix("generation ").unwrap().to_owned();
        (
            parts[1].parse().unwrap(),
            parts[3].parse().unwrap(),
            generation,
        )
    }
}

fn connect(addr: SocketAddr) -> TcpStream {
    let socket = TcpStream::connect_timeout(&addr, Duration::from_secs(3)).unwrap();
    let timeout = Some(Duration::from_secs(5));
    socket.set_read_timeout(timeout).unwrap();
    socket.set_write_timeout(timeout).unwrap();
    socket
}

fn volunteer(addr: SocketAddr) -> (TcpStream, u128) {
    let mut socket = connect(addr);
    socket.write_all(Join::Replica.encode(&mut [0; 9])).unwrap();
    let mut tag = [0];
    socket.read_exact(&mut tag).unwrap();
    assert_eq!(tag, [b'R']);
    let mut generation = [0; 16];
    socket.read_exact(&mut generation).unwrap();
    (socket, u128::from_be_bytes(generation))
}

fn snapshot(mut reader: Reader, sub: &mut Subscriber<'_, System>) -> Reader {
    while !sub.is_live() {
        reader.read(sub).unwrap();
    }
    reader
}

#[test]
fn the_more_people_remember_me_the_harder_i_am_to_kill() {
    let mut old = Broker::start(&[]);
    let (publish_addr, subscribe, gen_id) = old.addresses();
    let mut writer = connect(publish_addr);
    let mut bytes = [0; 256];
    let mut batch = Batch::new(&mut bytes);
    batch.put(b"song", b"old", u64::MAX).unwrap();
    batch.put(b"gone", b"soon", u64::MAX).unwrap();
    publish(&mut writer, batch).unwrap();
    let mut a = [Slot::EMPTY; 8];
    let mut b = [Slot::EMPTY; 8];
    let mut alice = Subscriber::new(&mut a, System, 256, 0).unwrap();
    let mut bob = Subscriber::new(&mut b, System, 256, 0).unwrap();
    let (a, alice_id) = volunteer(subscribe);
    drop(snapshot(Reader::new(a), &mut alice));
    alice.disconnect();
    let (b, generation) = volunteer(subscribe);
    assert_eq!(alice_id, generation);
    assert_eq!(format!("{generation:032x}"), gen_id);
    let mut reader = snapshot(Reader::new(b), &mut bob);
    let mut batch = Batch::new(&mut bytes);
    batch.put(b"song", b"still singing", u64::MAX).unwrap();
    batch.delete(b"gone").unwrap();
    publish(&mut writer, batch).unwrap();
    while bob.head() != Some(4) {
        reader.read(&mut bob).unwrap();
    }
    old.0.kill().unwrap();
    assert!(!old.0.wait().unwrap().success());
    assert!(reader.read(&mut bob).is_err());
    println!("Broker killed. Alice remembers sequence 2. Bob remembers 4.");

    let mut new = Broker::start(&[
        "--subscribe",
        &subscribe.to_string(),
        "--recover",
        &gen_id,
        "--discovery-ms",
        "500",
        "--transfer-ms",
        "2000",
    ]);
    assert_eq!(
        new.line(),
        format!("recovering {subscribe} generation {gen_id}")
    );
    // Regular reconnects cannot occupy the bounded donor slots for the full window.
    rejects_request(subscribe, Join::After(0).encode(&mut [0; 9]));
    rejects_request(subscribe, Join::Replica.encode(&mut [0; 9]));
    // A donor from another lifetime and a truncated newer offer must not win.
    rejects_request(subscribe, &offer_prefix(generation ^ 1));
    let mut broken = connect(subscribe);
    broken.write_all(&offer_prefix(generation)).unwrap();
    broken.write_all(&5u64.to_be_bytes()).unwrap();
    broken.write_all(&1u32.to_be_bytes()).unwrap();
    // Complete one put but disconnect before Ready.
    let mut frame = [0; 128];
    let mut batch = Batch::new(&mut frame);
    batch.put(b"partial", b"never visible", u64::MAX).unwrap();
    let n = batch.finish().0.len();
    frame[1..9].copy_from_slice(&1u64.to_be_bytes());
    broken.write_all(&frame[..n]).unwrap();
    broken.shutdown(std::net::Shutdown::Write).unwrap();
    std::thread::scope(|scope| {
        let older = scope.spawn(move || {
            offer_recovery(connect(subscribe), alice_id, &alice.recovery().unwrap())
        });
        offer_recovery(connect(subscribe), generation, &bob.recovery().unwrap()).unwrap();
        assert!(older.join().unwrap().is_err());
    });
    assert!(
        new.line()
            .starts_with("discarded incomplete recovery at head 5")
    );
    assert_eq!(new.line(), "restored 1 keys from head 4");
    let (publish_addr, subscribe, new_id) = new.addresses();
    assert_ne!(new_id, gen_id);
    let mut c = [Slot::EMPTY; 8];
    let mut carol = Subscriber::new(&mut c, System, 256, 0).unwrap();
    let mut reader = snapshot(Reader::start(connect(subscribe), 0).unwrap(), &mut carol);
    drop(broken);
    assert_eq!(carol.head(), Some(1));
    assert_eq!(carol.get(b"partial"), None);
    assert_eq!(carol.get(b"song"), Some(&b"still singing"[..]));
    assert_eq!(carol.get(b"gone"), None);
    let mut batch = Batch::new(&mut bytes);
    batch.put(b"live", b"yes", u64::MAX).unwrap();
    publish(&mut connect(publish_addr), batch).unwrap();
    while carol.head() != Some(2) {
        reader.read(&mut carol).unwrap();
    }
    assert_eq!(carol.get(b"live"), Some(&b"yes"[..]));
    println!("Bob restored the broker. Carol received the snapshot and a new live write.");
}

#[test]
fn first_start_serves_an_empty_topic_without_any_donors() {
    let mut broker = Broker::start(&["--budget", "1"]);
    let (publish_addr, subscribe, id) = broker.addresses();
    // A one-byte write budget splits both the greeting and Ready.
    let (mut replica, generation) = volunteer(subscribe);
    assert_eq!(format!("{generation:032x}"), id);
    let mut ready = [0; hermes_core::HEADER];
    replica.read_exact(&mut ready).unwrap();
    assert_eq!(
        hermes_core::Frame::decode(&ready).unwrap(),
        Some((hermes_core::Frame::Ready { head: 0 }, &[][..]))
    );
    let mut slots = [Slot::EMPTY; 8];
    let mut sub = Subscriber::new(&mut slots, System, 256, 0).unwrap();
    let mut reader = snapshot(Reader::start(connect(subscribe), 0).unwrap(), &mut sub);
    assert_eq!(sub.head(), Some(0));
    // A live broker must never select a donor, even on an empty topic.
    rejects_request(subscribe, &offer_prefix(generation));
    let mut bytes = [0; 128];
    let mut batch = Batch::new(&mut bytes);
    batch.put(b"first", b"value", u64::MAX).unwrap();
    publish(&mut connect(publish_addr), batch).unwrap();
    while sub.head() != Some(1) {
        reader.read(&mut sub).unwrap();
    }
    assert_eq!(sub.get(b"first"), Some(&b"value"[..]));
}

#[test]
fn no_donor_never_starts_an_empty_broker() {
    let mut broker = Broker::start(&["--recover", "a", "--discovery-ms", "20"]);
    assert!(broker.line().starts_with("recovering "));
    assert!(broker.line().contains("refusing to start empty"));
    assert!(!broker.0.wait().unwrap().success());
}

use hermes_client::{Client, Event, Phase, Replica};
use tokio::time::{sleep, timeout};
use tokio_stream::StreamExt;

// One certificate and one policy for both listeners. Each test process
// owns its temporary files and both broker children.
#[cfg(feature = "tls")]
struct Certificates(std::path::PathBuf);

#[cfg(feature = "tls")]
impl Certificates {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("hermes-tls-{}", std::process::id()));
        std::fs::create_dir(&path).unwrap();
        let pair = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
        std::fs::write(path.join("cert"), pair.cert.pem()).unwrap();
        std::fs::write(path.join("key"), pair.signing_key.serialize_pem()).unwrap();
        Self(path)
    }
}

#[cfg(feature = "tls")]
impl Drop for Certificates {
    fn drop(&mut self) {
        for name in ["key", "cert"] {
            let _ = std::fs::remove_file(self.0.join(name));
        }
        let _ = std::fs::remove_dir(&self.0);
    }
}

#[cfg(feature = "tls")]
#[test]
fn tls_configuration_fails_before_listening() {
    let mut missing = Broker::start(&["--tls-cert", "only-cert"]);
    assert!(missing.line().contains("TLS requires both"));
    assert!(!missing.0.wait().unwrap().success());

    let identity = || rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    let chain = identity().cert.pem();
    let unrelated = identity().signing_key.serialize_pem();
    assert!(
        hermes_broker::Transport::default()
            .tls(chain.as_bytes(), unrelated.as_bytes())
            .is_err()
    );
    assert!(Client::builder().tls("localhost", b"").is_err());
    assert!(Client::builder().tls("bad name", chain.as_bytes()).is_err());
}

fn rejects_request(addr: SocketAddr, bytes: &[u8]) {
    let mut socket = connect(addr);
    socket.write_all(bytes).unwrap();
    let result = socket.read(&mut [0]);
    assert!(
        matches!(result, Ok(0))
            || matches!(result, Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn public_client_restores_and_rejoins_across_transport_modes() {
    for tls in [false, true] {
        if tls && !cfg!(feature = "tls") {
            continue;
        }
        for zstd in [false, true] {
            if zstd && !cfg!(feature = "zstd") {
                continue;
            }
            eprintln!("restore with TLS={tls} zstd={zstd}");
            timeout(Duration::from_secs(12), restore_client(tls, zstd))
                .await
                .unwrap();
        }
    }
}

async fn restore_client(tls: bool, zstd: bool) {
    let mut flags = vec!["--io-workers", "2", "--io-queue", "1", "--budget", "4096"];
    let builder = Client::builder()
        .slots(8)
        .connect_timeout(Duration::from_secs(2));
    #[cfg(feature = "tls")]
    let files = Certificates::new();
    #[cfg(feature = "tls")]
    let (cert, key) = (files.0.join("cert"), files.0.join("key"));
    #[cfg(feature = "tls")]
    let builder = if tls {
        flags.extend([
            "--tls-cert",
            cert.to_str().unwrap(),
            "--tls-key",
            key.to_str().unwrap(),
        ]);
        builder
            .tls("localhost", &std::fs::read(&cert).unwrap())
            .unwrap()
    } else {
        builder
    };
    #[cfg(feature = "zstd")]
    let builder = if zstd {
        flags.push("--zstd");
        builder.zstd()
    } else {
        builder
    };
    let mut old = Broker::start(&flags);
    let (publish_addr, subscribe_addr, id) = old.addresses();
    let generation = u128::from_str_radix(&id, 16).unwrap();
    let client = builder
        .publish_addr(publish_addr)
        .subscribe_addr(subscribe_addr)
        .build()
        .unwrap();
    if tls {
        // Each request would succeed if that listener accidentally fell back.
        let mut bytes = [0; 64];
        let mut batch = Batch::new(&mut bytes);
        batch.put(b"plaintext", b"no", u64::MAX).unwrap();
        let data = batch.finish().0;
        #[cfg(feature = "zstd")]
        let mut encoder = hermes_transport::Compression::Zstd.encoder().unwrap();
        #[cfg(feature = "zstd")]
        let data = if zstd {
            encoder.encode(data).unwrap()
        } else {
            data
        };
        rejects_request(publish_addr, data);
        rejects_request(subscribe_addr, &[0; 8]);
        #[cfg(feature = "tls")]
        {
            for name in ["localhost", "different.invalid"] {
                let fresh =
                    rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
                let roots = if name == "localhost" {
                    fresh.cert.pem().into_bytes()
                } else {
                    std::fs::read(&cert).unwrap()
                };
                let wrong = Client::builder()
                    .publish_addr(publish_addr)
                    .subscribe_addr(subscribe_addr)
                    .tls(name, &roots)
                    .unwrap()
                    .build()
                    .unwrap();
                assert!(wrong.publisher().await.is_err());
                assert!(wrong.stream().await.is_err());
            }
        }
    }
    if zstd && !tls {
        rejects_request(publish_addr, b"not a zstd stream");
        #[cfg(feature = "zstd")]
        {
            // The declared value exceeds --frame after decompression. No body follows.
            let mut header = [0; hermes_core::HEADER];
            header[0] = 1;
            header[21..].copy_from_slice(&65536u32.to_be_bytes());
            let mut encoder = hermes_transport::Compression::Zstd.encoder().unwrap();
            rejects_request(publish_addr, encoder.encode(&header).unwrap());
        }
        assert!(
            Client::new(publish_addr, subscribe_addr)
                .publisher()
                .await
                .unwrap()
                .put(b"x", b"")
                .await
                .is_err()
        );
    }
    let mut writer = client.publisher().await.unwrap();
    let mut batch = writer.batch();
    // At the decoded limit, an incompressible frame also exercises encoded
    // expansion, multiple TLS records and turns smaller than the frame.
    let mut value = vec![0; hermes_broker::MAX_FRAME - hermes_core::HEADER - b"song".len()];
    std::fs::File::open("/dev/urandom")
        .unwrap()
        .read_exact(&mut value)
        .unwrap();
    batch.put(b"song", &value).unwrap();
    batch.put(b"gone", b"").unwrap();
    assert_eq!(
        batch.send().await.unwrap(),
        [hermes_client::Ack::Accepted; 2]
    );
    let state = client
        .subscribe_with_replica(Replica::default())
        .await
        .unwrap();
    assert_eq!(state.status().head, Some(2));
    assert_eq!(state.get(b"gone").unwrap(), Some(vec![]));
    let mut raw = client.stream().await.unwrap();
    assert!(matches!(
        raw.next().await,
        Some(Ok(Event::Put { seq: 1, .. }))
    ));
    assert!(matches!(
        raw.next().await,
        Some(Ok(Event::Put { seq: 2, .. }))
    ));
    assert_eq!(raw.next().await.unwrap().unwrap(), Event::Ready { head: 2 });
    // A nonzero checkpoint takes the individual catch-up path instead of
    // the cached snapshot, with the same connection policy.
    let mut resumed = client.stream_from(1).await.unwrap();
    assert_eq!(
        resumed.next().await.unwrap().unwrap(),
        Event::Put {
            seq: 2,
            key: b"gone".to_vec(),
            value: vec![],
            expires_at: u64::MAX,
        }
    );
    assert_eq!(
        resumed.next().await.unwrap().unwrap(),
        Event::Ready { head: 2 }
    );
    drop(resumed);
    // A lone delete must finish its own compression frame.
    writer.delete(b"gone").await.unwrap();
    assert!(matches!(
        raw.next().await,
        Some(Ok(Event::Delete { seq: 3, .. }))
    ));
    while state.status().head != Some(3) {
        sleep(Duration::from_millis(2)).await;
    }
    old.0.kill().unwrap();
    old.0.wait().unwrap();
    let publish = publish_addr.to_string();
    let subscribe = subscribe_addr.to_string();
    let replacement = |generation: &str| {
        let mut args = flags.clone();
        args.extend([
            "--publish",
            &publish,
            "--subscribe",
            &subscribe,
            "--recover",
            generation,
            "--discovery-ms",
            "500",
            "--transfer-ms",
            "2000",
        ]);
        let mut broker = Broker::start(&args);
        assert_eq!(
            broker.line(),
            format!("recovering {subscribe_addr} generation {generation}")
        );
        broker
    };
    let mut new = replacement(&id);
    if tls {
        let mut offer = [0; 37];
        offer[..25].copy_from_slice(&offer_prefix(generation));
        offer[25..33].copy_from_slice(&99u64.to_be_bytes());
        rejects_request(subscribe_addr, &offer);
    }
    assert_eq!(new.line(), "restored 1 keys from head 3");
    let (_, _, next_id) = new.addresses();
    assert_ne!(next_id, id);
    loop {
        let status = state.status();
        if status.phase == Phase::Live && status.head == Some(1) {
            break;
        }
        sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(state.get(b"song").unwrap().unwrap(), value);
    assert_eq!(state.get(b"gone").unwrap(), None);
    client
        .publisher()
        .await
        .unwrap()
        .put(b"live", &value)
        .await
        .unwrap();
    while state.get(b"live").unwrap().is_none() {
        sleep(Duration::from_millis(1)).await;
    }
    assert_eq!(state.get(b"live").unwrap().unwrap(), value);
    // The same handle must have learned the replacement's generation.
    new.0.kill().unwrap();
    new.0.wait().unwrap();
    let mut third = replacement(&next_id);
    assert_eq!(third.line(), "restored 2 keys from head 2");
    assert_ne!(third.addresses().2, next_id);
    let fresh = client.subscribe().await.unwrap();
    assert_eq!(fresh.get(b"live").unwrap().unwrap(), value);
    assert_eq!(fresh.get(b"song").unwrap().unwrap(), value);
    fresh.close().await.unwrap();
    state.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reads_and_expiry_continue_while_the_selected_transfer_is_blocked() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut old = Broker::start(&["--slots", "300"]);
    let (publish, subscribe, id) = old.addresses();
    // Proxy a single subscription address across both broker lifetimes.
    let proxy = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = Client::builder()
        .publish_addr(publish)
        .subscribe_addr(proxy.local_addr().unwrap())
        .slots(300)
        .build()
        .unwrap();
    let mut writer = client.publisher().await.unwrap();
    let value = vec![42; 60_000];
    for key in 0..256u32 {
        writer.put(&key.to_be_bytes(), &value).await.unwrap();
    }
    let deadline = hermes_broker::now() + 3;
    writer
        .put_until(b"temporary", b"expires", deadline)
        .await
        .unwrap();
    let forward = tokio::spawn(async move {
        let (mut front, _) = proxy.accept().await.unwrap();
        let mut back = tokio::net::TcpStream::connect(subscribe).await.unwrap();
        // The broker is killed, so the proxy can see either an EOF or a reset.
        let _ = tokio::io::copy_bidirectional(&mut front, &mut back).await;
        proxy
    });
    let state = client
        .subscribe_with_replica(Replica::default())
        .await
        .unwrap();
    assert_eq!(state.status().head, Some(257));
    old.0.kill().unwrap();
    old.0.wait().unwrap();
    let proxy = forward.await.unwrap();
    let mut new = Broker::start(&[
        "--slots",
        "300",
        "--recover",
        &id,
        "--discovery-ms",
        "500",
        "--transfer-ms",
        "10000",
    ]);
    let line = new.line();
    let (mut donor, _) = timeout(Duration::from_secs(3), proxy.accept())
        .await
        .unwrap()
        .unwrap();
    let mut receiver = tokio::net::TcpStream::connect(line.split_whitespace().nth(1).unwrap())
        .await
        .unwrap();
    let mut offer = [0; 37];
    donor.read_exact(&mut offer).await.unwrap();
    assert_eq!(&offer[33..], &257u32.to_be_bytes());
    receiver.write_all(&offer).await.unwrap();
    assert_eq!(receiver.read_u8().await.unwrap(), 1);
    donor.write_u8(1).await.unwrap();
    // Stall the transfer until the sender fills its socket buffers and the key expires.
    for expired in [false, true] {
        if expired {
            while hermes_broker::now() < deadline {
                sleep(Duration::from_millis(20)).await;
            }
        } else {
            sleep(Duration::from_millis(100)).await;
        }
        let clone = state.clone();
        let read = timeout(
            Duration::from_millis(500),
            tokio::task::spawn_blocking(move || {
                assert_eq!(
                    clone.get(&0u32.to_be_bytes()).unwrap().unwrap().len(),
                    60_000
                );
                clone.read(b"temporary").unwrap()
            }),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(read.status.phase, Phase::Donating);
        assert_eq!(read.status.head, Some(257));
        assert_eq!(read.value.is_none(), expired);
    }
    let transferred = timeout(
        Duration::from_secs(8),
        tokio::io::copy(&mut donor, &mut receiver),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(transferred, 256 * (25 + 4 + 60_000) + 25 + 9 + 7 + 25);
    receiver.shutdown().await.unwrap();
    assert_eq!(new.line(), "restored 256 keys from head 257");
    let (publish, subscribe, _) = new.addresses();
    let fresh = Client::new(publish, subscribe).subscribe().await.unwrap();
    assert_eq!(fresh.get(b"temporary").unwrap(), None);
    assert_eq!(fresh.get(&255u32.to_be_bytes()).unwrap().unwrap(), value);
    state.close().await.unwrap();
    fresh.close().await.unwrap();
}

#[cfg(all(target_os = "linux", feature = "tls", feature = "zstd"))]
#[path = "resurrection/transport.rs"]
mod transport;
