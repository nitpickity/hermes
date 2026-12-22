//! Run with cargo test -p hermes-broker --test resurrection -- --nocapture
#[path = "../../hermes-core/examples/support/mod.rs"]
mod support;

use hermes_broker::offer_recovery;
use hermes_core::{
    Slot,
    client::{Batch, Subscriber},
};
use std::{
    alloc::System,
    io::{BufRead, BufReader, Write},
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
        let mut child = Command::new(env!("CARGO_BIN_EXE_hermes-broker"))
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

fn snapshot(addr: SocketAddr, sub: &mut Subscriber<'_, System>) -> Reader {
    let mut reader = Reader::start(connect(addr), 0).unwrap();
    while !sub.is_live() {
        reader.read(sub).unwrap();
    }
    reader
}

#[test]
fn the_more_people_remember_me_the_harder_i_am_to_kill() {
    let mut old = Broker::start(&[]);
    let (publish_addr, subscribe, gen_id) = old.addresses();
    let generation = u128::from_str_radix(&gen_id, 16).unwrap();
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
    drop(snapshot(subscribe, &mut alice));
    alice.disconnect();
    let mut reader = snapshot(subscribe, &mut bob);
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
        "--recover",
        &gen_id,
        "--discovery-ms",
        "500",
        "--transfer-ms",
        "2000",
    ]);
    let addr = new
        .line()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    // A donor from another lifetime and a truncated newer offer must not win.
    let mut broken = None;
    for (id, head) in [(generation ^ 1, 99u64), (generation, 5)] {
        let mut peer = connect(addr);
        peer.write_all(b"HMR1").unwrap();
        peer.write_all(&id.to_be_bytes()).unwrap();
        peer.write_all(&head.to_be_bytes()).unwrap();
        peer.write_all(&1u32.to_be_bytes()).unwrap();
        if id == generation {
            // Complete one put but disconnect before Ready.
            let mut frame = [0; 128];
            let mut batch = Batch::new(&mut frame);
            batch.put(b"partial", b"never visible", u64::MAX).unwrap();
            let n = batch.finish().0.len();
            frame[1..9].copy_from_slice(&1u64.to_be_bytes());
            peer.write_all(&frame[..n]).unwrap();
            peer.shutdown(std::net::Shutdown::Write).unwrap();
            broken = Some(peer);
        }
    }
    std::thread::scope(|scope| {
        let older = scope
            .spawn(move || offer_recovery(connect(addr), generation, &alice.recovery().unwrap()));
        offer_recovery(connect(addr), generation, &bob.recovery().unwrap()).unwrap();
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
    let mut reader = snapshot(subscribe, &mut carol);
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
fn no_donor_never_starts_an_empty_broker() {
    let mut broker = Broker::start(&["--recover", "a", "--discovery-ms", "20"]);
    assert!(broker.line().starts_with("recovering "));
    assert!(broker.line().contains("refusing to start empty"));
    assert!(!broker.0.wait().unwrap().success());
}
