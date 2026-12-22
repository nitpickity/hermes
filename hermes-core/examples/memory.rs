//! One topic, publisher and subscriber. No sockets, clocks or runtime.
use hermes_core::broker::{Action, Error, Publisher, Snapshot, Subscriber};
use hermes_core::client::{Ack, Batch, Subscriber as Client};
use hermes_core::{Frame, HEADER, Slot, Topic};

fn main() -> Result<(), Error> {
    let mut slots = [Slot::EMPTY; 2];
    let mut history = [0; 128];
    let mut topic = Topic::new(&mut slots, std::alloc::System, 64, &mut history, 0)?;

    let mut input = [0; 128];
    let mut replies = [0; 128 / HEADER];
    let mut publisher = Publisher::new(&mut input[..], &mut replies[..], 64)?;
    let mut storage = [0; 64 + HEADER];
    let mut reader = Subscriber::new(&mut storage[..])?;

    // Build an empty initial view. All joining readers can borrow this prefix.
    let mut snapshot = Snapshot::new(&topic);
    let mut bytes = [0; 256];
    while !snapshot.is_ready() {
        snapshot.step(&topic, &mut bytes, 16)?;
    }
    let Action::Send(initial) = reader.poll(&topic, Some(snapshot.image(&bytes)?))? else {
        return Err(Error::InvalidProgress);
    };
    let mut client_slots = [Slot::EMPTY; 4];
    let mut client = Client::new(&mut client_slots, std::alloc::System, 128, 0).unwrap();
    let (ready, rest) = Frame::decode(initial.bytes()).unwrap().unwrap();
    assert!(rest.is_empty());
    client.apply(ready).unwrap();
    assert!(client.is_live());
    initial.written(HEADER)?;

    // Simulate two reads of one client command.
    let mut buf = [0; 64];
    let mut batch = Batch::new(&mut buf);
    batch.put(b"sensor", b"21", 60).unwrap();
    let (command, mut acks) = batch.finish();
    for part in command.chunks(HEADER) {
        publisher.input()[..part.len()].copy_from_slice(part);
        publisher.received(&mut topic, part.len())?;
    }
    assert_eq!(acks.accept(publisher.pending()[0]), Ok(Ack::Accepted));
    publisher.written(1)?;

    // The host can stop after any short write and resume on the next turn.
    let mut delivered = Vec::new();
    loop {
        match reader.poll(&topic, None)? {
            Action::Send(output) => {
                let n = output.bytes().len().min(7);
                delivered.extend_from_slice(&output.bytes()[..n]);
                output.written(n)?;
            }
            Action::Idle => break,
            Action::Retry => continue,
            _ => return Err(Error::InvalidProgress),
        }
    }
    let (update, rest) = Frame::decode(&delivered).unwrap().unwrap();
    assert!(rest.is_empty());
    client.apply(update).unwrap();
    assert_eq!(client.get(b"sensor"), Some(&b"21"[..]));
    println!("sensor = 21 at head 1");
    topic.advance(60).unwrap();
    client.advance(60).unwrap();
    assert!(client.is_empty());
    assert!(!reader.has_pending(&topic, None)?);
    Ok(())
}

#[test]
fn round_trip() {
    main().unwrap();
}
