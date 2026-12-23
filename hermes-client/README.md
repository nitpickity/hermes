# Hermes Rust client

Use Tokio with I/O and time enabled. Start a broker with
`cargo run --release --bin hermes-broker`. The defaults use plaintext on
loopback. Use a trusted network.

## Publish and read locally

```rust
use hermes_client::Client;

let client = Client::new("127.0.0.1:7700", "127.0.0.1:7701");
let mut publisher = client.publisher().await?;
publisher.put(b"temperature", b"23.5").await?;
let state = client.subscribe().await?;
let value = state.get(b"temperature")?;
let read = state.read(b"temperature")?;
println!("{:?} at {:?}", read.value, read.status.head);
publisher.delete(b"temperature").await?;
state.close().await?;
```

Run `cargo run -p hermes-client --example managed` for the
[complete exchange](examples/managed.rs), including observing the deletion.
Publication acknowledges RAM only. Acknowledgement can precede local
delivery. Ready certifies a complete snapshot at its head. A cached image
can have subsequent updates still in flight.

`get` is synchronous and copies the value. `Ok(None)` means absent and
`Some(vec![])` means present with an empty value. Use `read` when freshness
matters. It returns the value and status from the same critical section.
Cloning a subscription shares its one map. No guard survives the call.

| Phase | Local reads |
| --- | --- |
| Loading | `Error::Unavailable` until Ready |
| Live | Last applied head, possibly behind the broker |
| Disconnected | Last complete view if available, with local expiry |
| Donating | Frozen export with deadlines still checked on every read |
| Terminal | Last complete view if available, no further updates |

`state.status()` exposes the phase, visible head and cause. Zero is a valid
head. No head means the view is private. All phases except Live are stale.
Transport failures after the first Ready retry with jittered exponential
backoff from 25–50 ms up to 1–2 s. Peer protocol errors, storage failures
and reversed time surface as errors. Closing any clone waits for the task
to stop. Dropping the last handle also cancels it.

## Batches

```rust
let mut batch = publisher.batch();
batch.put(b"a", b"")?;
batch.put_until(b"b", b"value", unix_deadline)?;
batch.delete(b"c")?;
let outcomes = batch.send().await?;
```

`put_until` takes absolute Unix seconds. An expired put clears its key.
A failed append preserves earlier commands. An explicit batch can mix
`Ack::Accepted` and `Ack::Rejected`. On `Error::Interrupted`, inspect
`confirmed`, `unknown` and `source`. A missing reply cannot distinguish
acceptance from rejection. Cancellation during I/O also discards the
publisher connection. Reopen explicitly and reconcile uncertain writes.

## Own the map

```rust
use tokio_stream::StreamExt;

let mut events = client.stream().await?;
while let Some(event) = events.next().await {
    println!("{:?}", event?);
}
```

The [raw example](examples/raw.rs) uses `tokio-stream` for `next()`. Any
compatible Stream extension works. Run `cargo run -p hermes-client --example raw`
before the managed example. Each poll drives the socket. Events own their
bytes. Keep your map private until Ready, handle absolute expiry even when
idle, and checkpoint only applied changes. Superseded puts can be skipped.
A disconnect yields one error then ends the stream.

Reopen from zero with an empty map. Use `stream_from(head)` only with an
intact map and independent confirmation of the same broker lifetime. A
managed subscription can opt into `Client::builder().resume_if(confirm)`.
The callback receives the connected peer and retained head before each
eligible resume. It must return promptly and verify the lifetime externally.
If replay ends before Ready, the next request starts from zero.

## Offer a replica

Opt in when subscribing. Ordinary subscriptions and raw streams never
offer data for [recovery](../hermes-broker/README.md#consumer-assisted-recovery).

```rust
use hermes_client::Replica;

let state = client.subscribe_with_replica(Replica::default()).await?;
```

The client learns the generation from the broker on every join. On a
disconnect it reconnects to the configured subscription service, offers
a consistent nonzero view and waits for selection. A view with zero keys
can qualify. A gap in live sequences blocks donation until the next Ready.
Local reads remain available during the offer and transfer. The defaults
allow five seconds to connect and be selected and 30 seconds to transfer.
Replicas always rejoin with a fresh snapshot, even with `resume_if` set.

To try it, start a fresh broker, run the [replica example](examples/replica.rs)
and then run the managed example. Wait for head 2. Stop the broker and start
its replacement within the example's 30-second discovery window. Only the
replacement needs the generation printed by the original broker.

```sh
cargo run -p hermes-client --example replica
cargo run --release --bin hermes-broker -- --recover GENERATION_HEX
```

Use a trusted service and trusted consumers. A generation identifies a
lifetime but provides no authentication. Recovery is best effort. Writes
beyond the donor head may be lost.

## Configuration and limits

```rust
let client = Client::builder()
    .publish_addr("localhost:7700")
    .subscribe_addr("localhost:7701")
    .frame_bytes(65_536)
    .batch_bytes(262_144)
    .slots(100_000)
    .live_bytes(64 << 20)
    .build()?;
```

These are the default capacities. Frame bytes include the 25-byte header.
Each publisher reserves one batch buffer and up to one outcome per command.
Each reader has a frame buffer. A managed reader also needs one slot table
and live key and value blocks. Allow for allocator metadata, spare capacity,
both versions during growth, [expiry overlap](../hermes-core/TOPIC.md#expiry-and-subscriber-capacity),
and caller-retained results. Allocation can fail below the logical limit.
A failed live update preserves the old value and head.

The default connect timeout is 5 s, including DNS and TLS. The publication
and managed join deadlines are 30 s each. Configure these with
`connect_timeout`, `publish_timeout` and `join_timeout`. A raw stream has
no Ready or idle deadline after sending its request. Use a Tokio timeout
around `next()` as needed. Partial input survives cancellation. Replica
discovery defaults to 5 s and transfer to 30 s.

## TLS and Zstandard

Enable the matching Cargo features in both hosts. Each still needs runtime
configuration. The client verifies one server name using the supplied PEM
roots on every connection, including recovery.

```rust
let client = Client::builder()
    .tls("broker.example", &std::fs::read("ca.pem")?)?
    .zstd()
    .build()?;
```

Either option works independently. There is no fallback. See the
[broker configuration](../hermes-broker/README.md#tls-and-zstandard) for
flags, memory costs and compression risks.

## Measurements

Run `cargo test --release -p hermes-client --lib read_latency -- --ignored --nocapture`
to measure the local critical section separately from the network.
One thread continuously replaced one key while another took 50,000 copies.
These are sample Linux measurements. Times include scheduling on this host.

| Lock | Value | Lock wait p50 / p99 | Read p50 / p99 |
| --- | ---: | ---: | ---: |
| Standard mutex | 32 B | 1.4 / 31 µs | 4.7 / 37 µs |
| Standard mutex | 65,510 B | 1.9 / 4,114 µs | 12.8 / 4,125 µs |
| Fair mutex | 32 B | 14.7 / 24 µs | 18.4 / 29 µs |
| Fair mutex | 65,510 B | 20.5 / 34 µs | 27.1 / 44 µs |

The fair mutex trades a higher median for shorter long waits on large
copies. The writer also gets a turn under continuous reads. A reader
queued behind expiry in a 100,000-key view waited 0.87 ms for one key
coming due and 12 ms for all keys coming due together. Expiry scans and
large copies can block other readers. There is no wall-clock latency bound.
See the [transport measurements](../hermes-broker/benchmarks/README.md#client-and-transport)
for end-to-end costs.
