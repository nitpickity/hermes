# Hermes

Hermes is a **bounded-memory state-tracking library for Rust**. Each
subscriber keeps a local map that converges on the writer's state. Hermes
sends a snapshot, then streams ordered changes over the same connection.

Think of a routing table. Every proxy needs the whole table, every request
needs a lookup, and a route might change three times while a proxy is
offline. When it reconnects, it needs to know where to send the next request.
Hermes can skip the two destinations that are already out of date.

## Why Hermes over Redis or Kafka?

Hermes sits somewhere between Redis and Kafka. The deciding question is
**what does each consumer need to remember?**

- **A few keys on demand?** Use Redis. If every process needs a local copy,
  combining a scan with Pub/Sub leaves you to coordinate the initial read
  with incoming changes and handle missed updates. [Redis Pub/Sub](https://redis.io/docs/latest/develop/pubsub/)
  alone can't replay what happened during a disconnect.
- **The sequence of events?** Use Kafka or [Redis Streams](https://redis.io/docs/latest/develop/data-types/streams/).
  Kafka's [compacted topics](https://kafka.apache.org/41/design/design/)
  and [`GlobalKTable`](https://kafka.apache.org/41/streams/developer-guide/dsl-api/)
  can also give each application instance a local view. That's a good fit
  if you already run Kafka or need a durable log.
- **The whole current state within a fixed memory budget?** Hermes lets
  you size live state and catch-up history independently. When history
  wraps, an old route stays live. When a subscriber falls too far behind,
  it can rebuild from a snapshot. Both protocol endpoints fit in a
  `no_std` application.

## Resilience

Here's the cute bit. Who already has a copy of the broker's state?
**Every caught-up consumer.**

If the broker dies, a replacement can ask who is up to date and
restore the freshest consistent snapshot on offer. The copy an application
was already reading can bring the broker back.

*The more people remember me, the harder I am to kill.*

[Recovery](hermes-broker/README.md#consumer-assisted-recovery) is experimental
and opt-in. Trusted consumers volunteer during subscription and reconnect
to the same broker service to offer a snapshot. Acknowledgements cover RAM
only. Writes newer than the recovered snapshot can be lost. A first start
creates an empty topic. Recovery mode requires a valid snapshot.

Run the [crash test](hermes-broker/tests/resurrection.rs) to watch it kill its own
broker, restore it from a subscriber and serve a new reader.

```sh
cargo test -p hermes-broker --test resurrection -- --nocapture
```

## How it works

```text
Publishers → single writer → snapshot + ordered changes → local maps
```

[`hermes-core`](hermes-core/README.md) is a dependency-free `no_std` library.
It holds one live value per key in caller-provided storage. A linked list
keeps keys in publication order. A bounded ring of eight-byte references
tracks recent changes, with a separate buffer for removal keys. A route
can stay live for weeks even if the ring wraps every minute.

[`hermes-broker`](hermes-broker/README.md) runs that library over TCP on
Linux and macOS. One writer orders mutations. Readers share snapshot
buffers and batches of live updates. The [Tokio client](hermes-client/README.md)
provides ordered publishing, a pull-driven event stream and a cloneable
map for local lookups. For a custom transport, drive the
[client](hermes-core/CLIENT.md) and [broker](hermes-core/BROKER.md)
protocols directly.

## Correctness and memory bounds

- **Explicit budgets.** You set limits for live keys, payload bytes,
  history, connections and queues. The broker's [payload arena](hermes-broker/README.md#sizing)
  caps key and value storage. Metadata, snapshots and I/O buffers need
  separate space. Allocation can fail before the arena is full.
- **No silent eviction.** Within a broker lifetime, only replacement,
  deletion or expiry removes a live value. If a replacement fails, the
  old value keeps its original deadline and sequence.
- **A known starting point.** `Ready(N)` certifies the complete view through
  sequence N. Subsequent updates arrive in order and may skip superseded
  values. Readers converge when caught up at the same logical time.
- **Safe catch-up.** An intact subscriber can [resume](hermes-core/CLIENT.md#subscribe)
  from its last applied sequence within the same broker lifetime. If a
  missed deletion could leave a stale key behind, Hermes refuses the
  resume. Request a fresh snapshot with sequence zero after a failed
  resume or broker restart.
- **Absolute expiry.** Readers apply the same Unix deadlines locally.
  Clock skew can make them disagree about which keys are still live.

The [client model](hermes-core/tests/state.rs) checks 161,051 short traces.
The [broker tests](hermes-broker/SPEC.md#evidence) cover partial transfers,
lag and worker handoffs. These checks are bounded. [Formal proofs](PLAN.md#formal-verification)
of write atomicity, convergence and recovery isolation are still on the TODO list.

## Try it

With Rust 1.100, run the [in-memory example](hermes-core/examples/memory.rs)
without sockets or a separate broker.

```sh
cargo run -p hermes-core --example memory
```

For TCP, install a C toolchain and Make on Linux or the Xcode Command Line
Tools on macOS. Cargo builds the bundled jemalloc. The [demo](hermes-broker/examples/demo.rs)
starts a broker, a publisher and two subscribers on loopback.

```sh
cargo run -p hermes-broker --example demo
```

To run the standalone broker, use `cargo run --release --bin hermes-broker`.
It listens on `127.0.0.1:7700` for publishers and `127.0.0.1:7701` for
subscribers. Use a trusted network. The defaults are plaintext.
[Optional TLS and Zstandard](hermes-broker/README.md#tls-and-zstandard) must
be configured on both hosts.

With the broker running, try the [managed client](hermes-client/examples/managed.rs)
in another terminal. It publishes a value, reads it locally and observes its deletion.

```sh
cargo run -p hermes-client --example managed
```
