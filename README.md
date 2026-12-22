# Hermes

Hermes is an in-memory key–value store that **pushes a complete local copy
to every subscriber**. Publishers put and delete keys. Subscribers get a
snapshot and then follow changes on the same connection. Once the snapshot
is ready, a lookup is a local memory read.

Imagine a dashboard that goes offline while a sensor reports 10,000 readings.
When the dashboard reconnects, it needs the temperature **now**. Hermes can
send the latest reading and skip the ones it replaced. If you're billing
someone for every reading, you'll want an event log instead.

## Somewhere between Redis and Kafka

| System | What a reader gets |
|---|---|
| Redis | Read keys on demand, listen for live notifications with [Pub/Sub](https://redis.io/docs/latest/develop/pubsub/), or read retained events from [Streams](https://redis.io/docs/latest/develop/data-types/streams/). |
| Kafka | Read an ordered log per partition. [Log compaction](https://kafka.apache.org/41/design/design/) lets Kafka reclaim older records for the same key in the background. |
| Hermes | Subscribe once to a whole topic. Get a complete view, a marker saying exactly where it became current, and ordered updates from there. |

The closest relatives are [Redis replication](https://redis.io/docs/latest/operate/oss_and_stack/management/replication/)
and Kafka Streams’ [`GlobalKTable`](https://kafka.apache.org/41/streams/developer-guide/dsl-api/).
Hermes makes that full local copy the ordinary application interface.
One Rust protocol handles the snapshot, the switch to live delivery,
bounded catch-up and per-key expiry. You can embed both ends without a
runtime or even `std`.

```text
Sequence      1        2        3           4          5
Writer       A=1      A=2      B=3       delete A     B=4
                                ↑
                          reader joins

Reader                   A=2   B=3   Ready(3)  →  delete A   B=4
                         └──── snapshot ────┘     └── live ────┘
```

The trade-off is fanout. Every subscriber needs room for the whole live
topic, and the broker sends each one its own copy of the updates. Hermes
fits things like service discovery, feature flags and live dashboards.
It has one writer per topic and no durable event history.

## The day the subscribers brought the broker back

*The more people remember me, the harder I am to kill.*

Alice disconnects at sequence 2. Bob stays for a replacement at 3 and a
deletion at 4. Then we kill the broker.

The new broker asks who remembers. Alice and Bob offer their snapshots.
Bob has the freshest complete copy, so he sends it back. Carol joins the
new broker, sees the updated value, confirms the deleted key is gone,
and gets the next live update.

**Bob was an ordinary subscriber until the broker died.** We pulled off
that restart without a disk checkpoint, a standby broker or a second
replication stream. The copy that saved the day was the one Bob was
already reading.

Try it on loopback. This [test](hermes-broker/tests/resurrection.rs)
starts and kills its own broker process. It also offers a snapshot from
the wrong generation and interrupts a transfer before its final marker.

```sh
cargo test -p hermes-broker --test resurrection -- --nocapture
```

[Consumer-assisted recovery](hermes-broker/README.md#consumer-assisted-recovery)
is experimental, opt-in and limited to trusted local processes. The host
must identify the previous broker generation. A consumer that saw a
sequence gap needs another confirmed catch-up before it can donate.
Recovery tries one complete snapshot at a time and never merges views.

**Acknowledgements mean accepted in RAM.** Recovery can lose any write
newer than the selected snapshot. A normal restart starts empty. A restart in recovery
mode fails if no eligible donor completes the transfer.

## Architecture

```text
Publishers ──► single writer ──► live key–value map ──► shared snapshot ──┐
                     │                                                   ├──► subscriber maps
                     └─────────► recent changes ─────► live batches ──────┘
```

- **Storage.** A hash table finds each key. A linked list of slot indices
  keeps live entries in publication order. Replacing a value moves its
  slot to the tail without moving other keys' payloads.
- **History.** A bounded ring holds eight-byte references. Readers check
  the sequence before following a reference, so slot reuse is safe.
  Removal keys have a separate buffer. A live key can outlast the entire
  ring and still appear in the next snapshot.
- **Delivery.** The writer builds a shared snapshot while accepting writes,
  catches up changes made during the scan, then emits `Ready`. Workers
  share immutable live batches. A slow socket can return to the writer
  with its unsent bytes and continue from its cursor.

### What Hermes guarantees

- **Within one broker lifetime**, values stay live until replacement,
  deletion or expiry. A rejected write leaves the map and stream unchanged.
  Running out of space never evicts another key.
- **`Ready(N)` marks a complete view through sequence N.** Later updates
  arrive in increasing order. The writer may skip a value already replaced
  or removed. Readers converge when caught up at the same logical time.
- **History is bounded.** If the reader loses a required reference or
  removal key the broker closes the stream. [Reconnect](hermes-core/CLIENT.md#subscribe)
  with the last sequence applied to an intact view of the same topic
  instance, or send zero for a fresh snapshot.
- **Expiry uses absolute Unix deadlines.** The host advances time even when
  idle. Expiry takes no new sequence. Readers with different clocks can disagree
  about which values are still live.

A missing publisher reply leaves the outcome unknown. After a broker
restart, reconnect with zero. Sequences only have meaning within one
broker lifetime.

## Workspace

| Crate | Responsibility | Rust dependencies |
|---|---|---|
| [hermes-core](hermes-core/README.md) | Storage, expiry, subscriptions, wire format and both protocol state machines | None |
| [hermes-broker](hermes-broker/README.md) | TCP broker for Linux and macOS | `hermes-core`, `libc`, `tikv-jemalloc-sys` |

The dependency-free `no_std` core uses caller-owned slots, buffers and a
[payload allocator](hermes-core/README.md#caller-provided-allocator).
The live key and value bytes stay within the configured limit. Physical
allocation may fail sooner.

For custom transports, [`hermes_core::client`](hermes-core/CLIENT.md) tracks
publisher acknowledgements and subscriber views. [`hermes_core::broker`](hermes-core/BROKER.md)
drives publisher sessions, shared snapshots and live delivery. The
CLI uses a [fixed jemalloc arena](hermes-broker/README.md#sizing).

## What have we verified?

Keeping clocks and I/O outside the core lets tests replay a sequence of
writes, time advances and partial transfers against an independent model.
The [client model](hermes-core/tests/state.rs) checks every prefix of
161,051 five-action traces with one slot and two payload bytes. The
[worker tests](hermes-broker/SPEC.md#evidence) cover 1,024 short schedules
after a handoff. These checks are exhaustive **within those bounds**.

**TODO — formal verification.** The first proof targets are that rejected
writes preserve state and stream, that `Ready(N)` certifies the same map
as the writer at N with aligned clocks, and that recovery exposes only a
complete eligible donor view. The [verification plan](PLAN.md#formal-verification)
tracks assumptions and remaining work.

See the [storage](SPEC.md), [client](hermes-core/CLIENT-SPEC.md) and
[broker](hermes-broker/SPEC.md) contracts for the exact rules.

## Try it

Use Rust 1.100 or later. The workspace pins 1.100.0 via
[`rust-toolchain.toml`](rust-toolchain.toml). The broker builds its own copy of jemalloc.
Install a C compiler and Make on Linux or the Xcode Command Line Tools on macOS.

Run the [socket-free broker and client](hermes-core/examples/memory.rs)
with the system allocator.

```sh
cargo run -p hermes-core --example memory
```

On Linux or macOS, run the [self-contained demo](hermes-broker/examples/demo.rs).
It starts the broker, publishes a batch and follows the topic with two
independent subscribers over loopback TCP.

```sh
cargo run -p hermes-broker --example demo
```

Both subscribers receive the latest value of `a`, then a live put and a
delete. The demo checks both subscribers and exits.

On Linux or macOS, start the [single-writer TCP broker](hermes-broker/README.md)
on loopback ports 7700 and 7701.

```sh
cargo run --release --bin hermes-broker
```

## Check the workspace

```sh
cargo test --workspace --all-targets
cargo clippy --workspace --all-targets -- -D warnings
```

The TCP tests use loopback sockets. The [fanout simulations](hermes-core/tests/simulation.rs)
use explicit time and byte budgets. Run the longer convergence matrix separately.

```sh
cargo test --release -p hermes-core --test simulation convergence_matrix -- --ignored
```
