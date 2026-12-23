# Hermes broker for Linux and macOS

`hermes-broker` supplies sockets, scheduling, allocation and clocks for the
[Sans-I/O broker](../hermes-core/BROKER.md). The executable is named `hermes-broker`.

The host uses `std` for sockets, threads and bounded channels. The
`libc` crate supplies platform bindings for polling, signal handling and
anonymous memory mappings. Hermes manages shared snapshots, outbound
batches and slow-reader handoff.

Use Rust 1.100 or later. Cargo builds and links the bundled jemalloc 5
from `tikv-jemalloc-sys` for the private arena. It leaves Rust's global
allocator unchanged. On Linux, install a C toolchain and Make. On macOS,
install the Xcode Command Line Tools with `xcode-select --install` if needed.

Run from the workspace root on a trusted network. Traffic is plaintext and unauthenticated. A successful acknowledgement means the
mutation was accepted in RAM. A normal restart starts empty.

```sh
cargo run --release --bin hermes-broker
```

The broker uses the [Hermes wire format](../hermes-core/CLIENT.md#wire-format). Publish on
`127.0.0.1:7700` and subscribe on `127.0.0.1:7701`. Set `--publish IP:PORT`
and `--subscribe IP:PORT` to change the listeners. Port zero selects a free
port. The broker prints both addresses on stderr.

The [demo](examples/demo.rs) embeds the broker with the system allocator.
One publisher and two subscribers connect on ephemeral ports. Run `cargo run -p hermes-broker --example demo`
to check the full exchange. To embed the broker, `hermes_broker::serve`
takes two bound listeners, `&mut Topic` and a shutdown predicate. The caller
keeps the topic after shutdown or an error. See the [broker contract](SPEC.md).
The embedded host uses the supplied topic’s allocator and the default I/O
limits. The CLI also offers startup configuration.

## Consumer-assisted recovery

This experimental CLI mode restores a snapshot from a trusted local
consumer. It provides no durability guarantee. Run the
[crash test](tests/resurrection.rs) for a complete example.

```sh
cargo test -p hermes-broker --test resurrection -- --nocapture
```

1. Record the original broker's hexadecimal generation printed on stderr.
   Bind that identity to the consumer's session out of band. The ordinary
   TCP handshake carries only a sequence.
2. Once the old broker is gone, retain disconnected consumers. Advance
   expiry and call `subscriber.recovery()` before attempting a new join.
   A missing offer means the view cannot certify a recovery point.
3. Start the replacement with `--recover GENERATION_HEX`. It prints a
   temporary IPv4 loopback address. Set `--recovery-port PORT` to choose
   a fixed port. Default discovery lasts 1,000 ms (`--discovery-ms`).
4. On each willing consumer, connect to that address and call
   `hermes_broker::offer_recovery(socket, generation, &view)`. Configure
   socket timeouts to cover discovery and possible earlier transfers.
   Only selected donors send their views. An unselected offer may see EOF.
5. The broker tries eligible donors from newest to oldest, with a default
   30,000 ms transfer deadline per attempt (`--transfer-ms`). It exits
   with an error if none succeeds. After startup **all readers must join
   with zero**. The replacement has a new generation and sequence space.

Use only where all local processes are trusted. A generation distinguishes
broker lifetimes but authenticates neither endpoint. A donor can supply
false state, and a false receiver can read all donated data. The embedded
`serve` API never initiates discovery.

## Slow readers

A reader that falls behind its worker can catch up on the same connection.
The worker hands the socket back to the writer with the unsent suffix of
its current batch and the position immediately after that batch. The writer
sends the suffix and continues from the ring. The reader sees ordered
updates without repeating the snapshot.

If required history has been overwritten, the broker closes the connection.
A lost removal key is detected during replay. A reconnect that reuses the
same cached snapshot can hit the same loss until the cache refreshes.
The [example watcher](../hermes-core/examples/tcp.rs) reports the failure.
On connect, [send one eight-byte big-endian sequence](../hermes-core/CLIENT.md#subscribe).
Zero requests a full snapshot. A nonzero sequence requests changes since
the last applied update. The client must have retained its view and know
that the topic instance is unchanged. The protocol carries no instance ID.

The broker uses the ring when possible. Beyond retention it can scan newer
live values if no removal after the requested sequence could be missed.
An unsafe resume closes before Ready. Reconnect with zero and empty state.

Size `--ring` for the number of publications during a stall. At 100,000
updates per second, two seconds need 1,600,000 reference bytes plus
room for bursts. Size `--delete-bytes` for removed keys over the same
period, including expiries. Each costs four bytes plus its length.
Readers skip superseded puts. Catch-up still requires enough bandwidth
for the remaining updates.

## Outbound workers

The default worker runs inline on the writer thread. With `--io-workers N`
for N ≥ 2, the writer starts N dedicated outbound threads. Both schedules
use the same queues, delivery loop and recovery rules. Zero is invalid.

To run one writer and four outbound threads, use

```sh
cargo run --release --bin hermes-broker -- --io-workers 4 --subscribers 1000
```

The writer still owns all mutations, expiry, snapshot construction and
catch-up. Once a socket has sent Ready and caught up to the ring head, the
writer hands it to a worker. Handoffs and live chunks enter the same FIFO,
so a new socket skips previously queued data. A busy handoff queue leaves
the socket on the writer until it can transfer at a later boundary.

The writer tracks the next unread sequence for each worker. Workers
ready at the same position share one immutable `Arc<Vec<u8>>` batch.
A worker catching up from a different position may need a separate copy.
Each socket holds its own position in the worker's bounded history.

Each worker accepts one live batch at a time. When at least one peer has
sent through the batch, the worker can take another. Slower peers can
catch up with vectored writes across several retained batches. A full
FIFO or busy worker leaves the cursor in place. While bytes are
waiting, the writer polls for at most 1 ms so it retries even if no more
publications arrive. The writer never waits for an outbound send.

If a worker’s required history is lost,
the worker closes its group. Other groups and publisher acknowledgements
remain independent.

## Scheduling

One writer owns one topic. The broker uses `poll` for socket readiness.

Each thread visits its connections once per turn, so scanning costs grow with
connection count, including idle connections. Sockets request write readiness
only while bytes are pending. A turn performs the following work.

1. Advance expiry and send pending subscriber data before reusing references.
2. Flush pending publisher replies or read one batch per ready publisher.
   Apply complete frames in order and retain any unfinished frame.
3. Queue live batches and run the inline worker if present.
4. Drop stale snapshot continuations and accept up to 32 connections per
   listener. Refuse excess connections. A failed snapshot reservation closes
   the new connection and leaves the topic and live readers intact.
5. Stage one shared snapshot chunk. While building, poll without sleeping.
   Otherwise the wait lasts at most 100 ms so idle timeouts still run.

A publisher with outstanding replies waits for them to drain before another
read. On malformed input the broker drains replies for the valid prefix
before closing, provided the connection still permits writes.
During normal operation publishers time out after 60 seconds without progress. A subscriber
that stalls for 30 seconds sending its request or receiving pending
data must reconnect. A completed snapshot may be
reused while its continuation is retained, so a reconnect can see an earlier
Ready followed by live updates.

SIGINT and SIGTERM stop admission and new reads. The broker closes subscribers
and allows up to five seconds to flush queued acknowledgements to TCP.
This deadline replaces the publisher idle timeout. A drain timeout returns an error.
A missing acknowledgement leaves the outcome unknown.

## Sizing

All sizes below are decimal byte counts. Connection and slot limits are counts.

| Option | Default | Purpose |
| --- | ---: | --- |
| `--io-workers` | 1 | Outbound workers, from one to the subscriber limit |
| `--io-queue` | 64 | FIFO capacity in messages and history capacity in chunks per worker |
| `--slots` | 100000 | Maximum live keys |
| `--arena` | 67108864 | Upper bound in bytes for the payload arena |
| `--ring` | 16777216 | Eight-byte references |
| `--delete-bytes` | 4194304 | Rolling storage for removal keys |
| `--frame` | 65536 | Largest publication including the 25-byte header |
| `--publishers` | 32 | Concurrent publishing sockets |
| `--subscribers` | 512 | Concurrent subscribing sockets |
| `--receive` | 262144 | Buffer per connected publisher |
| `--budget` | 131072 | Maximum bytes per publisher read or subscriber write per turn |

The CLI gives the writer a private jemalloc arena and thread cache. The
[extent hooks](src/arena.rs) supply memory from one anonymous mapping of
`--arena` bytes. Each key shares a block with its value. Live keys and
values total **at most `--arena` bytes**. Arena metadata, alignment, size classes, fragmentation and temporary
space for growth can cause earlier rejection. The broker tests allocation
of a maximum payload before binding sockets. Startup fails if either the
arena or that allocation cannot be created. Budget the slot table (80 bytes
per slot here on x86-64) and external jemalloc metadata separately.

The largest frame must fit the receive buffer and its payload must fit
the arena. The removal buffer must hold the largest possible key plus
four bytes. Each publisher also reserves one reply byte per minimum
frame in its receive buffer. A shared join snapshot can reserve up to
`live_bytes + (live_keys + 1) × 25 + ring + delete_bytes` bytes at scan start.
If replay exceeds this budget, the broker closes the affected joins.
Budget separately for connection metadata and kernel buffers.

A writer-side reader uses a frame-sized buffer. A reader returning from
a worker can instead need up to one chunk for its unsent suffix.

The shared pool reserves space for
`1 + workers × (queue + 1)` chunks at startup. Each holds up to
`max(frame, budget)` bytes. This covers disjoint histories,
one outstanding data batch per worker and one writable buffer even when
a worker stalls. Four workers at the defaults reserve about 33 MiB for
payloads in addition to the ring. Buffers can be reused only when the
writer owns the last reference. Also allow for thread stacks, kernel
socket memory and queue metadata.

A budget smaller than a frame splits I/O across turns. A completed frame
still applies atomically. Allocation, expiry and processing a batch
can affect latency. The byte budget provides no wall-clock guarantee.

## Loopback benchmark

```sh
cargo build --release --bin hermes-broker
python3 hermes-broker/examples/broker_load.py
```

The script starts fresh brokers on ephemeral ports. It compares 64,000 puts
with zero and four live readers, then publishes during two full joins
after loading 8,192 keys. Both joins request sequence zero.
Values are 1 KiB. Each latency sample
covers sending 64 puts through receiving all 64 acknowledgements. The fanout
rate includes draining the readers. The join runs stop at Ready and can
have few samples. These measurements include Python client and loopback
overhead. Use them for local comparisons.

The fanout test waits for the byte count of all 64,000 puts. A slow
reader can time out if the broker skips superseded puts. Use the
[reference-map simulation](../hermes-core/tests/simulation.rs) to check
convergence when delivery has gaps.

For validated live delivery, CPU measurements, stalled readers and reconnect
bursts, see the [Rust scaling benchmark](benchmarks/README.md).
