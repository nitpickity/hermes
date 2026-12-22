# Hermes Linux host

`hermes-linux` supplies sockets, scheduling, allocation and clocks for the
[Sans-I/O broker](../hermes-broker/README.md). The executable is named `hermes-broker`.

Use Rust 1.100 or later and the system jemalloc 5 shared library
(`libjemalloc.so.2`). Run from the workspace root on Linux. Use a trusted
network. Traffic is plaintext and unauthenticated. A successful acknowledgement means the
mutation was accepted in RAM. Stopping the process loses all state.

```sh
cargo run --release --bin hermes-broker
```

The broker uses the [Hermes wire format](../hermes-client/README.md#wire-format). Publish on
`127.0.0.1:7700` and subscribe on `127.0.0.1:7701`. Set `--publish IP:PORT`
and `--subscribe IP:PORT` to change the listeners. Port zero selects a free
port. The broker prints both addresses on stderr.

The [demo](examples/demo.rs) embeds the broker with the system allocator.
One publisher and two subscribers connect on ephemeral ports. Run `cargo run -p hermes-linux --example demo`
to check the full exchange. To embed the broker, `hermes_linux::serve`
takes two bound listeners, `&mut Topic` and a shutdown predicate. The caller
keeps the topic after shutdown or an error. See the [broker contract](SPEC.md).
The embedded host uses the supplied topic’s allocator and the default I/O
limits. The CLI also offers startup configuration.

## Recovering without reconnecting

All broker subscribers must understand Resync. There is no negotiation.
Start the broker and the [example reader](examples/resync.rs) in separate
terminals.

```sh
cargo run --release --bin hermes-broker
cargo run --release -p hermes-linux --example resync
```

When a live reader loses its place, the broker finishes any partially
sent frame, sends Resync, and stages a replacement snapshot on the same TCP
connection. Resync is tag 4 followed by 24 zero bytes. Publishers cannot
send it. The core decoder returns `Frame::Resync`. A worker returns
the socket to the writer while keeping its connection slot. Recovery never clears the source log.

For example, if the client last saw sequence 101 and missed a deletion,
a recovery might look like this.

```text
Put(101) → Resync → Put(97) → Put(105) → Ready(106) → Put(107)
```

At Resync, start an empty private map. Keep using the same stream validator so
it can reject a replacement head below the last live sequence. Continue
expiring keys in the previous visible map. It may be stale until Ready.
At Ready, replace the whole visible map, including removal of any keys
absent from the replacement. Then enforce consecutive live sequences again.
The example uses the default frame limit and assumes a trusted source.

The broker prioritizes new joins and healthy live readers over recovery.
After Resync, readers wait for a fresh snapshot. New readers can still join
the current snapshot while capacity permits. If joins keep overlapping,
recovering readers can hit the 30-second stall timeout and need to reconnect
even after publishing stops.

A second loss within 30 seconds, overrun during snapshot delivery, allocation
failure, stalled output or a socket error can still require reconnecting.
Each writer-side subscriber reserves one maximum frame plus a Resync header.
Handoff releases this storage. Returning a socket for recovery reserves it again.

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

The writer tracks the first unqueued ring byte for each worker. Workers
ready at the same position share one immutable `Arc<Vec<u8>>` batch.
A worker catching up from a different position may need a separate copy.
Each socket holds its own position in the worker's bounded history.

Each worker accepts one live batch at a time. When at least one peer has
sent through the batch, the worker can take another. Slower peers can
catch up with vectored writes across several retained batches. A full
FIFO or busy worker leaves the next bytes in the ring. While bytes are
waiting, the writer polls for at most 1 ms so it retries even if no more
publications arrive. The writer never waits for an outbound send.

A reader that falls out of its worker's history resyncs individually.
If a worker's unqueued bytes have already been overwritten in the ring,
only that worker's group needs a new snapshot. The log and publisher
acknowledgements remain independent of subscriber delivery.

## Scheduling

One writer owns one topic. The broker uses Linux `poll` for socket readiness.

Each thread visits its connections once per turn, so scanning costs grow with
connection count, including idle connections. Sockets request write readiness
only while bytes are pending. A turn performs the following work.

1. Advance expiry and send pending subscriber data before reusing ring space.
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
that stalls for 30 seconds with pending data must
reconnect and rebuild from an empty view. A completed snapshot may be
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
| `--ring` | 16777216 | Encoded live history |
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

The largest frame must fit the ring and receive buffer. Its payload must
fit the arena. Each publisher also reserves one reply byte per minimum
frame in its receive buffer. A shared join snapshot can reserve up to
`live_bytes + (live_keys + 1) × 25 + ring_capacity` bytes at scan start.
Budget separately for connection metadata and kernel buffers.

The shared pool reserves space for
`1 + workers × (queue + 1)` chunks at startup. Each holds up to
`min(ring, max(frame, budget))` bytes. This covers disjoint histories,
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
python3 hermes-linux/examples/broker_load.py
```

The script starts fresh brokers on ephemeral ports. It compares 64,000 puts
with zero and four live readers, then publishes during an initial join and
a reconnect after loading 8,192 keys. Values are 1 KiB. Each latency sample
covers sending 64 puts through receiving all 64 acknowledgements. The fanout
rate includes draining the readers. The join runs stop at Ready and can
have few samples. These measurements include Python client and loopback
overhead. Use them for local comparisons.

For validated live delivery, CPU measurements, stalled readers and reconnect
bursts, see the [Rust scaling benchmark](benchmarks/README.md).
