# Hermes broker host contract

The [broker module](../hermes-core/BROKER.md) owns the protocol state
for each connection. This host drives those sessions over TCP.

One writer holds an exclusive borrow of one [topic](../hermes-core/TOPIC.md).
Only the writer applies publisher commands or advances expiry. Outbound
workers receive sockets and immutable bytes. They have no path to mutate
the topic or acknowledge a command.

`serve` returns the topic to its owner by ending the borrow, including
on errors. A new invocation can serve the same topic with new listeners.
It starts with fresh connections and delivery state. The CLI owns its
topic in RAM and loses that state on process exit.

The CLI uses one bounded jemalloc arena. Both the physical mapping and
the sum of live key and value lengths are limited by `--arena`. A write
may be rejected below that limit. The limit excludes slots, external
allocator metadata, history and I/O buffers. Allocation failure rejects
the command and preserves the existing entry and stream.

## Recovery before publication

The CLI creates a fresh 128-bit generation for every invocation. Without
`--recover`, start empty immediately. With `--recover GENERATION_HEX`, bind
the subscription listener and collect at most `--subscribers` simultaneous
offers for that previous generation. Reject ordinary and replica joins
during discovery. After a successful import reuse the same listener for
subscriptions and open publication. If no complete import succeeds, exit
with an error. Never infer a first start from a lack of donors.

An offer is 37 bytes. It starts with the extended request tag 2 described
below, followed by a big-endian generation (u128), source head (u64) and
entry count (u32). Require a matching generation, a positive head and a
count within both head and slot limits. Try higher heads first. The selected
donor receives byte 1 before sending its snapshot. The generation does
not authenticate a donor. Recovery requires trusted participants.

Read exactly the declared number of unique Put frames with dense ordinals
starting at one and positive absolute deadlines, followed by Ready at the
offered source head and EOF. Apply normal frame and storage budgets. Keep
the candidate private, expire due keys before activation, and discard the
whole candidate on error. Retry with empty storage. Never merge donors.
The new log assigns its own sequences and retains no old replay history.
Only a fresh subscription is valid across generations.

## Publication

A publisher connection alternates between reading commands and draining
replies. After malformed input it can only drain replies and close.

1. Append a successful read to the retained incomplete prefix. Decode
   complete frames in byte order. The first incomplete frame remains for
   the next read unless it already fills the frame limit.
2. Accept only Put or Delete with sequence zero and total length at most
   the frame limit. A malformed, oversized or forbidden frame terminates
   input. Neither that frame nor any suffix can mutate the topic.
3. Call the topic once per valid command. This call determines its place
   in the single writer's order. Success queues byte 0. Failure queues
   byte 1 and preserves the log and live stream. An absent Delete succeeds
   without emitting a mutation. No ordering between concurrent publishers
   is promised beyond the actual writer order.
4. Drain replies in order before reading again. A malformed suffix leaves
   replies for the valid prefix queued. A short write removes only the
   accepted prefix. Failure to deliver a reply never replays or rolls back
   a command.

Each command takes at least one header. At the start of a read the reply
queue is empty, and old partial bytes plus new bytes fit the receive
buffer. Reserving `receive / HEADER` replies before admission covers even
the densest read. No allocation is needed between applying a command and
recording its outcome.

For a fixed initial state, time and interleaving with other publishers,
splitting the same input across reads preserves the command outcomes and
reply order. The delivery of those replies depends on TCP. A client that
does not receive a reply must treat the outcome as unknown. Acceptance
means success in RAM, with no promise of persistence or subscriber receipt.

## Delivery

Each subscriber first sends an unsigned big-endian 64-bit checkpoint.
Accumulate partial reads in the frame buffer. Zero requests the shared
snapshot. A positive checkpoint requests [catch-up](../hermes-core/TOPIC.md#resume)
for an intact view of this topic instance. The caller must verify the
source lifetime. A checkpoint of all ones requires one more byte.

| Tag after all ones | Meaning |
| --- | --- |
| 0 | Resume at `u64::MAX` |
| 1 | Volunteer as a replica and request a full snapshot |
| 2 | Recovery offer, accepted only during startup discovery |

For tag 1, send byte `R` (0x52) and the current big-endian u128 generation
before any snapshot bytes. Track partial reply writes per connection.
Ordinary joins receive frames directly. Reject unknown tags, offers during
normal delivery, invalid checkpoints, insufficient history or additional
input. A successful join sends one Ready even when the reader is already
current. Only hand off after Ready and all staged data have drained.

For each connection, decoded bytes accepted by the transport form an ordered prefix
of one subscription. Disconnection can truncate a frame. Sequences increase
strictly across mutations. Superseded puts can be skipped. Losing a
required reference or removal key ends delivery.

- A shared image contains the prefix through Ready. Only initialized
  bytes below `used` are eligible for writing. Each socket advances its
  own offset by the successful write count. A subscriber can use its
  continuation only after sending all bytes through Ready. If that
  continuation expires, discard the image and close dependent readers.
- Live batches contain whole frames. Socket writes may split them. A writer-side subscriber retains staged
  bytes across short writes. A worker records the cursor after each batch.
- The writer hands a socket to a worker only when caught up with no saved
  bytes. A worker's FIFO places each handoff between batches. A full
  queue transfers neither socket ownership nor byte progress. The writer
  advances past emitted frames only on successful enqueue. Skipping
  superseded references requires no enqueue.
- A peer's batch number lies between the oldest retained batch and the
  worker end, inclusive. At the end its offset is zero. A successful
  vectored write consumes exactly that many bytes across successive
  batches. Before removing a needed batch the worker copies its unsent
  suffix and returns the peer with the cursor after the batch. The writer
  sends the suffix and continues from that cursor. Handoff preserves the
  last progress time. Failure to transfer or retain required bytes closes
  the affected connection.
- On loss of the worker's continuation, the writer clears its position
  and marks it lost. The worker closes its peers and discards queued
  messages before accepting new handoffs. Already returned sockets keep
  their own positions and admission slots.

These rules preserve the [client visibility contract](../hermes-core/CLIENT-SPEC.md).
They do not guarantee that a slow reader will converge under ongoing load.

## Transport and handoff

The default is plain TCP. TLS, when enabled, wraps both listeners,
including recovery on the subscription service. The TLS handshake
completes before the first application byte. Publish commands, subscription
frames and recovery snapshots can use concatenated Zstandard frames.
Join requests, generation replies, acknowledgements, offers and donor
selection remain uncompressed. Enforce frame limits on decoded Hermes
bytes. A malformed stream terminates that peer. Earlier accepted
publications stand.

The writer advances a shared snapshot or live batch cursor only for the
complete Hermes frames it staged. One independent compression frame covers
each nonempty chunk. The snapshot image length and socket offsets measure
encoded bytes. The continuation always names a logical position.

| Transition | Socket owner | Unsent bytes and next position |
| --- | --- | --- |
| Join through Ready | Writer | Offset in any generation reply, then the shared image and its continuation |
| Handoff | Worker FIFO | A join ordered before subsequent batches, at their starting cursor |
| Partial write | Worker | Offset into an immutable batch. TLS owns any accepted but unflushed prefix |
| Eviction | Return channel | One copy of the exact remaining suffix and the evicted batch's end cursor |
| Catch-up | Writer | Drain that suffix unchanged, then stage individual frames from the cursor |
| Rejoin | Worker FIFO | Only after all staged bytes and remaining logical changes have been accepted |

The TLS session moves with the socket in both directions. It drains pending
ciphertext before taking more application data. A partial write never
causes a second encoding of the same suffix. The return preserves the
last progress time and admission slot. A slow reader cannot pin an evicted
batch in the shared pool. Lost history still closes the affected stream.

## Bounds and ownership

The writer owns each admitted socket until a successful handoff. A worker's
active count includes queued handoffs, peers and sockets returned but not
yet reclaimed. The writer reserves a slot before enqueue and gives it back
on failure. A successful return keeps its slot until the writer reclaims
the socket. Closing a worker peer releases its slot once.

The worker queue permits at most one outstanding data batch per worker.
The worker releases that credit when some peer catches up or all peers
leave. Each worker also holds at most its configured history depth.
The shared pool reserves one more buffer than the sum of those bounds.
Only a uniquely owned buffer can be refilled. See [sizing](README.md#sizing)
for the remaining buffers and limits.

## Host I/O

| Event | Broker response |
|---|---|
| Failed poll | Discard all readiness bits. Retry interruptions and transient resource shortages. A permanent writer failure returns an error. A permanent worker poll failure drops that worker's peers. |
| Listener error | Back off the affected listener. A failed socket setup refuses that connection. |
| Interrupted or would-block socket operation | Retain pending bytes and progress, then retry on a later turn. |
| EOF, zero-byte write or permanent socket error | Close the affected connection. Previously applied commands stand. |
| Unexpected subscriber input | Close the connection. Subscribers cannot publish. |
| Failed image reservation | Refuse the affected join. Leave the topic and independent live streams intact. |
| Earlier wall-clock reading | Keep the prior topic time. A forward jump can expire entries immediately and permanently. |
| Stop requested | Stop admission and publisher reads once observed. Attempt to drain queued replies for up to five seconds. A timeout returns an error. |

The broker assumes exclusive ownership of descriptors, conforming
poll and socket results, correct Rust library primitives, and a host
shutdown predicate that returns promptly without panicking. An I/O error
does not report a successful byte count. A successful count cannot exceed
the supplied buffers. Readiness is a hint, never a successful transfer.

Progress depends on scheduling, time advancing, available memory and
eventual successful I/O. Timeouts are checked on turns. They do not bound
wall-clock latency during a stalled syscall, blocked diagnostics or process
suspension. Fallible reservations cannot protect against process termination,
allocator aborts, kernel OOM kills or loss of the host. A trusted clock is
required for meaningful expiry. No crash recovery or exactly-once retry
guarantee is implied.

## Evidence

Run `cargo test --workspace --all-targets` with loopback TCP available.

- [Arena tests](src/arena.rs) exhaust the payload mapping, check the
  range and contents of accepted entries, replace a value at capacity
  and reuse the blocks after expiry.
- [Publisher tests](src/tests.rs) compare the expected replies, live bytes
  and final state at every two-part split of five malformed streams, with
  retryable failures and one-byte writes. Failed acknowledgements include
  zero progress, broken pipe and connection reset.
- [Writer tests](src/broker/mod.rs) inject failed waits with unusable
  readiness bits, verify the caller retains accepted state, and cover
  startup bounds, stalled clients and shutdown.
- [Broker tests](../hermes-core/tests/flows.rs) enumerate cut points in a
  three-frame batch and check handoff at every byte offset through a delete.
- [Worker tests](src/broker/workers.rs) enumerate all 1,024 five-action
  schedules of publish, distribute, pump and reclaim following a single
  inline handoff. They check admission counts after every action and the
  final stream after draining. Other tests cover threaded delivery, shared
  batches, full queues, stalls and overrun.
  [TCP tests](tests/broker.rs) cover rotation and shared delivery.
- [Recovery tests](tests/resurrection.rs) distinguish a first start from
  missing donors and restore two successive generations with one managed
  replica. They cover stale offers, truncated transfers and local expiry
  while the selected donor is blocked.

These are bounded checks and an invariant argument. They do not exhaust
thread schedules, kernel failures or arbitrary command histories.
