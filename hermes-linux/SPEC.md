# Hermes Linux host contract

The [broker library](../hermes-broker/README.md) owns the protocol state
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

For each connection, bytes accepted by the socket form an ordered prefix
of a subscription, possibly followed by recovery streams. Disconnection
can truncate a frame. A connection that continues after lag must finish
its current frame before Resync. No path skips a missing live sequence
and continues as if the subscriber were current.

- A shared image contains the prefix through Ready. Only initialized
  bytes below `used` are eligible for writing. Each socket advances its
  own offset by the successful write count. A subscriber can use its
  continuation only after sending all bytes through Ready. If that
  continuation expires, discard the image and close dependent readers.
- Live batches start and end at frame boundaries. Staging probes a copy
  of the subscription across wrapped history. It advances the real
  position only through complete frames. A writer-side subscriber retains
  staged bytes across short writes. On lag it keeps the suffix of the last
  started frame and replaces unstarted frames with Resync.
- The writer hands a socket to a worker only when caught up with no saved
  bytes. A worker's FIFO places each handoff between batches. A full
  queue transfers neither socket ownership nor byte progress. The writer
  advances the worker's position only on a successful batch enqueue.
- A peer's batch number lies between the oldest retained batch and the
  worker end, inclusive. At the end its offset is zero. A successful
  vectored write consumes exactly that many bytes across successive
  batches. Before removing a needed batch the worker copies the started
  frame's suffix and returns the peer for recovery, or closes it.
- On loss of the worker's continuation, the writer clears its position
  and marks it lost. No further handoff is eligible until the worker has
  recovered or closed its peers and drained the obsolete queue.
- Recovery is best effort. While readers wait after Resync, live delivery
  continues and new readers may join the current image within the subscriber
  limit. Once no readers are using that image, the writer captures a fresh
  one for the waiting group. Writer order establishes freshness independently
  of timestamps. Overlapping joins can keep the image in use until a waiting
  reader hits the 30-second stall timeout, even with no new publications.
  A second loss within 30 seconds may also close the connection.

These rules preserve the [client visibility contract](../hermes-client/SPEC.md).
They do not guarantee that a slow reader will converge under ongoing load.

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

## Linux and the host

| Event | Broker response |
|---|---|
| Failed poll | Discard all readiness bits. Retry interruptions and transient resource shortages. A permanent writer failure returns an error. A permanent worker poll failure drops that worker's peers. |
| Listener error | Back off the affected listener. A failed socket setup refuses that connection. |
| Interrupted or would-block socket operation | Retain pending bytes and progress, then retry on a later turn. |
| EOF, zero-byte write or permanent socket error | Close the affected connection. Previously applied commands stand. |
| Unexpected subscriber input | Close the connection. Subscribers cannot publish. |
| Failed image reservation | Refuse the affected join or recovery group. Leave the topic and independent live streams intact. |
| Earlier wall-clock reading | Keep the prior topic time. A forward jump can expire entries immediately and permanently. |
| Stop requested | Stop admission and publisher reads once observed. Attempt to drain queued replies for up to five seconds. A timeout returns an error. |

The broker assumes exclusive ownership of descriptors, conforming Linux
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
- [Broker tests](../hermes-broker/tests/flows.rs) enumerate cut points in a
  three-frame batch and all 53 rotations and 54 buffer sizes of a two-frame
  history. [Recovery tests](src/broker/recovery.rs) exercise stale cache
  replacement and live resumption on TCP.
- [Worker tests](src/broker/workers.rs) enumerate all 1,024 five-action
  schedules of publish, distribute, pump and reclaim following a single
  inline handoff. They check admission counts after every action and the
  final stream after draining. Other tests cover threaded delivery, shared
  batches, full queues, stalls and overrun.
  [TCP tests](tests/broker.rs) cover rotation and shared delivery.

These are bounded checks and an invariant argument. They do not exhaust
thread schedules, kernel failures or arbitrary command histories.
