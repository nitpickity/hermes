# Hermes implementation status

## Storage

The [log](hermes-core/README.md) stores one current value per key. A
caller supplies slots, an allocator and a limit on live key and value
bytes. One block holds each nonempty pair. Publication order lives in
the slot links. Replacing a key leaves other payloads in place.

The [storage contract](SPEC.md) defines an upper bound. An allocator
can reject a write before the logical limit. A failed write preserves
the live entries, ordering, sequence and subscription stream.

The workspace uses Rust 1.100. `hermes-core` builds with Rust’s `core` alone.
The broker executable supplies a [bounded jemalloc arena](hermes-broker/src/arena.rs).
Its slot table, history, subscriber snapshots and connection buffers
have separate budgets.

## Delivery

- The [topic](hermes-core/TOPIC.md) combines a rolling snapshot, bounded
  replay, a Ready marker and ordered live updates.
- The [client](hermes-core/CLIENT-SPEC.md) tracks ordered publisher outcomes
  and exposes one subscriber map after Ready.
- The [broker](hermes-core/BROKER.md) manages publisher and subscriber
  sessions independently of sockets and clocks.
- The [TCP host](hermes-broker/README.md) drives one writer over TCP.
  It supports inline or threaded outbound workers, shared snapshot
  delivery, sequence-based reconnects and bounded shutdown draining.
  Reconnects use retained history or a scan of newer live entries when
  no removal can be missed. Zero requests a full snapshot.

### Delivery checks

The [reference ring](hermes-core/src/ring.rs) indexes the latest values
in publication order. A retained removal includes its key. The
[simulation](hermes-core/tests/simulation.rs) checks Ready and catch-up
against an independent map across 32,768 short schedules in each of two
scan modes. [Topic tests](hermes-core/tests/topic.rs) cover slot reuse,
expiry, short buffers and loss of either references or removal keys.

```sh
cargo test -p hermes-core --test simulation --test topic
cargo test -p hermes-core --test flows
cargo test -p hermes-broker --lib
```

## Ergonomic Rust client

[`hermes-client`](hermes-client/README.md) runs the existing
[client state machines](hermes-core/CLIENT-SPEC.md) on Tokio. The
[managed example](hermes-client/examples/managed.rs) publishes a value,
reads it locally and observes its deletion. Use [`stream()`](hermes-client/examples/raw.rs)
for application-owned state or `subscribe()` for shared local lookups.
[Recovery](hermes-client/examples/replica.rs) requires an explicitly bound replica.

See the [decisions](DECISIONS.md), [handoff trace](hermes-broker/SPEC.md#transport-and-handoff),
[read measurements](hermes-client/README.md#measurements) and
[transport comparison](hermes-broker/benchmarks/README.md#client-and-transport).

```rust
let client = Client::new("127.0.0.1:7700", "127.0.0.1:7701");
let mut publisher = client.publisher().await?;
publisher.put(b"temperature", b"23.5").await?;
let state = client.subscribe().await?; // waits for Ready
let temperature = state.get(b"temperature")?; // cached Ready can precede the live put
state.close().await?;
```

### 1. Publish and subscribe over TCP

- [x] Add the workspace crate with `hermes-core`, Tokio and `futures-core`.
  Use Tokio for sockets, timers and tasks on the application's runtime
  and `futures-core` for the standard ecosystem `Stream` trait.
  Keep the broker a test dependency. Check the all-target dependency tree
  and build core independently.
- [x] Provide defaults and a builder for addresses, timeouts, frame and
  batch bytes, managed slots and live bytes. Validate limits before
  connecting. Document allocator overhead and caller-held results separately.
- [x] Implement put, absolute expiry, delete and explicit batches with
  core `Batch` and `Replies`. Allow one batch in flight per publisher.
  Drain replies while writing to avoid deadlock on large batches. Preserve
  ordered outcomes, report unmatched sent commands as unknown and never
  retry them automatically. Discard a session interrupted mid-batch,
  including on cancellation. Acceptance means RAM only.
- [x] Use one bounded frame reader for both subscription APIs. Handle split
  and coalesced frames, truncated EOF and oversized input. Preserve partial
  bytes when another task event wins a read race.
- [x] Test against a scripted peer and a real broker on ephemeral ports.
  Cover mixed replies, lost acknowledgements, cancellation, empty values,
  fragmented input and an empty snapshot at head zero.

### 2. Stream directly into application code

- [x] Have `client.stream().await?` return an
  `impl Stream<Item = Result<Event, Error>>`. Yield owned Put, Delete and
  Ready events with source sequences and absolute Put deadlines. Validate
  with `StreamValidator`. Poll the socket on demand without a background
  queue, slot table, local expiry engine or recovery offers.
- [x] Document that superseded puts can be skipped. Callers handle storage,
  expiry and checkpointing. Report disconnect once, then end the stream.
  Let callers explicitly reopen from zero or supply a checkpoint backed
  by retained state from the same broker lifetime.
- [x] Test slow polling, retaining an event across polls, legal gaps,
  invalid order, EOF before Ready and cancellation mid-frame.

### 3. Make the local view easy to use

- [x] Have `client.subscribe().await?` wait for Ready and return a cloneable
  handle. One Tokio task applies decoded frames directly to the core
  `Subscriber`, avoiding an intermediate owned event per update.
- [x] Provide synchronous `get(key) -> Result<Option<Vec<u8>>, Error>`.
  Lock the view for lookup and copy. Readers keep the copy independently
  of updates. Never hold a guard across an await or user callback.
- [x] First prototype safe ownership of the slot buffer and borrowing
  subscriber together behind a shared mutex. Verify the handle is
  `Send + Sync`, including teardown and rebuild, without leaking storage
  or extending lifetimes unsafely. Keep a single bounded map.
- [x] Expose loading, live, disconnected and terminal status with the
  visible head and cause. Distinguish an unavailable view from a missing
  key. Keep `get` available on the last complete view while disconnected
  or donating. Mark it stale in status and offer a read returning the
  value, status and head together. Advance Unix time before reads and
  updates and on idle ticks except while the donor view is frozen.
  Surface clock reversal and capacity failures.
- [x] Bound work per turn so continuous updates allow reads and shutdown.
  Support explicit close and stop on last handle drop. Test concurrent
  readers, idle expiry, overload, failed growth and shutdown during join.
  Measure lock wait and read latency during sustained writes, large
  copies and expiry bursts. Verify holding a result cannot stall writes.

### 4. Reconnect managed views safely

- [x] Retry transient transport failures with capped backoff and jitter.
  Make waits cancellable. Surface protocol and configuration errors.
  Default to a fresh view and sequence zero. An ordinary join carries
  no generation. A matching address or increasing head proves nothing.
- [x] Permit `Subscriber::resume()` only with a nonzero retained head and
  caller-confirmed same lifetime for the new connection. Hide the view
  during catch-up. If replay closes before Ready, discard partial state
  and rejoin from zero. Reuse the slot budget for the fresh view.
- [x] Test retained replay, lost removals, disconnect mid-catch-up and a
  replacement broker whose head has already passed the old one. Verify the
  complete map at Ready, including keys absent from the new generation.

### 5. Let willing consumers restore a broker

- [x] Offer `client.subscribe_with_replica(config).await?` returning the
  same managed handle. Volunteer on each join and retain the generation
  from the broker's reply. On disconnect, **offer before rebuilding**.
  Reconnect to the subscription service for the offer.
  Advance expiry, check `Subscriber::recovery()` and keep the eligible view
  frozen through a bounded discovery and transfer window.
  Verify ordinary subscriptions and raw streams never offer their state.
- [x] Keep local reads available throughout discovery and transfer.
  Check absolute expiry at lookup time without removing entries from
  the frozen view. Keep the advertised count, transfer order, deadlines
  and head stable. Apply elapsed expiry when the freeze ends.
- [x] Avoid holding the view lock during network I/O. Prototype a recovery
  cursor over the existing core log scan. Encode one frame at a time
  into a bounded reusable buffer under the lock, then unlock before
  sending. Compare its output with `Recovery::frames()`.
- [x] Share the existing [recovery wire logic](hermes-broker/src/broker/recovery.rs)
  without pulling the broker into client runtime dependencies. Stream
  frames from the frozen view only when selected. End the freeze on
  timeout, rejection or completion. Rejoin a restored broker from zero
  and require a new generation binding before donating again.
- [x] Extend the [crash test](hermes-broker/tests/resurrection.rs) to use
  the public client. Cover a gap that blocks donation, an eligible empty
  view, expiry during downtime, an unselected donor and a failed transfer.
  Stall the receiver mid-transfer and require local reads to finish
  before it resumes. Check a key expiring during the stall disappears
  locally and stays absent after restore.
  Sealed handover remains a separate broker milestone below.

### 6. Review shared fanout and slow-reader handoff

- [x] Trace one reader through [worker delivery](hermes-broker/src/broker/workers.rs),
  a partial write, batch eviction, individual catch-up and rejoining live
  delivery. Identify who owns the socket, unsent bytes and continuation
  at each step. Look for redundant state or duplicated transitions.
- [x] Check proposed simplifications against the [delivery contract](hermes-broker/SPEC.md).
  Force handoff at every byte offset and verify the exact suffix drains
  before catch-up resumes. Test queue saturation, lost history and repeated
  handoffs with a fast reader alongside the stalled one. Compare retained
  memory, writer pauses and fast-reader latency before changing the design.

### 7. Add TLS and Zstandard to both TCP hosts

- [x] Add independent, optional TLS (rustls) and streaming compression
  (zstd) support in `hermes-client` and `hermes-broker`. Keep codecs and
  their dependencies outside core. Review the broker dependency tree
  before adopting bindings. Cover publishing, raw and managed subscriptions,
  and recovery through the subscription listener.
- [x] Use one TLS setting per broker and one per client. In TLS mode,
  require TLS for every connection, including recovery. Both modes use
  the same protocol. Allow no per-endpoint overrides or plaintext fallback.
  Validate configuration before startup, verify the server certificate
  and name on every TLS connection, and use recovery only with trusted
  participants.
- [x] Compress outgoing Hermes data before encryption and decompress
  after decryption. Keep control traffic (joins, generation replies,
  publisher acknowledgements and recovery offers) uncompressed. Finish a
  zstd frame before waiting for input so sparse updates and single writes
  make progress.
- [x] Encode each shared live batch or snapshot chunk once as an independent
  zstd frame. Share the compressed bytes across aligned readers and workers.
  Keep byte offsets and TLS sessions per connection. Decode concatenated
  frames and allow individual catch-up to use its own frames.
- [x] Repeat handoff tests inside a compressed frame. Preserve pending TLS
  output and the unsent compressed suffix without re-encoding. Resume at
  the batch's logical end. Budget for compressed output larger than input.
- [x] Cap decoder windows, buffered bytes, handshake time and per-turn
  work. Enforce frame limits on decoded bytes. Include TLS and compression
  state in per-connection memory budgets. Isolate malformed streams and
  slow peers from the writer. Leave compression off by default and
  document the risks of compressing secrets alongside untrusted input.
- [x] Test TLS on and off, each with and without compression. Check that
  every listener rejects plaintext in TLS mode, including recovery.
  Cover certificate and hostname failures, mismatched modes, corrupt
  or oversized streams, reconnects and a lone update on an otherwise
  idle connection. Benchmark bandwidth, CPU, memory per reader and tail
  latency with compressible and random payloads. Count compression calls
  as aligned reader count grows.

### Release checks

- [x] Run the same frame and ordering tests against both APIs. Ship
  examples for managed reads, raw consumption and opt-in recovery.
  Run `cargo test --workspace` and
  `cargo tree --workspace --edges normal,build --target all`.

For the complete transport matrix, run `cargo test --workspace --all-features --all-targets`.
Repeat with `--features tls` and `--features zstd` to check the individual builds.

## TODO — core benchmarks and memory safety

- [ ] Measure writer pauses as live key count grows. Compare a single
  deadline coming due with a burst of simultaneous expirations.
- [ ] Benchmark lookup, replacement and deletion with evenly distributed
  keys and with many keys in the same hash bucket.
- [ ] Measure snapshot completion time and slots visited when writes
  repeatedly replace or delete the next entry in the scan. Compare with
  an idle writer at the same live key count.
- [ ] Run the core allocator tests under Miri. Check block reuse, failed
  growth, initialized byte ranges and deallocation on replacement,
  expiry and drop.

## Optional persistence

The broker acknowledges changes in RAM. A normal restart starts empty.
[Consumer recovery](hermes-broker/README.md#consumer-assisted-recovery)
can restore one trusted view from an explicitly identified lifetime.
The host can record snapshots, ordered mutations and absolute expiry
deadlines. Durable commit would require a separate acknowledgement.

## TODO — graceful handover to consumers

- [ ] On SIGTERM, stop admitting writes, finish admitted commands and
  freeze the final sequence. Keep delivery running. Send
  `Sealed(generation, head)` in order after each donor catches up.
- [ ] Wait for a configurable number of distinct donors to confirm they
  applied the final state and retained the seal. Bound the wait and
  report an incomplete handover if the deadline expires.
- [ ] Before reopening writes, restore from a surviving donor sealed for
  the expected generation. Validate the complete snapshot before serving.
  Treat unsealed recovery as best effort. Never silently start empty.
- [ ] Test a rolling restart with a surviving sealed donor, expiry during
  downtime, stale generations, donor loss mid-transfer and drain timeout.

Publisher acknowledgements remain RAM-only. Exact recovery requires at
least one consumer to retain the final state through the restart.

## Formal verification

The [structural tests](hermes-core/src/log/tests.rs), [reference map](hermes-core/tests/storage.rs)
and [allocator tests](hermes-core/tests/allocator.rs) check bounded cases.
The [client model](hermes-core/tests/state.rs) and [host checks](hermes-broker/SPEC.md#evidence)
exercise delivery and failure handling. They do not prove memory safety,
panic freedom, or correctness for all inputs and thread schedules.

### Proof obligations

- [ ] Model the log and reference ring together. Show that every rejected
  mutation preserves the live map, publication order, head and readable
  history, including when a replacement allocation fails.
- [ ] Prove snapshot and resume safety under arbitrary interleavings of
  writes and scan steps. At aligned logical time and sufficient receiver
  capacity, Ready must expose exactly the surviving source entries at its
  head. Lost removals must prevent certification.
- [ ] Show that consecutive updates preserve consistency after Ready and
  that an unresolved sequence gap prevents donation. Assume ordered,
  complete frames from one trusted source generation.
- [ ] Prove recovery isolation. A failed transfer must leave no visible
  state, even if a later candidate succeeds using the same storage. A
  successful import must match the selected trusted donor after expiry.
- [ ] Separate safety from progress. State which scheduling, bandwidth,
  retention and clock assumptions let a subscriber eventually catch up.
