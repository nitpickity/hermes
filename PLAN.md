# Hermes

## Core v0.1

Freeze `hermes-core` features and public API. Reopen for correctness fixes or a demonstrated missing capability.
Keep `no_std`, caller-owned buffers, no allocation, no unsafe code and no external dependencies.

- [x] Implement [bounded storage](SPEC.md), expiry and failure-atomic writes.
- [x] Implement [rolling snapshots, replay and live delivery](hermes-core/TOPIC.md).
- [x] Review the public API. Keep delivery phases private. Stream current values, `Ready` and live updates through one subscription.
- [x] Test convergence, lag recovery and clock skew with [deterministic simulations](hermes-core/tests/simulation.rs).
- [x] Provide a [TCP demo](hermes-linux/examples/demo.rs) with shared snapshots.
- [x] Force snapshot allocation failure in the broker with a live reader and an active publisher. Reject the new join. Verify acknowledged data, continued delivery and a successful retry.

## Optional persistence

Research first. Keep the live log in RAM. Leave file I/O and sync policy to the host.

- [ ] Define RAM acceptance, durable acknowledgement and subscriber visibility. Specify the crash loss window for each policy.
- [ ] Prototype a sequential journal. Batch writes and syncs. Release durable acknowledgements only through the last successfully synced sequence.
- [ ] Bound pending journal bytes. Apply backpressure before losing unpersisted mutations. Test slow disks, full disks and sync failures.
- [ ] Define restart sequence semantics. Rebuild indexes without assigning new sequences to restored entries.
- [ ] Test interrupted writes, truncated journals and expiry during downtime. Verify recovery of all durably acknowledged effects.

### Research journal compaction

- [ ] Treat persistence as a subscriber. Use a [rolling snapshot](hermes-core/TOPIC.md#rolling-snapshot) to build journal B while writes continue to journal A.
- [ ] Save the snapshot head, logical time, entry sequences and absolute deadlines.
- [ ] Replay B through `Ready(N)`, then apply consecutive mutations from `N + 1`. Verify recovery against the live log at equal logical time.
- [ ] Catch B up through the switch sequence. Sync B and durably commit the switch before retiring A.
- [ ] Force ring overrun during compaction. Discard B and retry while A remains authoritative.
- [ ] Simulate crashes at each handoff step. Recover from A before the committed switch and B after it. Preserve all durably acknowledged effects.

## Research transport compression

Keep compression outside `hermes-core`. Use raw transport as the baseline.

- [ ] Compare raw and streaming Zstd on representative traffic. Include snapshots, live updates around 4 KiB, occasional 300 KiB values and rare 2 MiB values.
- [ ] Measure ingress and egress separately. Track wire bytes, broker CPU, buffer space and delivery latency as reader count grows.
- [ ] Prototype compressing the live stream once per shard. Share compressed bytes across readers. Measure the effect of flush frequency on latency and compression ratio.
- [ ] Test an independent Zstd frame starting at `N + 1` after `Ready(N)`. Verify fresh and recovering readers can join without prior compression history.
- [ ] Stall one reader until it falls out of retention. Verify the writer and other readers keep making progress while it rejoins.
- [ ] Decide whether bandwidth savings justify the CPU, memory and latency costs.

## Production client

- [x] Build a Sans-I/O client with caller-supplied buffers. Test a TCP adapter against `hermes-broker`.
- [x] Batch publications. Match acknowledgements in order. Report unknown outcomes after disconnect.
- [x] Rebuild a private view. Expose it at `Ready`. Apply consecutive updates and advance local time while idle.
- [x] Rebuild on `Resync` while keeping the previous view visible until `Ready`.
- [x] Specify [client guarantees](hermes-client/SPEC.md). Separate time advancement from applying frames and freeze unknown outcomes after invalid replies.
- [x] Check bounded subscriber traces against an independent map and test real topic delivery through resync and expiry.
- [ ] Automate reconnect with an empty view after disconnect, invalid order or failed application of an update.

## Production broker

Keep one shard and one writer. The [demo](hermes-linux/examples/demo.rs) runs the broker and two subscribers.

- [x] Extract the [Sans-I/O broker](hermes-broker/README.md) and drive it from the [Linux host](hermes-linux/README.md).
- [x] Set frame, ring, arena and slot limits at startup. Reject inconsistent limits and overflow before accepting writes.
- [x] Separate connection limits, receive buffer size and per-turn work budgets.
- [x] Use non-blocking I/O. Bound pending work and isolate stalled or failed connections.
- [x] Run the same outbound worker inline or on dedicated threads. Share immutable batches.
- [x] Recover lagged live readers with `Resync`, a fresh snapshot and `Ready` on the same connection.
- [x] Measure publication rate, acknowledgement latency and fanout on [loopback](hermes-linux/benchmarks/README.md).
- [ ] Measure reader lag and snapshot retries under sustained load.
- [x] Test graceful shutdown with outstanding acknowledgements.
- [x] Write the [broker contract](hermes-linux/SPEC.md). Keep the caller’s topic on I/O failure and preserve valid replies before malformed input.
- [x] Inject poll and socket failures and enumerate short writes, frame cuts and history wrap positions.
- [x] Enumerate short inline worker schedules after handoff. Check admission counts and byte delivery through loss and return.
- [ ] Extend bounded schedule checks to concurrent worker interleavings and shutdown.

## Before core publication

- [ ] Verify frame decoding on a 32-bit target. Check declared sizes at and above `isize::MAX`, including totals above `usize::MAX`.

### Formal verification

The first proof target is the public log API in `hermes-core`. The
[structural tests](hermes-core/src/log/tests.rs) and [reference model](hermes-core/tests/storage.rs)
provide bounded evidence. The following proof obligations remain open.

- [ ] State the supported target widths and assumptions about caller storage and time.
- [ ] Show that initialization establishes the [storage invariants](SPEC.md#storage-invariants), including when reusing buffers.
- [ ] Show that each successful mutation preserves those invariants and that rejected operations leave the observable state unchanged.
- [ ] Use the invariants to prove that public log operations cannot panic, including at capacity and sequence limits.

## Deferred scaling

- [x] Measure single-writer saturation before adding workers.
- [ ] Evaluate fixed logical partitions and client-side slot routing. Define per-partition ordering and reader progress.
- [ ] Test moving whole partitions between workers. Preserve the log, ring, readers and pending I/O across handoff.
