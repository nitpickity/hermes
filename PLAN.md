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
can restore one trusted local view from an explicitly identified lifetime.
The host can record snapshots, ordered mutations and absolute expiry
deadlines. Durable commit would require a separate acknowledgement.

## TODO — graceful handover to consumers

- [x] Let trusted consumers opt in to keeping and exporting a consistent
  snapshot across disconnects, including absolute expiry deadlines.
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
