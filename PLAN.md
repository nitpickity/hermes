# Hermes implementation status

## Storage

The [log](hermes-core/README.md) stores one current value per key. A
caller supplies slots, an allocator and a limit on live key and value
bytes. One block holds each nonempty pair. Publication order lives in
the slot links. Replacing a key leaves other payloads in place.

The [storage contract](SPEC.md) defines an upper bound. An allocator
can reject a write before the logical limit. A failed write preserves
the live entries, ordering, sequence and subscription stream.

The workspace uses Rust 1.100. The three libraries build with `core`
alone. The Linux executable supplies a [bounded jemalloc arena](hermes-linux/src/arena.rs).
Its slot table, history, subscriber snapshots and connection buffers
have separate budgets.

## Delivery

- The [topic](hermes-core/TOPIC.md) combines a rolling snapshot, bounded
  replay, a Ready marker and ordered live updates.
- The [client](hermes-client/SPEC.md) tracks ordered publisher outcomes
  and exposes one subscriber map after Ready.
- The [broker](hermes-broker/README.md) manages publisher and subscriber
  sessions independently of sockets and clocks.
- The [Linux host](hermes-linux/README.md) drives one writer over TCP.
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
cargo test -p hermes-broker --test flows
cargo test -p hermes-linux --lib
```

## Optional persistence

The broker acknowledges changes in RAM. It starts empty on restart.
The host can record snapshots, ordered mutations and absolute expiry
deadlines. Durable commit would require a separate acknowledgement.

## Formal verification

The [structural tests](hermes-core/src/log/tests.rs), [reference map](hermes-core/tests/storage.rs)
and [allocator tests](hermes-core/tests/allocator.rs) check bounded cases.
The [client model](hermes-client/tests/state.rs) and [host checks](hermes-linux/SPEC.md#evidence)
exercise delivery and failure handling. They do not prove memory safety,
panic freedom, or correctness for all inputs and thread schedules.
