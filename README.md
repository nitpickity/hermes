# Hermes

Hermes is an in-memory publish/subscribe system for the **latest value of
each key**. A subscriber builds a complete view, then follows ordered changes.
For example, a dashboard can reconnect and recover the latest reading from
each sensor even if it missed intermediate readings.

All three libraries are **`no_std`** and use only Rust’s `core` and workspace
crates. The host supplies an [allocator](hermes-core/README.md#caller-provided-allocator),
metadata slots, time and transport. The total live key and value length is
**at most the configured byte limit**. Allocation can fail sooner.

```text
Writer       put A=1   put A=2   put B=3   delete A   put B=4
Sequence        1         2         3          4         5
                                    ↑
                              reader joins

Reader       A=2   B=3   Ready(3)  →  delete A   B=4
             └──── snapshot ────┘     └── live ────┘
```

## What Hermes guarantees

- **Accepted data stays live** until replacement, deletion or expiry. A
  rejected write changes neither the stored values nor the live stream.
  Running out of space never evicts another key.
- **`Ready(N)` marks a complete view through sequence N.** Later updates
  arrive in increasing order. The writer may skip a value already replaced
  or removed. Readers converge when caught up at the same logical time.
- **History is bounded.** If the reader loses a required reference or
  removal key the broker closes the stream. [Reconnect](hermes-client/README.md#subscribe)
  with the last sequence applied to an intact view of the same topic
  instance, or send zero for a fresh snapshot.
- **Expiry uses absolute Unix deadlines.** The host advances time even when
  idle. Expiry takes no new sequence. Readers with different clocks can disagree
  about which values are still live.

Acknowledgements confirm acceptance in RAM. A missing reply leaves the
outcome unknown. Restarting the Linux server loses the topic.

## Libraries

| Crate | Responsibility | Runtime dependencies |
|---|---|---|
| [hermes-core](hermes-core/README.md) | Bounded storage, expiry, ordered subscriptions and wire format | None |
| [hermes-client](hermes-client/README.md) | Publisher batches, acknowledgement tracking and subscriber views | `hermes-core` |
| [hermes-broker](hermes-broker/README.md) | Publisher and subscriber sessions, shared snapshots and live delivery | `hermes-core` |

The [Linux host](hermes-linux/README.md) adds TCP, allocation, clocks and
scheduling. Its CLI uses a [fixed jemalloc arena](hermes-linux/README.md#sizing).
Other hosts can supply their own allocator and transport.

## Correctness and verification

The [storage contract](SPEC.md), [client contract](hermes-client/SPEC.md)
and [Linux host contract](hermes-linux/SPEC.md) spell out the guarantees
and their assumptions. Tests compare storage and subscriber behavior with
independent reference models and exercise short writes, lag and recovery.

The [implementation status](PLAN.md) summarizes coverage and limits.

## Try it

Use Rust 1.100 or later. The workspace pins 1.100.0 via
[`rust-toolchain.toml`](rust-toolchain.toml). The Linux host and workspace
tests also need the jemalloc 5 shared library, `libjemalloc.so.2`.

Run the [socket-free broker and client](hermes-broker/examples/memory.rs)
with the system allocator.

```sh
cargo run -p hermes-broker --example memory
```

On Linux, run the [self-contained demo](hermes-linux/examples/demo.rs).
It starts the broker, publishes a batch and follows the topic with two
independent subscribers over loopback TCP.

```sh
cargo run -p hermes-linux --example demo
```

Both subscribers receive the latest value of `a`, then a live put and a
delete. The demo checks both subscribers and exits.

On Linux, start the [single-writer TCP broker](hermes-linux/README.md)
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
