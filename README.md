# Hermes

Hermes is an in-memory message queue for the **latest value of each key**.
A reader starts with a snapshot, then follows ordered changes.

Use it when a reader can miss intermediate updates and recover by reading
the current state. For example, a dashboard can reconnect and show the
latest reading from each sensor.

```text
Writer       put A=1   put A=2   put B=3   delete A   put B=4
Sequence        1         2         3          4         5
                                    ↑
                              reader joins

Reader       A=2   B=3   Ready(3)  →  delete A   B=4
             └──── snapshot ────┘     └── live ────┘
```

## How it works

- The [log](hermes-core/README.md) holds one live value per key. Writes
  that exceed capacity fail without evicting other keys.
- A bounded history buffer holds recent puts and deletes. A [rolling snapshot](hermes-core/TOPIC.md#rolling-snapshot)
  scans the log in steps and replays changes made during the scan.
- Each reader advances independently. If unread bytes fall out of history,
  the reader starts again with an empty map and a fresh snapshot.
- Values expire at absolute Unix deadlines. Each subscriber advances its own
  clock, even when idle.

**Hermes is a work in progress.** Acknowledgements cover RAM only.
Restarting the process loses the topic.

## Try it

On Linux, run the [self-contained demo](hermes-broker/examples/demo.rs).
It starts the broker, publishes a batch and follows the topic with two
independent subscribers over loopback TCP.

```sh
cargo run -p hermes-broker --example demo
```

Both subscribers receive the latest value of `a`, then a live put and a
delete. The demo checks both subscribers and exits.

On Linux, start the [single-writer TCP broker](hermes-broker/README.md)
on loopback ports 7700 and 7701.

```sh
cargo run --release --bin hermes-broker
```

## Workspace

| Crate | Role |
|---|---|
| [hermes-core](hermes-core/README.md) | Storage and Sans-I/O pub/sub. `no_std`, no allocation, no unsafe code, no dependencies. The caller supplies buffers and time. |
| [hermes-client](hermes-client/README.md) | Bounded publisher batches, ordered replies and subscriber views. `no_std` with caller-owned storage. |
| [hermes-broker](hermes-broker/README.md) | Linux TCP server, single writer, outbound workers, examples and benchmarks. |

See the [storage contract](SPEC.md), [client contract](hermes-client/SPEC.md),
[broker contract](hermes-broker/SPEC.md), [topic guide](hermes-core/TOPIC.md)
and [wire format](hermes-client/README.md#wire-format).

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
