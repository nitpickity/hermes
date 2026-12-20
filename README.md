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
- A bounded byte ring holds recent puts and deletes. A [rolling snapshot](hermes-core/FANOUT.md#rolling-snapshot)
  scans the log in steps and replays changes made during the scan.
- Each reader advances independently. If the ring overwrites unread bytes,
  the reader starts again with an empty map and a fresh snapshot.
- Values expire at absolute Unix deadlines. Each replica advances its own
  clock, even when idle.

**Hermes is a work in progress.** Acknowledgements cover RAM only.
Restarting the process loses the topic.

## Try it

Run a publisher and two subscribers over local TCP with Rust and Cargo.

```sh
cargo run -p hermes-demo
```

Both subscribers receive the latest value of `a`, then a live put and a
delete. The demo checks the frames and exits.

On Linux, start the [single-writer TCP broker](hermes-demo/BROKER.md)
on loopback ports 7700 and 7701.

```sh
cargo run --release --bin hermes-broker
```

## Workspace

| Crate | Role |
|---|---|
| [hermes-core](hermes-core/README.md) | Storage and Sans-I/O replication. `no_std`, no allocation, no unsafe code, no dependencies. The caller supplies buffers and time. |
| [hermes-demo](hermes-demo/README.md) | TCP example. Owns the sockets, clock, buffers and writer loop. |

See the [storage contract](SPEC.md), [fanout guide](hermes-core/FANOUT.md)
and [wire format](hermes-demo/README.md#wire-format).

## Check the workspace

```sh
cargo test --workspace --all-targets
cargo clippy --workspace --all-targets -- -D warnings
```

The TCP tests use loopback sockets. The [replication simulations](hermes-core/tests/simulation.rs)
use explicit time and byte budgets. Run the longer convergence matrix separately.

```sh
cargo test --release -p hermes-core --test simulation convergence_matrix -- --ignored
```
