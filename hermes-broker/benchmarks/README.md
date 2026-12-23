# Linux loopback benchmarks

Run the [scaling driver](../examples/scale.rs) from the workspace root.
Each case starts a fresh broker on ephemeral ports and prints CSV to
stdout. The broker and load generator share the machine. CPU counts all
broker threads, with 100% representing one logical CPU.

```sh
cargo build --release --bin hermes-broker --example scale
target/release/examples/scale
```

## Batched writes

Pass value bytes, live readers, puts per batch, duration in milliseconds
and a mode. The publisher waits for all replies before the next batch.
Latency measures the time to acknowledge the whole batch.

```sh
target/release/examples/scale 1024 64 64 1500 live
target/release/examples/scale 1024 4 64 600 stall
target/release/examples/scale 1024 0 64 600 preload
target/release/examples/scale 1024 0 64 600 storm
```

- `live` measures delivery through a final marker, including drain time.
- `stall` adds four readers that stop consuming after Ready.
- `preload` starts with 4,096 keys.
- `storm` adds 16 concurrent clients to the preloaded case. Each requests
  four full snapshots and checks key coverage through Ready.

## Paced broadcasts

Pass value bytes, readers, puts per second and duration in seconds.
Compare inline delivery with [outbound workers](../README.md#outbound-workers).
Set `IO_QUEUE` to change the queue and history depth per worker.
Allow enough file descriptors for the sockets in each process.

```sh
target/release/examples/scale paced 4096 1000 100 6
IO_WORKERS=4 target/release/examples/scale paced 4096 1000 100 6
```

Compare publisher acknowledgement latency with the time until every
reader verifies a publication. Check how many broadcasts complete inside
the publishing window and how long the rest take to drain.

The live and paced checks require every publication to arrive. Hermes
can [skip superseded puts](../../hermes-core/TOPIC.md#history-and-lag),
so a sequence gap can fail these checks even when the reader converges.
