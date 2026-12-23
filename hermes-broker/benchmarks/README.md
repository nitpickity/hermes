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

## Client and transport

Run the [transport test](../tests/resurrection/transport.rs) on a quiet
Linux host. Set `HERMES_BASELINE` to an absolute path to a pre-change
broker binary to include the handoff comparison.

```sh
cargo test --release -p hermes-broker --all-features --test resurrection transport::compare -- --ignored --nocapture
```

One publisher waits for the acknowledgement and all 16 raw readers to
verify each 4 KiB update. The test warms up for 32 updates and samples
2,048. Random uses a buffer from the OS, reused for each independent frame.
The loopback interface counter includes requests, replies and TCP overhead,
including any unrelated traffic. CPU is summed broker thread time per
update. RSS is the increase in resident memory from one reader through
warm-up, divided by additional readers. It includes shared costs and
allocator effects. Use the [sizing rules](../README.md#sizing) for bounds.

These are medians of three release runs on one Linux host. The last three
columns measure p99 latency from starting a put to its reply, first reader,
and last reader, respectively.

| Mode | Payload | Traffic MiB/s | Bytes/update | CPU µs/update | RSS KiB/reader | ACK µs | First µs | All µs |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Plain | Repeated | 194.0 | 71,843 | 203 | 4.8 | 387 | 401 | 527 |
| Plain | Random | 192.3 | 71,843 | 206 | 4.8 | 407 | 427 | 556 |
| Zstandard | Repeated | 6.2 | 2,360 | 193 | 14.9 | 382 | 394 | 532 |
| Zstandard | Random | 179.4 | 72,013 | 218 | 10.7 | 435 | 456 | 597 |
| TLS | Repeated | 134.3 | 72,239 | 283 | 14.9 | 825 | 866 | 1,234 |
| TLS | Random | 129.4 | 72,239 | 297 | 14.7 | 784 | 815 | 1,198 |
| TLS + Zstandard | Repeated | 6.1 | 2,730 | 233 | 25.1 | 641 | 677 | 1,043 |
| TLS + Zstandard | Random | 129.6 | 72,383 | 289 | 21.1 | 887 | 929 | 1,316 |

Adding four stalled readers to the plain repeated case gave 3.8 KiB per
reader both before and after the transport changes. Publisher p99 went
from 390 to 394 µs and first-reader p99 from 403 to 406 µs. With random
data those pairs were 377 to 352 µs and 388 to 364 µs. The reply measures
the writer round trip including scheduling. These small differences vary
between runs. None justified changing who owns a lagging reader's suffix.

The [worker test](../src/broker/workers.rs) counted one compression call
for a single batch shared by 1, 4 and 16 aligned workers. Readers in the
same worker borrow the same bytes. Individual catch-up uses separate frames.
