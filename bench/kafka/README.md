# Kafka comparison

Run from the repository root with JDK 21 (`JAVA_HOME` or Homebrew openjdk@21),
loopback ports 19092/19093 free and several GB of scratch space. The script
fetches the pinned Apache Kafka 4.4.0 binary distribution, checks its SHA-512,
starts a fresh native KRaft broker, and removes its data on exit. Broker logs,
configuration and results stay under `target/kafka-bench/run.*`. No Docker or
Rust dependencies. The client and broker run on the same host. Run benchmarks
sequentially, not concurrently.

```sh
bench/kafka/run.sh 2 500                          # smoke test
STAGE_SECONDS=20 bench/kafka/run.sh 300 4000 5000 6000
STAGE_SECONDS=20 bench/kafka/run.sh 300 500 7000  # expected latency failure
ARENA_BYTES=1200000000 STAGE_SECONDS=20 cargo run --release -p hermes-demo --example load -- 300 4000
```

Arguments: reader count, then offered publications/s for each stage (default
300, 500). Each stage lasts `STAGE_SECONDS` (default 5) plus drain. A stage
fails after reporting if any delivery takes at least one second. For the
original aggressive cleaner run use `DIRTY_RATIO=0.02` (default 0.15).

## What matches

One ordered topic, one producer, 300 independently assigned readers. No consumer
group balancing, commits, TLS or compression. Preload 300,000 unique 8-byte keys
and 3,326-byte values, then verify every reader consumed the entire initial set.
Only then start the clock. Each write replaces key `(i * 7919) % 300000`.
Check offsets, key order and value lengths. Latency is scheduled publish time
to consumer decode across all readers; the publisher stamps each value with a
monotonic deadline. Wait for all acknowledgements and readers before the next
stage. A growing drain time matters even when p99 passes.

## What differs

Kafka has one partition, RF=1, `acks=1`, no retries or idempotence. It appends
to a filesystem-backed log without per-record fsync. Hermes is RAM-only. Kafka
uses its Java clients, four broker network threads and eight I/O threads; Hermes
uses Rust clients and a single broker worker plus an acceptor. This measures
whole systems including clients, not CPU-normalized broker speed. The Kafka
producer batches up to 128 KiB with 5 ms linger; consumers request 32 KiB with
10 ms maximum wait and fetch up to 1 MiB per partition. Kafka can buffer more
publisher work; use scheduled latency, not just the time to enqueue sends.

`cleanup.policy=compact`, 32 MiB segments and a 10 s minimum compaction lag keep
recent writes available to live readers. The 15% dirty threshold reduces rewrite
churn compared with 2%. Confirm actual discarded records in `logs/log-cleaner.log`.
Kafka may return older versions on a later replay. This test starts from unique
keys and does not measure a churned cold start, TTL expiry or failover. Expiration
is beyond the test window on Hermes; Kafka has no per-message TTL here.

## Observations (macOS arm64, OpenJDK 21.0.11, 20 s stages)

| Kafka offered/s | deliveries | p50 ms | p99 ms | max ms | drain s |
|---:|---:|---:|---:|---:|---:|
| 500 | 3,000,000 | 11.26 | 21.24 | 38.79 | 20.011 |
| 4,000 | 24,000,000 | 23.85 | 52.33 | 109.32 | 20.034 |
| 5,000 | 30,000,000 | 43.71 | 581.07 | 607.73 | 20.039 |
| 6,000 | 36,000,000 | 328.16 | 862.64 | 909.30 | 20.916 |
| 7,000 | 42,000,000 | 2093.40 | 4317.82 | 4364.95 | 24.379 |

Two fresh runs as above, with initial replay in 39.657 s and 38.765 s. The
first run's cleaner reported 14.5–16.7% fewer messages on passes over updated
segments. Before [single-worker batching](../../README.md#single-worker-batching-macos-arm64-release), at 4,000/s Hermes with its normal 1.2 GB arena and the load driver's
16 MiB ring verified 24 million deliveries in 21.762 s (p50 742.12 ms,
p99 1724.60 ms, max 1747.15 ms). These are single observations, not sustained
capacity guarantees or a claim of globally optimal Kafka settings.
