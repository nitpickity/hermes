# Reproducing envelope v1

See [the frozen protocol](../../BENCHMARKS.md) and [checksum](protocol.sha256).
Run serially from the project root. The recorded host is macOS arm64. Use
Python 3.10+, Rust 2024 edition, JDK 21, Bash and macOS `ps` and `/usr/bin/time`.
Leave TCP ports 7700/7701 and 19092/19093 free. Allow >12 GiB RAM and 5 GiB
scratch space. Use new result paths: captures never overwrite previous runs.

```sh
shasum -a 256 -c bench/envelope/protocol.sha256
mkdir -p target/replay/raw
bash bench/envelope/variants.sh
HERMES_BIN=target/base-daemon python3 bench/envelope/run.py target/replay/raw/tcp
MICRO_BIN=target/base-micro python3 bench/envelope/micro.py target/replay/raw/micro.csv
python3 bench/envelope/report.py target/replay
python3 bench/envelope/audit.py target/replay
```

For the supplied captures use `python3 bench/envelope/report.py` with no
argument. A full run starts with Kafka so its distribution and client jars are
available for both drivers. For a subset after setup, append names such as
`r1 r10 r100 r300`, optionally `--engine hermes` or `--engine kafka`. The
[Kafka launcher](../kafka/run.sh) checks a pinned binary distribution and
creates a fresh single-node KRaft cluster per case. First download needs network
access. Cases alternate engine order. All commands use release builds.

## Audit notes

* `run.py` invokes the **same** Java Load class for both servers; Hermes.java
  is the socket adapter. Platform threads, a monotonic scheduled timestamp,
  deterministic interleaved publisher IDs, exact per-publisher order and key
  checks. Java receives an entire value before measuring but doesn't compare
  every byte or retain replicas. The driver checks sequence/offset continuity,
  not a digest of global cross-writer interleaving. No producer retries. It
  checkpoints after all acknowledgements and consumer reports at each rate.
  Results include sample aggregation up to the drain timestamp but not sorting.
* One stage's rates depend on the previous stage's warmed caches and garbage.
  No discarded trials or claimed confidence intervals. Same-host tests share
  CPU, memory and TCP buffers. No physical NIC, TLS or compression. Logical
  goodput counts key and value once per verified delivery. Headers, replication,
  ack and fetch overhead excluded. `risk` means drain exceeded schedule by >1%.
* `ps` samples the broker and client processes roughly every 250–350 ms.
  CPU is the last observed cumulative user+system time and RSS the maximum
  observed resident set, per process across **the entire case**, including
  startup, bootstrap, both rates and some shutdown. Do not sum stage rows or
  infer steady-state CPU from these figures. The last interval can be missed.
  Separate peaks need not coincide. Hermes reserves a fixed arena on demand;
  JVM heap, committed pages and file cache are different things.
* Kafka batches for 5 ms and fetches 32 KiB or waits 10 ms. Hermes flushes
  live records directly, acknowledging each byte-status in order. Kafka uses
  its standard Java client and writes a single-replica log; Hermes
  reads directly into a reusable array and acks volatile memory. At small
  payloads the fetch wait can dominate Kafka latency. Five-second stages may
  finish before the 10 s minimum lag lets the cleaner reclaim anything. Initial
  keys are unique, so this is not a comparison of churned recovery times.
* `micro.py` launches each isolated case in a separate process, reversing order
  on the second pass. CPU and RSS cover all phases in that process, including
  setup and measurement vectors, repeated on each operation row. macOS time
  rounds CPU to 0.01 s; zero denotes below resolution. Operation timing includes
  clock overhead and key selection. Scan counts whole traversals and logically
  referenced bytes, not forced full payload copies. Mixed writes cycle sizes
  independently of random keys. Reserved amplification is arena + slot bytes
  divided by initial live bytes (not RSS). Storm has one sweep per trial.
* A distribution sample is one complete broadcast of a preloaded slice. Each
  healthy reader replays an immutable ring position and advances by a batch;
  cursor-only does no payload copy. Copy and stall move the reported bytes
  to separate destination buffers. A withheld reader must report `Lagged`;
  this isolates memory cost, not real backpressure. Micro tables use component
  medians over three runs, including median of the maxima. Raw CSVs retain
  each trial and TCP logs retain each stage, not individual event traces.

`tcp.csv` reports the ratio of achieved write rates relative to one reader as
`reader_efficiency`. This is aggregate goodput divided by the linear expectation
at the **same offered rate**. A value near 1 means neither case built much
backlog, not that a 300-reader broker has the same saturation point as a
single-reader broker. The horizontal axes of all plots are categorical. The
100-reader point uses medians across the three matched trials.

### Follow-ups

Without `HERMES_BIN` or `MICRO_BIN`, the runners use the current checkout.
`variants.sh` reconstructs the initial engine and rejected alternative in a
temporary copy, checks baseline source hashes, and builds versioned binaries.

```sh
E=bench/envelope
python3 $E/paired.py target/base-micro target/counter-micro target/counter.csv
python3 $E/paired.py target/base-micro target/alternative-micro target/alternative.csv
python3 $E/paired.py target/counter-micro target/final-micro target/ttl.csv
LINGER_MS=0 FETCH_MIN=1 python3 $E/run.py target/latency r1 r100 --engine kafka
HERMES_BIN=target/final-daemon python3 $E/run.py target/final many original --engine hermes
```

The paired runner includes idle and staggered sweeps for output names containing
`ttl`. Alternate baseline/candidate order six times. Versions 0/1 are the first
and second binary respectively. `raw/paired.csv` and `confirmation.csv` test the
counter, `alternative.csv` the rejected shortcut, and `ttl*.csv` the deadline.
The frozen baseline includes the initial `many` smoke case (same parameters,
run first); subsequent rechecks are outside `raw/tcp`. `final` and `recheck-*`
include both follow-up cases; `base1..3` and `final1..3` the alternating runs.

### Follow-up v2 (current build)

After the baseline setup above, run the follow-up serially. The report and
audit automatically include `raw/v2` when present alongside the v1 captures.

```sh
python3 bench/envelope/run.py target/replay/raw/v2 --followup
python3 bench/envelope/report.py target/replay
python3 bench/envelope/audit.py target/replay
```

[Trace.java](Trace.java) samples per-reader counters without a shared increment.
`tick` fields: rate, second, elapsed ms, scheduled writes, returned producer
calls, healthy deliveries, least advanced healthy reader, slow deliveries.
Counters are sampled sequentially, not atomically. Pacing is per application
record, not socket throttling. Once released, readers may already have drained
some backlog by the tenth tick. `slow` fields: terminal status, records decoded,
ms since stage start. Healthy drain excludes slow recovery. No sampling clock
is used to derive delivery percentiles. Recovery is counted only with full
sequence validation. v2 uses the current build; v1 remains independently frozen.
