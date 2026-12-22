# Single-writer scaling on Linux loopback

For the current broker, see [Why the broker uses poll](#why-the-broker-uses-poll).
Earlier measurements predate mandatory in-stream recovery. The original inline
baseline bypassed the outbound queue. Today the default runs one worker
inline, and `IO_WORKERS=4` runs four dedicated outbound threads. The commands
below exercise the current code with the historical workloads.

The first limit under sustained fanout was the CPU cost of sending to every
subscriber. At 64 active readers and 1 KiB values, the broker delivered about
1.78 million subscriber updates per second from 27,767 publications per second.
At 256 readers it delivered 1.67 million updates per second. The writer used
essentially a full core in both cases.

## Run the baseline workload

Run from the workspace root on Linux. The [Rust driver](../examples/scale.rs)
starts a fresh release broker per case on ephemeral loopback ports.

```sh
cargo build --release --bin hermes-broker --example scale
target/release/examples/scale
# Single case arguments are value bytes, readers, batch size, milliseconds and mode.
target/release/examples/scale 1024 256 64 4000 live
target/release/examples/scale 1024 4 64 600 stall
target/release/examples/scale 1024 0 64 600 storm
```

The [three sweeps](scale.csv) ran on a Ryzen 7 4800HS with 16 logical CPUs,
Linux 6.13.5 and Rust 1.98.0. Each case warmed up for eight batches and ran
for 600 ms. One publisher repeatedly replaced the same 64 four-byte keys
and waited for all 64 replies before sending again. Each live reader ran on
its own thread, checking sequence, key and payload through a final marker.
Rates include time to drain and join those readers. CPU comes from the
broker thread's Linux schedstat runtime. Client CPU is separate but shares
the machine. These are local results with a small hot key set.

| Readers | 64 B puts/s | 1 KiB puts/s | 4 KiB puts/s | 1 KiB CPU | 1 KiB batch ACK p99 |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 913,753 | 656,153 | 344,789 | 62% | 0.18 ms |
| 1 | 804,299 | 443,072 | 212,059 | 68% | 0.19 ms |
| 4 | 556,956 | 299,526 | 101,715 | 83% | 0.33 ms |
| 16 | 245,159 | 95,728 | 30,351 | 96% | 1.00 ms |
| 64 | 72,134 | 27,767 | 8,154 | 100% | 3.04 ms |
| 256 | 16,572 | 6,532 | 1,948 | 100% | 12.00 ms |

Each column shows the median of three runs. The p99 measures time from
starting the batch send to receiving its last reply. At 256 readers the
1 KiB runs had just 59–72 batches each. A four-second check with 459 batches
gave 7,301 puts/s and 10.54 ms p99. With few readers, one batch in flight
leaves the broker idle between requests, so those rates are lower bounds
on maximum ingestion capacity.

## Backpressure and joins

- Four additional readers stopped consuming immediately after Ready.
  Four healthy readers continued at 263,564 puts/s against 299,526 without
  stalled peers. All healthy readers verified every update. The ring can
  disconnect stalled peers during a run.
- With 4,096 preloaded keys and 1 KiB values, 16 clients each connected four
  times and read through Ready. All 64 joins per run validated the snapshot
  order and key coverage. Median throughput fell from 627,327 to 424,066
  puts/s over the full case. During the burst, batch ACK p99 reached 2.91 ms
  versus 0.19 ms for the preloaded control. Only 53–55 batches overlapped
  per run. The median of the slowest individual joins was 34 ms.
- At 64 readers, increasing the batch from 64 to 256 lifted throughput from
  28k to 35k puts/s but increased batch ACK p99 from 2.9 to 8.2 ms. These
  are means of two one-second runs at each size, including a reverse sweep.

## Where the CPU went

A separate four-second perf recording sampled user cycles at 1,999 Hz
with 64 readers. Kernel profiling was restricted and many samples lacked
symbols. For attribution, a temporary build measured thread CPU time
across phases of the loop with CLOCK_THREAD_CPUTIME_ID. The uninstrumented
rates above exclude those timers.

| Readers | Subscriber dispatch and writes | Poll syscall | Publisher I/O, decode, storage and ring |
| ---: | ---: | ---: | ---: |
| 4 | 57% | 8% | 22% |
| 16 | 78% | 4% | 8% |
| 64 | 87% | 2% | 3% |
| 256 | 86% | 2% | 1% |

These approximate shares include kernel CPU charged to the broker. The
remainder covers preparation of the poll set, timers, expiry, admission
and snapshot handling. During a separate 100 ms reconnect case, subscriber
dispatch took about 87% and snapshot staging about 2.5%.

## Temporary architecture experiments

Two 800 ms runs per configuration used 1 KiB values and 64 puts per batch.
Each comparison used its own control. The experimental builds are separate
from the repository broker and the reproducible baseline above.

| Active readers | Single loop puts/s | Two outbound workers | Four outbound workers |
| ---: | ---: | ---: | ---: |
| 4 | 236,192 | 182,879 | 225,959 |
| 16 | 101,983 | 114,310 | 133,706 |
| 64 | 28,376 | 40,344 | 55,178 |
| 256 | 6,933 | 10,100 | 13,426 |

The writer copied each contiguous live chunk once, shared it across fixed
socket groups and waited for all groups before advancing the readers. The
workers used extra cores. This assumes healthy readers at identical positions.
A slow group could stall the writer, so this design is unsuitable for production.
A follow-up should bound queued bytes, isolate stalled sockets, and test
rejoins and ring overrun before adopting workers.

A level-triggered epoll experiment updated interests as sockets switched
between idle and writable. It averaged 29,668 puts/s at 64 readers against
31,738 for poll. It also trailed at 16 and 256. Nearly every reader needed
each update. A [later experiment](#why-the-broker-uses-poll) tested
edge-triggered epoll under both active and idle workloads.

## Paced 4 KiB broadcasts

Run these in a subshell on Linux. Each broker and load generator needs room
for 10,000 sockets. The higher descriptor limit applies only to the subshell
and its children.

```sh
(
  ulimit -Sn 16384 || exit 1
  for rate in 50 100 1000; do
    target/release/examples/scale paced 4096 1000 "$rate" 6
  done
  for rate in 5 10 100; do
    target/release/examples/scale paced 4096 10000 "$rate" 6
  done
)
```

The publisher sends one 4,096-byte value on a four-byte key at each scheduled
interval. It reads replies on a separate thread. Every subscriber receives
every update. Eight client threads verify sequences, keys and values in
socket groups. The completion time for a publication is the last verification
across those groups, including client scheduling and processing. The test
starts after all readers receive Ready. Each row is a single six-second run.

| Readers | Puts/s offered | Payload target | Verified by 6 s | CPU | Median to all | Extra drain time |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 | 50 | 204.8 MB/s | 300/300 | 70% | 12.8 ms | 0 |
| 1,000 | 100 | 409.6 MB/s | 598/600 | 100% | 21.3 ms | 9 ms |
| 1,000 | 1,000 | 4.096 GB/s | 3,160/6,000 | 100% | 2.71 s | 5.31 s |
| 10,000 | 5 | 204.8 MB/s | 30/30 | 95% | 174 ms | 0 |
| 10,000 | 10 | 409.6 MB/s | 58/60 | 100% | 273 ms | 170 ms |
| 10,000 | 100 | 4.096 GB/s | 241/600 | 100% | 4.44 s | 8.29 s |

All replies succeeded and all deliveries eventually verified. CPU covers
the send window and any drain. Payload targets exclude keys and framing.
At 10,000 readers even five updates per second left little CPU headroom.
No fixed capacity guarantee follows from these short loopback tests.
[Raw timings](paced.csv) include publisher ACKs and all-reader latencies in
microseconds. The two lowest rates used smaller connection bursts during
setup. All six timed runs began with the full set of subscribers ready.

## Shared batches on outbound workers

These initial measurements predate [worker backpressure](#worker-backpressure).

The broker now supports [optional outbound threads](../README.md#outbound-workers).
This implementation uses independent socket positions and bounded queues.
It replaces the experimental lockstep approach for these measurements.

```sh
cargo build --release --bin hermes-broker --example scale
(
  ulimit -Sn 16384 || exit 1
  IO_WORKERS=4 target/release/examples/scale paced 4096 1000 1000 6
  IO_WORKERS=4 target/release/examples/scale paced 4096 10000 100 6
)
```

Median time in milliseconds until every client verified a 4 KiB publication
in one six-second loopback run per configuration. The 10,000-reader inline
results come from [the earlier single-thread run](paced.csv). The 1,000-reader
inline cases were rerun alongside the workers. CPU in the [raw results](workers.csv)
sums all broker threads, with 100% representing one logical CPU.

| Readers | Puts/s | Inline | 2 workers | 4 workers | 8 workers |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 | 100 | 24.7 | 7.2 | 6.4 | 4.9 |
| 1,000 | 1,000 | 2,897 | 40.5 | 7.9 | 9.6 |
| 10,000 | 10 | 273 | 65.8 | 52.1 | 43.5 |
| 10,000 | 100 | 4,435 | read timeout | 134.9 | 91.9 |

Four workers were a useful starting point for the heavier cases. At
1,000 readers and 1,000 puts/s, batch size one, p99 delivery was 12 ms
with four workers and 219 ms with eight. At 10,000 readers and 100 puts/s,
four workers completed 587 of 600 broadcasts inside the window and finished
the rest in 108 ms. Eight completed 574 and drained in 164 ms. The two-worker
case failed client verification with a read timeout. The driver cannot
attribute that timeout to a specific queue or socket.

At the lower rates, four workers verified all 300 broadcasts to 1,000 readers
at 50 puts/s and all 30 broadcasts to 10,000 readers at 5 puts/s inside the
window. The four-worker broker used 119% and 126% CPU respectively, versus
70% and 95% for the earlier inline runs. Extra cores buy latency here.
These short tests share hardware with the clients and do not establish
long-term throughput limits.

## Worker backpressure

The writer now retries from each worker's ring position. Workers can have
one data batch outstanding each. At least one socket must catch up before
the worker requests the next chunk. The test driver accepts `IO_QUEUE` to
override the broker's default queue and history depth of 64.

```sh
cargo build --release --bin hermes-broker --example scale
(
  ulimit -Sn 16384 || exit 1
  IO_WORKERS=4 IO_QUEUE=1 target/release/examples/scale paced 4096 1000 100 6
  IO_WORKERS=2 target/release/examples/scale paced 4096 10000 100 6
  IO_WORKERS=4 target/release/examples/scale paced 4096 10000 100 6
)
```

[Six-second loopback checks](backpressure.csv) with 4 KiB values.
The last column measures time to finish delivery after the send window.

| Workers | Queue | Readers | Puts/s | Verified by 6 s | Median to all | Extra drain |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | 1 | 1,000 | 100 | 600/600 | 7.0 ms | 0 ms |
| 2 | 64 | 1,000 | 1,000 | 5,953/6,000 | 40.4 ms | 34.3 ms |
| 4 | 64 | 1,000 | 1,000 | 5,991/6,000 | 7.9 ms | 6.7 ms |
| 2 | 64 | 10,000 | 50 | 291/300 | 182 ms | 123 ms |
| 2 | 64 | 10,000 | 100 | read timeout | — | — |
| 4 | 64 | 10,000 | 100 | 588/600 | 116 ms | 103 ms |

All successful runs verified all sequences after draining. In the failed
case a client timed out reading sequence 172. Each client thread checks
a group of sockets in order, so a delayed socket can also delay reads on
other connections. This run does not isolate a cause for the timeout.
The deterministic FIFO test separately forces a full queue, checks that
a second worker keeps receiving, then drains the first without another
publication. A ring overrun still requires the affected worker to rejoin.

## Why the broker uses poll

Keep `poll` for the current broadcast workload. Every live subscriber needs
each update, so workers visit every socket even when the kernel tracks
readiness for them. With `poll`, a worker can stop at its byte budget and
check readiness again next turn. Edge-triggered epoll requires the worker
to remember which sockets can still make progress.

We tested that tradeoff at commit `2578d2b` on Linux 6.13.5, x86-64, Ryzen 7
4800HS. A temporary prototype changed only outbound readiness. It registered
each live socket once with `EPOLLET`, kept it writable across short writes
and budget limits, and cleared that state on `WouldBlock` until the next
writable event. Both versions scanned peers and used the same retry interval.
The writer still used `poll` for publishers, joins and recovery. This test
did not measure Mio, Tokio or a design that skips idle peers entirely.

### Active delivery

The [per-run data](poll-vs-epoll.csv) covers four paired rounds on loopback,
alternating which version ran first. Each value below is the median of
four runs. The [driver](../examples/scale.rs) validated sequence, key and
4 KiB value at every subscriber.

With 64 readers and one inline worker, unpaced batches of 64 over 1.5 seconds
delivered **9,117 puts/s with poll and 9,178 with epoll**. The 0.7% difference
was smaller than the variation between runs. In a separate unpaced trial
with four workers, both versions sent `Resync` to all 64 readers. The driver
requires uninterrupted delivery, so those trials yielded no throughput result.

For paced traffic, the table shows the median time per publication until
**all readers** verified it. One worker ran inline. Four ran on dedicated
threads. The 1,000-reader runs lasted three seconds and the 10,000-reader
runs lasted two seconds, plus time to drain outstanding updates.

| Readers | Puts/s | Workers | poll | Edge-triggered epoll |
| ---: | ---: | ---: | ---: | ---: |
| 1,000 | 100 | 1 | 13.12 ms | 10.76 ms |
| 1,000 | 100 | 4 | 6.57 ms | 6.45 ms |
| 10,000 | 10 | 1 | 241.43 ms | 230.47 ms |
| 10,000 | 10 | 4 | 40.69 ms | 43.06 ms |

All paced runs delivered every publication. The inline worker needed extra
drain time at 10,000 readers. Four workers finished within both publishing
windows with either API. These short runs show no consistent advantage
for edge-triggered epoll across worker counts.

### Idle connections

With 4,096 subscribers connected through Ready and no publications, broker
CPU fell from **1.84% to 0.13% of one core**. We measured two three-second
samples per API with one inline worker, reversing the order for the second
pair. Revisit epoll if idle CPU becomes material or selective subscriptions
let workers skip most sockets on each update.
