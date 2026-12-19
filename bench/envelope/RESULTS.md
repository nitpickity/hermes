# Performance envelope v1

[Protocol](../../BENCHMARKS.md) · [Reproduce](README.md) · [Raw captures](raw/) · [TCP](tcp.csv) · [Isolated](micro.csv) · [Experiments](experiments.md)

**The near-full arena is Hermes's sharpest cliff.** At 10k keys, fixed 128-byte
values, baseline replacements fell from 7.82M/s at 75% occupancy to 625k/s at
99% and 17.7k/s at exact fit. Tracking live bytes removed a redundant traversal,
not the underlying O(live bytes) move. Exact fit still managed only 30.6k/s
in the counter trial. Leave arena headroom. At 99%, rare packs also make p99
misleading: baseline median-of-maxima was 908 µs versus p99 below 1 µs.

**Kafka advantages:** in the 20k/s 1 KiB probe Kafka's worst delivery was
45.71 ms vs 63.75 for Hermes, despite a worse p99 (23.83 vs 6.00). The probe
failed to overload either system. On the 1 GB case Kafka broker peak RSS was
1,778 MiB vs Hermes 2,105 MiB. This excludes page cache outside RSS. Kafka
also writes a recoverable log; Hermes loses acknowledged state on process loss.

## Matched TCP baseline

Apple M3 Pro, 12 CPUs, 36 GiB, macOS 27.2.1, Java 21, Kafka 4.4.0. Both brokers
used the same scheduler and validator. All 100,495,000 live deliveries verified
across 44 stages. At 4k/s, 1 KiB, 300 readers, both achieved >99.6% of linear
scaling relative to one reader. That is **offered-load limited**. The lines
nearly coincide; p99 separates them. At 100 readers three trials ranged from
2.18–2.22 ms Hermes and 13.44–14.24 ms Kafka. Four publishers at the same
aggregate rate yielded 2.27 and 15.11 ms respectively.

![Payload scaling](MB_s.svg)
![Latency scaling](p99.svg)

| 100 readers, 4k/s | Hermes p99 ms | Kafka p99 ms |
|---|---:|---:|
| 64 B | 2.18 | 18.72 |
| 1 KiB | 2.18 | 13.61 |
| 8 KiB | 2.73 | 12.87 |

Only the original 300k-key, 300-reader Kafka 6k/s stage crossed the frozen 1%
drain-overrun guard: 5.985 s for 5 s offered, 5,013 writes/s achieved vs Hermes
5,981. This is **not** a capacity estimate. Whole-case broker CPU seconds were
124.44 vs 42.52; clients 345.97 vs 61.40. Client peak RSS 7,560 vs 303 MiB.
These include startup and bootstrap, Java allocation, decoding and GC. Short
cases pay disproportionate startup costs. The fixed Kafka settings target
throughput. In a separate [no-linger control](raw/latency), Kafka beat Hermes
on one-reader median at 4k/s (0.20 vs 0.73 ms); p99 was 4.49 vs 1.41 ms.
At 100 readers Kafka p99 worsened to 28.13 ms, broker CPU to 47.27 s vs 15.9 s
baseline median. There is no single optimal fetch policy.

## Where the cost goes

![Key scaling](keys.svg)
![Arena occupancy](occupancy.svg)
![Distribution](copy.svg)

Lookup fell from 23.94M/s at 1k keys to 3.21M/s at 1M. Cache effects are
plausible, not proven. Fixed 50k updates do not force a pack in the largest
arenas; the key sweep mixes working-set and packing frequency. Reserved/live
at 75% occupancy ranges from 2.53× for 32 B to 1.35× for 4 KiB. The hot set
improved baseline replacements to 11.44M/s vs 7.82M uniform; mixed lengths
reached 3.60M/s. Mixed changes both size and variance.

For 100 readers and 64 KiB, copying cost ~96× the cursor-only broadcast time.
Aggregate copied bytes plateau around 100 GB/s, not a network measurement.
With ten stalled readers only 90 buffers get copied; every lag check fired.
The stall control tests detected loss, not sustained socket fairness.

## Decision

Kept two scalars per log: a live-byte count and a conservative next deadline.
Paired replacement gains at 99% were 1.76× and 1.69×, churn 1.25× and 1.15×.
The deadline skips empty sweeps; simultaneous expiry still scans and unlinks.
Rejected a narrower fast path. See [negative controls](experiments.md).
The first final-build TCP checks looked worse: original 6k p99 18.60 vs
10.49 ms. Reversing order gave 17.79 vs 20.52 ms. Three more alternating
four-publisher pairs at 4k/s gave median p99 3.47 vs 3.55 ms, but at 500/s
4.83 vs 4.47 ms. No throughput risk flag in these checks. The storage gains
don't establish a general network gain. No new workers or dependencies.

Short local trials do not establish WAN, endurance, failover, growing keyspace,
or concurrent bootstrap capacity. Eliminating the full-pack cliff entirely
would require reconsidering physical order, indirection or reserved capacity;
that tradeoff merits a separate design decision.

## Follow-up: overload and paced TCP readers (v2)

**Kafka kept all ten severely lagging consumers. Hermes disconnected all ten.**
With 2,000 writes/s for 10 s, 100 readers and 8 KiB values, ten clients limited
application reads until second ten. Remaining clients verified every record.

| Slow cap | Healthy p99 ms Hermes / Kafka | Slow recovery Hermes / Kafka |
|---|---:|---|
| No cap | 2.57 / 11.06 | all 100 current after drain |
| 1,500/s | 2.55 / 16.47 | 10/10 within 82 ms / 10/10 within 93 ms |
| 500/s | 2.43 / 11.21 | 0/10 / 10/10 within 220 ms |

Hermes EOF arrived 6.012–6.024 seconds in, after 3,006–3,012 records. That is
when clients observed EOF, not when eviction occurred. The nominal deficits
were 41 MB and 123 MB per slow reader vs a 64 MiB ring plus transport buffers.
No automatic reconnect was attempted: a replacement map would restore state,
not lost events. Kafka used a 60 s minimum compaction lag. Healthy latency is
not a like-for-like load comparison once ten sockets drop. The 90 healthy
readers still verified 1.8M deliveries per paced stage. [Outcomes](slow.csv)

### Saturation brackets, 8 KiB values

Each cell is last on-schedule → first growing-backlog **offered writes/s**.
Parentheses give achieved writes/s including drain at the overloaded point.

| Readers | Hermes | Kafka |
|---:|---:|---:|
| 10 | 30k → 100k (61,584) | 30k → 100k (40,913) |
| 100 | 10k → 20k (13,807) | 3k → 10k (6,439) |
| 300 | 3,300 → 6,600 (4,648) | 1,000 → 3,300 (2,101) |

![Overload goodput](saturation.svg)
![Scheduled backlog by second](queues.svg)

At 300 readers and 3,300/s both producers submitted 33,000 records on time.
Kafka's mean delivery deficit grew from 0.735 s at second two to 3.628 s at
second ten, while Hermes stayed near 0.011 s. Kafka sends are buffered, not
acks. In contrast at 6,600/s Hermes had only submitted 47,243 of 66,000 writes
by second ten. Most of that deficit was already visible at the producer. At
10 readers both producers slipped at 100k/s. The smaller aggregate rate there
cannot be attributed solely to fanout. These are broad observed brackets,
not precise ceilings, and the first-overload points differ across engines.

[Protocol](FOLLOWUP.md) · [Stages and CPU/RSS](stages.csv) · [Per-second traces](ticks.csv) · [Raw](raw/v2/)

These are separate 10 s runs on the selected build, not replacements for v1.
128.8M healthy deliveries across 20 stages, 200 samples and 40 slow outcomes.
Every ramp stopped at its first overrun. The 60 s lag can defer compaction for
the entire run, and kernel/JVM buffering may hide application pauses. Resource
columns cover whole cases (including different numbers of stages); do not
compare them as CPU per delivery. One trial per point, no endurance inference.
