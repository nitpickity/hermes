# Hermes envelope v1 — frozen protocol

Freeze this file by SHA-256 before collecting data. Record deviations and new
experiments separately. Do not tune against just the fastest point.

## Matrix (one factor at a time unless indicated)

* Storage: release build, one thread, 8-byte keys. Sweep 1k, 10k, 100k, 300k,
  1M keys with 128-byte values, 75% payload occupancy. Measure fill, random
  lookup, replacement and ordered traversal. Controls at 10k keys: 32, 4096,
  mixed 32/256/4096 bytes; 90% of writes to 1% of keys; 50%, 95%, 99% and
  exact-fit occupancy; delete/reinsert churn; TTL sweep with none, staggered
  and all due. Fixed deterministic seed. Bound exact-fit work to 256 updates.
  Include the high-churn tail and track logical versus reserved bytes.
* Distribution: pre-encoded bytes, in-memory sink, no storage in timed path.
  1/10/100/300/500 readers, 64 KiB batches, plus 1 KiB and 256 KiB at 100.
  Compare cursor-only vs copying to receiver buffers. Stall every tenth reader
  at 100 and verify loss detection and healthy progress. Report logical bytes
  separately from bytes actually copied. No NIC claims.
* TCP: matched native Kafka and Hermes, 10k unique keys, 8-byte keys and 1024
  byte values, one publisher, all consumers receive every record. 1/10/100/300
  readers at 500 and 4000 offered writes/s. At 100 readers vary value length
  to 64 and 8192, and publishers to 4 (same aggregate rates). Add 300k keys,
  3326-byte values, 300 readers at 500 and 6000/s as the original control.
  Include a 100-reader 1024-byte overload probe at 20000/s; Kafka-friendly
  small records with four producers at 20000/s. For each system use the same
  inputs, time window and checks. Run one untimed bootstrap per case, then
  5 s per rate, drain between stages. Repeat the 100-reader default case
  three times total. Retain failures; no cherry-picking. One topic/partition,
  RF1, acks=1, compact, no compression. Test all-live replacements in TCP;
  expiry, skew, churn and slow readers isolated above. Consumers check source
  order and per-producer identity. No group balancing. Measure scheduled send
  to decode, including blocked sends, using monotonic clocks in one driver.

## Interpretation

Closed-loop storage and sink tests measure service cost, not queueing latency.
Use three passes for microbenchmarks. Report median of runs, p50/p99/max
sample latencies (include stalls), achieved operations and payload bandwidth,
CPU time and peak RSS where available. For TCP report verified deliveries,
offered vs completed writes/s including drain, and drain overrun. Flag >1%
overrun as backlog risk, not proof of long-term instability. Missing records,
rejections, or order errors are failures. No latency cutoff for stopping the
matrix. Compare reader scaling by aggregate goodput and fraction of ideal
linear growth at fixed rate. Byte rates exclude headers unless stated. CPU
and RSS include local clients; include Kafka broker separately. RSS is not
page cache or exact live heap. Report host, versions, commands, raw logs,
plots and limitations. Single observations are exploratory. No extrapolation
from loopback to a physical link or persistence equivalence.

## Decision rule

After baseline, state the predicted change and adverse control before running
it. Keep only simple changes with repeatable improvement beyond run noise on
the targeted cost without unexplained material regressions on controls. Verify
correctness independently. No added workers. Publish negative results too.
