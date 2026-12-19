# Envelope v2: queues and isolation (additive, baseline v1 unchanged)

Freeze before measurement. Use v1 Java scheduler/checker, preloaded 10k keys,
8192-byte values, 8-byte keys, one producer, local TCP, 10-second open-loop
stages with drain barriers. Compare current Hermes to Kafka with v1 settings
except a 60 s minimum compaction lag to preserve slow-reader offsets during
recovery. Stop a ramp after the first incomplete stage or >5% drain overrun.

| Readers | Scheduled writes/s in order |
|---:|---|
|10|30000, 100000, 200000|
|100|3000, 10000, 20000|
|300|1000, 3300, 6600|

Approximately equal offered byte load across reader counts. Report lower/upper
observed brackets, not interpolated ceilings. Count finished sends, decoded
healthy and slow deliveries once per second versus scheduled writes. Express
healthy backlog in seconds of offered work. Flag sustained growth if mean lag
in seconds 8–10 exceeds seconds 2–4 by >0.1 s AND drain overrun exceeds 5%.
Report transient stalls and partial stages separately. Include producer slip,
CPU and RSS as v1, no discarded runs. Resource sampling includes bootstrap.

Isolation: 100 readers, 2000/s for 10 s. Control all fast, then 10 readers
paced at 1500/s and 10 at 500/s, after bootstrap. Pace application reads by
absolute deadline; after the offered window remove pacing and allow 15 s to
catch up. Verify healthy deliveries independently, separate slow losses,
latencies and recovery. TCP and Kafka client prefetch can delay backpressure.
At 500/s the expected unread payload exceeds the 64 MiB Hermes ring; expect
disconnections. Do not count the slow population as healthy throughput.
