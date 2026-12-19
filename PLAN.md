# Hermes acceptance checklist

- [x] Bounded storage, TTL, differential model, byte ring and partial writes.
- [x] Baseline insertion, churn and compaction; remove the first measured bottleneck.
- [x] TCP ingress, acknowledgements, live fanout and a consistent late join.
- [x] Bound connection resources, isolate slow sockets and recover on reconnect.
- [x] Exercise 300,000 keys, 1 GB, 500 writes/s, 300 TCP subscribers; check every delivery and tail latency.
- [x] Review failure paths, simplify, document operation and reproduce results.

## Envelope v1
- [x] Freeze protocol and checksum.
- [x] Isolated storage and distribution baselines.
- [x] Matched TCP matrix and failure accounting.
- [x] Predeclare hypothesis, measure candidate and controls, decide.
- [x] Reproduce figures, audit raw data, report limits.

## Envelope v2
- [x] Freeze additional ramps and live pacing protocol.
- [x] Run both systems, retaining queue traces, failures and resource samples.
- [x] Reconcile totals and publish observed limits and recovery behavior.

## Open question: can a snapshot follow a moving head?

Assume an unknown workload. Specify budgets for live keys and bytes, retained
history, snapshot memory, and batch size and age. Benchmark numbers are test
cases, not design assumptions.

- [ ] Explore walking the live map in last-publication order between writes,
  without copying the whole map, blocking the writer for the full traversal,
  or keeping old versions. An overwrite moves a key to the tail, so a reader
  may see it twice. The later publication wins.
- [ ] Prove the replacement map matches the source at the handoff sequence.
  Cover deletions of sent keys, expired superseding writes, cursor invalidation
  and tail overrun. A scan alone cannot convey a key's disappearance.
- [ ] Test progress under continuous churn. Compare chasing the head with
  stopping at the initial sequence and replaying the retained tail from there.
  Define recovery if the reader cannot catch up within budget.
