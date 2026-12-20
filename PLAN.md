# Hermes

## Before publication

- [x] Review the public API. Consider typestate only where it prevents a concrete misuse.
- [ ] Verify frame decoding on a 32-bit target. Check declared sizes at and above `isize::MAX`, including totals above `usize::MAX`.
- [ ] Prove that public log operations preserve the [storage invariants](SPEC.md#storage-invariants) and cannot panic. Record supported targets and assumptions.
- [ ] Test snapshot allocation failure with active readers. Preserve the log and live delivery.

## Host limits

- [ ] Make frame, ring, arena and slot limits configurable at startup.
- [ ] Separate connection limits, receive buffer size and per-turn work budgets.
- [ ] Reject inconsistent limits and overflow before accepting writes.

## Optional persistence

Keep the live log in RAM. Leave file I/O and sync policy to the host.

- [ ] Save a consistent snapshot with its head, logical time, entry sequences and absolute deadlines.
- [ ] Define restart sequence semantics. Rebuild indexes without assigning new sequences to restored entries.
- [ ] Define the crash loss window and distinguish RAM acceptance from durable commit.
- [ ] If ordered journaling is required, handle slow disks before the ring overwrites pending changes.
- [ ] Test interrupted saves, truncated journals and expiry during downtime. Keep the last complete snapshot until its replacement is durable.

### Research journal compaction

- [ ] Treat persistence as a subscriber. Use a [rolling snapshot](hermes-core/FANOUT.md#rolling-snapshot) to build journal B while writes continue to journal A.
- [ ] Replay B through `Ready(N)`, then apply consecutive mutations from `N + 1`. Verify recovery against the live log at equal logical time.
- [ ] Catch B up through the switch sequence. Sync B and durably commit the switch before retiring A.
- [ ] Force ring overrun during compaction. Discard B and retry while A remains authoritative.
- [ ] Simulate crashes at each handoff step. Recover from A before the committed switch and B after it. Preserve all durably acknowledged effects.

## Research transport compression

Keep compression outside `hermes-core`. Use raw transport as the baseline.

- [ ] Compare raw and streaming Zstd on representative traffic. Include snapshots, live updates around 4 KiB, occasional 300 KiB values and rare 2 MiB values.
- [ ] Measure ingress and egress separately. Track wire bytes, broker CPU, buffer space and delivery latency as reader count grows.
- [ ] Compress the live stream once per shard. Share compressed bytes across readers. Measure the effect of flush frequency on latency and compression ratio.
- [ ] Test an independent Zstd frame starting at `N + 1` after `Ready(N)`. Verify fresh and recovering readers can join without prior compression history.
- [ ] Stall one reader until it falls out of retention. Verify the writer and other readers keep making progress while it rejoins.
