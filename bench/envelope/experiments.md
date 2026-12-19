# Post-baseline experiments

1. Occupancy cliff: baseline 75% → exact fit cost ~440× in replacement throughput.
   Hypothesis: the full scan for capacity before every pack needlessly duplicates
   the pack traversal. Track live bytes on insert/discard. Predict repeatable gains
   at 95/99/100%; controls are mixed lengths, churn, hot set, 1M sparse updates,
   TTL storm, fill and lookup. Run all storage cases three times, compare medians
   and examine overlap. Reject if slowdown on unrelated paths persists.

2. Paired counter measurements: 1.53/1.76/1.71× at 95/99/100%, but 100k
   replace 0.91× and noisy 1M scan 0.86×. Alternative without the counter:
   skip preflight for non-growing overwrites, skip unmoved prefix copies.
   Predict better exact-fit results but smaller mixed and churn gains versus
   the counter. Compare both to baseline using the same alternating harness.

3. Counter confirmation: repeat the six-pair test after the alternative. Keep
   the counter if controls recover (100k replacements and 1M scan within 10%
   of baseline) and gains persist at 95–100% and on churn. Also test a Kafka
   latency control outside the frozen baseline: linger 0, fetch minimum 1,
   one and 100 readers. Predict lower sparse-load p99 at higher CPU cost.

Counter retained. Confirmation: 1.10× 100k replacement, 1.00× 1M scan,
1.46/1.69/1.69× at 95/99/100%, 1.15× churn. The non-growing shortcut
was rejected: 1.81× exact fit but only 1.01× mixed, 1.03× churn and no
improvement to rejected-write preflight. Paired CSV version 0 is baseline,
1 is the named candidate; confirmation uses the same counter binary.

4. TTL: add a conservative earliest deadline. Stale lower bounds after removal
may cause an extra sweep but must never skip one. Predict idle sweep improvement,
no persistent >10% adverse impact on staggered or simultaneous expiry or normal
fill and replacement versus the counter. Six paired trials, alternating order.

Deadline retained: 519×/524× in the 100-tick idle loop (near timer floor),
storm 1.00× in both sets, staggered 1.00/1.04×. The 300k replacement dip
(0.86×) did not recur (1.01×). No general end-to-end speedup claimed.
