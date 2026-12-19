"""Interleave two prebuilt envelope binaries, keeping identical inputs."""

import csv
import subprocess
import sys
from statistics import median

cases = [(n, 75, "uniform") for n in (100000, 300000, 1000000)]
cases += [(10000, p, "uniform") for p in (75, 95, 99, 100)]
cases += [(10000, 75, m) for m in ("mixed", "hot", "churn", "storm")]
if "ttl" in sys.argv[3]:
    cases += [(10000, 75, "none"), (10000, 75, "stagger")]
with open(sys.argv[3], "x") as f:
    out = csv.writer(f, lineterminator="\n")
    out.writerow(
        [
            "n",
            "occupancy",
            "mode",
            "trial",
            "version",
            "op",
            "count",
            "bytes",
            "elapsed_ns",
            "p50_ns",
            "p99_ns",
            "max_ns",
        ]
    )
    for n, p, mode in cases:
        ratios = {}
        for t in range(6):
            elapsed = {}
            for v in [0, 1] if t % 2 == 0 else [1, 0]:
                result = subprocess.run(
                    [sys.argv[1 + v], "storage", str(n), "128", str(p), mode],
                    capture_output=True,
                    text=True,
                    check=True,
                )
                for row in csv.reader(result.stdout.splitlines()):
                    out.writerow([n, p, mode, t, v, *row])
                    elapsed[v, row[0]] = int(row[3])
            for ver, op in elapsed:
                if ver == 1:
                    ratios.setdefault(op, []).append(elapsed[0, op] / elapsed[1, op])
        print(n, p, mode, {op: round(median(v), 2) for op, v in ratios.items()})
