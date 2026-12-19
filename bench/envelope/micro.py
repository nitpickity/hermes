"""Isolated microbenchmarks. Run from repo root, once per baseline/candidate."""

import csv
import os
import pathlib
import re
import subprocess
import sys

cases = [
    ("storage", n, 128, 75, "uniform") for n in (1000, 10000, 100000, 300000, 1000000)
]
cases += [("storage", 10000, size, 75, "uniform") for size in (32, 4096)]
cases += [("storage", 10000, 128, fill, "uniform") for fill in (50, 95, 99, 100)]
cases += [
    ("storage", 10000, 128, 75, mode)
    for mode in ("mixed", "hot", "churn", "none", "stagger", "storm")
]
cases += [
    ("distribution", n, size, 0, mode)
    for n, size in [(n, 65536) for n in (1, 10, 100, 300, 500)]
    + [(100, 1024), (100, 262144)]
    for mode in ("cursor", "copy")
]
cases.append(("distribution", 100, 65536, 0, "stall"))
subprocess.run(
    ["shasum", "-a", "256", "-c", "bench/envelope/protocol.sha256"], check=True
)
subprocess.run(
    ["cargo", "build", "--release", "-p", "hermes-transfer", "--example", "envelope"],
    check=True,
)
with pathlib.Path(sys.argv[1]).open("x") as f:
    out = csv.writer(f, lineterminator="\n")
    out.writerow(
        [
            "layer",
            "n",
            "size",
            "fill",
            "mode",
            "trial",
            "operation",
            "count",
            "bytes",
            "elapsed_ns",
            "p50_ns",
            "p99_ns",
            "max_ns",
            "live",
            "reserved",
            "cpu_s",
            "rss_bytes",
        ]
    )
    for trial in range(3):
        for case in cases if trial != 1 else reversed(cases):
            if len(sys.argv) > 2 and case[0] != sys.argv[2]:
                continue
            run = subprocess.run(
                [
                    "/usr/bin/time",
                    "-l",
                    os.getenv("MICRO_BIN", "target/release/examples/envelope"),
                    *map(str, case),
                ],
                check=False,
                capture_output=True,
                text=True,
            )
            if run.returncode:
                raise RuntimeError((case, run.stderr))
            cpu = sum(
                map(
                    float,
                    re.search(r"([\d.]+) user\s+([\d.]+) sys", run.stderr).groups(),
                )
            )
            rss = re.search(r"(\d+)\s+maximum resident set size", run.stderr)[1]
            memory = re.search(r"live=(\d+) reserved=(\d+)", run.stderr)
            for row in csv.reader(run.stdout.splitlines()):
                out.writerow(
                    [
                        *case,
                        trial,
                        *row,
                        *(memory.groups() if memory else ("", "")),
                        round(cpu, 3),
                        rss,
                    ]
                )
            f.flush()
