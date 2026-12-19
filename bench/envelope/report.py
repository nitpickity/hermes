"""Regenerate the tables and dependency-free SVG plots from captured observations."""

import csv
import re
import sys
from collections import defaultdict
from html import escape
from pathlib import Path
from statistics import median

root = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).parent
raw = root / "raw"


def write(name, rows):
    with (root / name).open("w") as f:
        out = csv.DictWriter(f, fieldnames=rows[0], lineterminator="\n")
        out.writeheader()
        out.writerows(rows)


def chart(name, title, unit, labels, lines):
    width = 610
    high = max(max(row) for row in lines.values()) or 1
    svg = [
        '<svg xmlns="http://www.w3.org/2000/svg" width="760" height="366" viewBox="0 0 760 366" font-family="sans-serif" font-size="14" fill="#16324a">',
        '<rect width="100%" height="100%" fill="white"/>',
        f'<text x="24" y="28" font-size="18">{escape(title)} ({unit})</text>',
    ]
    x = lambda i: 105 + i * width / (len(labels) - 1)
    y = lambda v: 310 - 220 * v / high
    for i in range(5):
        v = i * high / 4
        svg.append(
            f'<path d="M100 {y(v)}h620" stroke="#ccd9e0"/><text x="93" y="{y(v) + 5}" text-anchor="end">{v:.3g}</text>'
        )
    for i, label in enumerate(labels):
        svg.append(f'<text x="{x(i)}" y="337" text-anchor="middle">{label}</text>')
    for j, (key, values) in enumerate(lines.items()):
        color = ["#00756b", "#c14120", "#4652ae"][j]
        points = " ".join(f"{x(i)},{y(v)}" for i, v in enumerate(values))
        svg.append(
            f'<text x="{100 + 190 * j}" y="63" fill="{color}">{escape(key)}</text><polyline points="{points}" fill="none" stroke="{color}" stroke-width="2.5" stroke-dasharray="{"7 4" if j else "none"}"/>'
        )
        for i, v in enumerate(values):
            svg.append(
                f'<circle cx="{x(i)}" cy="{y(v)}" r="4" fill="{color}"><title>{v:.3f}</title></circle>'
            )
    (root / f"{name}.svg").write_text("\n".join(svg + ["</svg>\n"]))


def tcp():
    rows = []
    for path in sorted((raw / "tcp").glob("*.log")):
        case, engine = path.stem.split("-")
        text = path.read_text()
        match = re.search(
            r"(\d+) keys, (\d+) raw bytes, (\d+) consumers, (\d+) publishers, (\d+)s stages",
            text,
        )
        if not match:
            print("FAILED", path)
            continue
        keys, volume, n, p, seconds = map(int, match.groups())
        size = volume // keys
        stats = {}
        samples = list(csv.DictReader(path.with_suffix(".csv").open()))
        for role in ("broker", "clients"):
            subset = [r for r in samples if r["role"] == role]
            stats[role + "_cpu_s"] = max(float(r["cpu_s"]) for r in subset)
            stats[role + "_rss_mib"] = round(
                max(int(r["rss_kib"]) for r in subset) / 1024, 1
            )
        matches = re.findall(
            r"(\d+)/s: sent ([\d.]+)s, ack ([\d.]+)s, drained ([\d.]+)s; (\d+) verified deliveries; scheduled-to-decode ms: p50 ([\d.]+) p99 ([\d.]+) max ([\d.]+)",
            text,
        )
        if len(matches) != (1 if case in ("small4", "stress") else 2):
            print("INCOMPLETE", path)
        for rate, sent, ack, drain, verified, p50, p99, worst in matches:
            assert int(verified) == int(rate) * n * seconds
            elapsed = max(seconds, float(drain))
            rows.append(
                dict(
                    case=case,
                    engine=engine,
                    keys=keys,
                    value=size - 8,
                    readers=n,
                    publishers=p,
                    rate=int(rate),
                    achieved=round(int(rate) * seconds / elapsed, 1),
                    MB_s=round(int(verified) * size / elapsed / 1e6, 3),
                    sent_s=sent,
                    ack_s=ack,
                    drain_s=drain,
                    risk=elapsed > seconds * 1.01,
                    deliveries=verified,
                    p50=float(p50),
                    p99=float(p99),
                    worst=float(worst),
                    **stats,
                )
            )
    for row in rows:
        reference = next(
            (
                r
                for r in rows
                if r["case"] == "r1"
                and r["engine"] == row["engine"]
                and r["rate"] == row["rate"]
            ),
            None,
        )
        row["reader_efficiency"] = (
            round(row["achieved"] / reference["achieved"], 4)
            if reference and row["value"] == 1024 and row["publishers"] == 1
            else ""
        )
    write("tcp.csv", rows)
    for field, label, unit in [
        ("MB_s", "Aggregate payload vs subscribers", "MB/s"),
        ("p99", "Scheduled-to-decode p99 vs subscribers", "ms"),
    ]:
        lines = {}
        for engine in ("hermes", "kafka"):
            vals = []
            for n in [1, 10, 100, 300]:
                series = [
                    r[field]
                    for r in rows
                    if r["engine"] == engine
                    and r["rate"] == 4000
                    and r["value"] == 1024
                    and r["publishers"] == 1
                    and r["readers"] == n
                ]
                if not series:
                    print("No complete scaling chart", engine, n)
                    return
                vals.append(median(series))
            lines[engine] = vals
        chart(field, label + " at 4k/s", unit, [1, 10, 100, 300], lines)


def micro(name):
    groups = defaultdict(list)
    for row in csv.DictReader((raw / f"{name}.csv").open()):
        key = tuple(row[k] for k in ("layer", "n", "size", "fill", "mode", "operation"))
        groups[key].append(row)
    rows = []
    for key, group in groups.items():
        assert len(group) == 3

        def mid(k, group=group):
            return median(float(r[k]) for r in group)

        rows.append(
            dict(
                zip(("layer", "n", "size", "fill", "mode", "op"), key),
                ops_s=round(mid("count") * 1e9 / mid("elapsed_ns"), 2),
                logical_MB_s=round(mid("bytes") * 1000 / mid("elapsed_ns"), 2),
                copied_bytes=(int(mid("bytes")) if key[4] in ("copy", "stall") else 0)
                if key[0] == "distribution"
                else "",
                p50_ns=int(mid("p50_ns")),
                p99_ns=int(mid("p99_ns")),
                max_ns=int(mid("max_ns")),
                reserved_ratio=round(mid("reserved") / mid("live"), 3)
                if key[0] == "storage"
                else "",
                cpu_s=mid("cpu_s"),
                rss_mib=round(mid("rss_bytes") / 1048576, 2),
            )
        )
    write(name + ".csv", rows)
    if name != "micro":
        return
    counts = [1000, 10000, 100000, 300000, 1000000]
    chart(
        "keys",
        "Storage throughput vs live keys",
        "M ops/s",
        ["1k", "10k", "100k", "300k", "1M"],
        {
            op: [
                next(
                    r["ops_s"] / 1e6
                    for r in rows
                    if r["op"] == op
                    and r["mode"] == "uniform"
                    and int(r["n"]) == n
                    and r["size"] == "128"
                    and r["fill"] == "75"
                )
                for n in counts
            ]
            for op in ("lookup", "replace", "fill")
        },
    )
    ns = [1, 10, 100, 300, 500]
    chart(
        "occupancy",
        "Replacement throughput vs arena occupancy",
        "M ops/s",
        ["50%", "75%", "95%", "99%", "100%"],
        {
            "10k keys": [
                next(
                    r["ops_s"] / 1e6
                    for r in rows
                    if r["op"] == "replace"
                    and r["n"] == "10000"
                    and r["size"] == "128"
                    and r["mode"] == "uniform"
                    and int(r["fill"]) == n
                )
                for n in (50, 75, 95, 99, 100)
            ]
        },
    )
    chart(
        "copy",
        "64 KiB sink throughput vs readers",
        "GB/s",
        ns,
        {
            "copy": [
                next(
                    r["logical_MB_s"] / 1000
                    for r in rows
                    if r["mode"] == "copy" and int(r["n"]) == n and r["size"] == "65536"
                )
                for n in ns
            ]
        },
    )


if (raw / "tcp").exists():
    tcp()
for name in ("micro", "candidate", "confirm"):
    if (raw / f"{name}.csv").exists():
        micro(name)


def followup():
    from statistics import mean

    stages, ticks, recovery = [], [], []
    curves = {}
    for path in sorted((raw / "v2").glob("*.log")):
        case, engine = path.stem.split("-")
        text = path.read_text()
        n = int(re.search(r"(\d+) consumers", text)[1])
        slow = 10 if case in ("pace1500", "pace500") else 0
        healthy = n - slow
        resources = list(csv.DictReader(path.with_suffix(".csv").open()))
        stats = {}
        for role in ("broker", "clients"):
            series = [r for r in resources if r["role"] == role]
            stats[role + "_cpu_s"] = max(float(r["cpu_s"]) for r in series)
            stats[role + "_rss_mib"] = round(
                max(int(r["rss_kib"]) for r in series) / 1024, 1
            )
        for status, decoded, ms in re.findall(
            r"^slow (\S+) (\d+) (-?\d+)", text, re.MULTILINE
        ):
            recovery.append(
                {
                    "case": case,
                    "engine": engine,
                    "status": status,
                    "decoded": decoded,
                    "elapsed_ms": ms,
                }
            )
        for match in re.finditer(
            r"(\d+)/s: sent ([\d.]+)s, ack ([\d.]+)s, drained ([\d.]+)s; (\d+) verified deliveries; scheduled-to-decode ms: p50 ([\d.]+) p99 ([\d.]+) max ([\d.]+)",
            text,
        ):
            rate, sent, ack, drain, verified, p50, p99, worst = match.groups()
            rate = int(rate)
            lag = []
            for line in text.splitlines():
                if not line.startswith(f"tick {rate} "):
                    continue
                tick, elapsed, due, submitted, fast, minimum, paced = map(
                    int, line.split()[2:]
                )
                lag.append((due - fast / healthy) / rate)
                ticks.append(
                    {
                        "case": case,
                        "engine": engine,
                        "rate": rate,
                        "tick": tick,
                        "elapsed_ms": elapsed,
                        "scheduled": due,
                        "submitted": submitted,
                        "healthy_deliveries": fast,
                        "min_healthy": minimum,
                        "slow_deliveries": paced,
                        "producer_slip_s": round((due - submitted) / rate, 6),
                        "mean_lag_s": round(lag[-1], 6),
                        "worst_lag_s": round((due - minimum) / rate, 6),
                    }
                )
            assert len(lag) == 10
            growth = mean(lag[7:10]) - mean(lag[1:4])
            backlog = growth > 0.1 and float(drain) > 10.5
            achieved = rate * 10 / max(10, float(drain))
            stages.append(
                dict(
                    case=case,
                    engine=engine,
                    readers=n,
                    healthy=healthy,
                    rate=rate,
                    achieved=round(achieved, 1),
                    healthy_MB_s=round(achieved * healthy * 8200 / 1e6, 2),
                    sent_s=sent,
                    ack_s=ack,
                    drain_s=drain,
                    verified=verified,
                    p50_ms=p50,
                    p99_ms=p99,
                    max_ms=worst,
                    growth_s=round(growth, 4),
                    backlog=backlog,
                    **stats,
                )
            )
            if case == "ramp300":
                curves[f"{engine} {rate}/s"] = lag
    write("stages.csv", stages)
    write("ticks.csv", ticks)
    write("slow.csv", recovery)
    chart(
        "queues",
        "300 readers at 3300/s: mean lag vs scheduled second",
        "s",
        range(1, 11),
        {k: v for k, v in curves.items() if "3300/" in k},
    )
    chart(
        "saturation",
        "Achieved goodput at first overloaded stage vs readers",
        "GB/s",
        [10, 100, 300],
        {
            engine: [
                next(
                    r["healthy_MB_s"] / 1000
                    for r in stages
                    if r["engine"] == engine and r["backlog"] and r["readers"] == n
                )
                for n in (10, 100, 300)
            ]
            for engine in ("hermes", "kafka")
        },
    )


if (raw / "v2").exists():
    followup()
