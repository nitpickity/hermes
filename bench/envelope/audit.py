"""Check completeness and units before interpreting the generated tables."""

import csv
import sys
from pathlib import Path
from xml.etree import ElementTree

root = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).parent
cases = {
    "r1",
    "r10",
    "r100",
    "r300",
    "tiny",
    "large",
    "many",
    "original",
    "stress",
    "small4",
    "repeat2",
    "repeat3",
}
records = list(csv.DictReader((root / "tcp.csv").open()))
assert {r["case"] for r in records} == cases
for case in sorted(cases):
    for engine in ("kafka", "hermes"):
        rows = [r for r in records if r["case"] == case and r["engine"] == engine]
        rates = (
            [20000]
            if case in ("stress", "small4")
            else [500, 6000 if case == "original" else 4000]
        )
        assert [int(r["rate"]) for r in rows] == rates, (case, engine)
        for row in rows:
            assert 0 <= float(row["p50"]) <= float(row["p99"]) <= float(row["worst"])
            assert int(row["deliveries"]) == int(row["readers"]) * int(row["rate"]) * 5
            assert float(row["broker_cpu_s"]) > 0 and float(row["clients_cpu_s"]) > 0
            assert float(row["sent_s"]) <= float(row["ack_s"]) <= float(row["drain_s"])
            other = next(
                r
                for r in records
                if r["case"] == case
                and r["rate"] == row["rate"]
                and r["engine"] != engine
            )
            assert all(
                other[k] == row[k]
                for k in ("keys", "value", "readers", "publishers", "deliveries")
            )
print(
    f"{len(records)} matched TCP stages, {sum(int(r['deliveries']) for r in records):,} deliveries"
)
rows = list(csv.DictReader((root / "raw/micro.csv").open()))
assert len(rows) == (14 * 4 + 3 * 2 + 15) * 3, len(rows)
for row in rows:
    assert int(row["p50_ns"]) <= int(row["p99_ns"]) <= int(row["max_ns"])
    if row["operation"] == "broadcast":
        active = 90 if row["mode"] == "stall" else int(row["n"])
        assert int(row["bytes"]) == int(row["count"]) * active * int(row["size"])
print(f"{len(rows)} isolated observations")
for name in ("keys", "copy", "occupancy", "MB_s", "p99"):
    ElementTree.parse(root / f"{name}.svg")
print("5 SVGs parsed")

if (root / "raw/v2").exists():
    stages = list(csv.DictReader((root / "stages.csv").open()))
    ticks = list(csv.DictReader((root / "ticks.csv").open()))
    slow = list(csv.DictReader((root / "slow.csv").open()))
    for engine in ("hermes", "kafka"):
        for case, rates in {
            "ramp10": [30000, 100000, 200000],
            "ramp100": [3000, 10000, 20000],
            "ramp300": [1000, 3300, 6600],
            "pace0": [2000],
            "pace1500": [2000],
            "pace500": [2000],
        }.items():

            def select(data, case=case, engine=engine):
                return [r for r in data if r["case"] == case and r["engine"] == engine]

            runs = select(stages)
            assert runs and [int(r["rate"]) for r in runs] == rates[: len(runs)]
            assert len(runs) == len(rates) or float(runs[-1]["drain_s"]) > 10.5
            for stage in runs:
                n, rate = int(stage["healthy"]), int(stage["rate"])
                assert int(stage["verified"]) == n * rate * 10
                trace = [r for r in select(ticks) if r["rate"] == stage["rate"]]
                assert [int(r["tick"]) for r in trace] == list(range(1, 11))
                for k in (
                    "healthy_deliveries",
                    "slow_deliveries",
                    "min_healthy",
                    "submitted",
                    "scheduled",
                ):
                    vals = [int(r[k]) for r in trace]
                    assert vals == sorted(vals)
                assert int(trace[-1]["scheduled"]) == rate * 10
                assert int(trace[-1]["healthy_deliveries"]) <= int(stage["verified"])
            assert len(select(slow)) == int(stage["readers"]) - n
            for r in select(slow):
                assert (r["status"] == "caught") == (int(r["decoded"]) == 20000)
    for name in ("queues", "saturation"):
        ElementTree.parse(root / f"{name}.svg")
    print(
        f"v2: {len(stages)} stages, {len(ticks)} queue samples, {len(slow)} slow outcomes, {sum(int(r['verified']) for r in stages):,} healthy deliveries, {sum(r['backlog'] == 'True' for r in stages)} overloads"
    )
