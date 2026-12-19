"""Run serially from repository root on macOS; use a fresh directory per run."""

import argparse
import csv
import os
import pathlib
import shutil
import subprocess
import time

P = pathlib.Path
cases = [(f"r{n}", n, 1024, 1) for n in (1, 10, 100, 300)] + [
    ("tiny", 100, 64, 1),
    ("large", 100, 8192, 1),
    ("many", 100, 1024, 4),
    ("stress", 100, 1024, 1),
    ("small4", 100, 64, 4),
    ("original", 300, 3326, 1),
    ("repeat2", 100, 1024, 1),
    ("repeat3", 100, 1024, 1),
]
parser = argparse.ArgumentParser()
parser.add_argument("directory", type=P)
parser.add_argument("cases", nargs="*", help="optional case names")
parser.add_argument("--engine", choices=["hermes", "kafka"])
parser.add_argument("--followup", action="store_true")
a = parser.parse_args()
if a.followup:
    cases = [(f"ramp{n}", n, 8192, 1) for n in (10, 100, 300)] + [
        (f"pace{r}", 100, 8192, 1) for r in (0, 1500, 500)
    ]
assert not set(a.cases) - {c[0] for c in cases}
a.directory.mkdir(parents=True, exist_ok=True)


def call(*args):
    subprocess.run(args, check=True)


call("shasum", "-a", "256", "-c", "bench/envelope/protocol.sha256")
if a.followup:
    call("shasum", "-a", "256", "-c", "bench/envelope/followup.sha256")
daemon = os.environ.get("HERMES_BIN", "target/release/hermes-demo")
if "HERMES_BIN" not in os.environ:
    call("cargo", "build", "--release", "-p", "hermes-demo")
root = P("target/kafka-bench")
cp = f"{root}:{root}/kafka_2.13-4.4.0/libs/*"
java = P(os.environ.get("JAVA_HOME", "/opt/homebrew/opt/openjdk@21")) / "bin"
if not (java / "javac").is_file():
    java = P(shutil.which("javac") or "/usr/bin/javac").parent
if (root / "kafka_2.13-4.4.0").exists():
    call(
        java / "javac",
        "-proc:none",
        "-cp",
        cp,
        "-d",
        root,
        "bench/kafka/Load.java",
        "bench/envelope/Hermes.java",
        "bench/envelope/Trace.java",
    )


def measure(name, engine, readers, size, writers):
    path = a.directory / f"{name}-{engine}.log"
    rates = (
        [20000]
        if name in ("small4", "stress")
        else [500, 6000 if name == "original" else 4000]
    )
    if a.followup:
        rates = (
            {
                10: [30000, 100000, 200000],
                100: [3000, 10000, 20000],
                300: [1000, 3300, 6600],
            }[readers]
            if name.startswith("ramp")
            else [2000]
        )
    args = list(map(str, [readers, *rates]))
    env = dict(
        os.environ,
        ENGINE=engine,
        WRITERS=str(writers),
        SIZE=str(size),
        ENVELOPE="1",
        STAGE_SECONDS="5",
        KEYS="300000" if name == "original" else "10000",
        DIRTY_RATIO="0.15",
    )
    if a.followup:
        env.update(
            TRACE="1",
            PACE=name[4:] if name.startswith("pace") else "0",
            STAGE_SECONDS="10",
        )
    print(path, flush=True)
    with path.open("x") as out, path.with_suffix(".csv").open("x") as f:
        rows = csv.writer(f, lineterminator="\n")
        rows.writerow(["elapsed", "role", "cpu_s", "rss_kib"])
        broker = None
        try:
            if engine == "hermes":
                broker = subprocess.Popen(
                    [daemon, "serve"],
                    stderr=subprocess.PIPE,
                    text=True,
                )
                assert "publish" in broker.stderr.readline()
                command = [
                    java / "java",
                    "-Xms4g",
                    "-Xmx8g",
                    "-XX:+UseG1GC",
                    "-cp",
                    cp,
                    "Load",
                ]
            else:
                command = ["bench/kafka/run.sh"]
            t = time.monotonic()
            with subprocess.Popen(
                command + args, env=env, stdout=out, stderr=subprocess.STDOUT
            ) as proc:
                while proc.poll() is None:
                    procs = subprocess.check_output(
                        ["ps", "-axo", "pid=,ppid=,time=,rss=,command="], text=True
                    ).splitlines()
                    for line in procs:
                        pid, ppid, cpu, rss, cmd = line.split(None, 4)
                        if broker and int(pid) in (broker.pid, proc.pid):
                            role = "broker" if int(pid) == broker.pid else "clients"
                        elif not broker and int(ppid) == proc.pid and "java" in cmd:
                            if "kafka.Kafka " in cmd:
                                role = "broker"
                            elif " Load " in cmd:
                                role = "clients"
                            else:
                                continue
                        else:
                            continue
                        m, s = cpu.split(":")
                        rows.writerow(
                            [
                                round(time.monotonic() - t, 2),
                                role,
                                60 * int(m) + float(s),
                                rss,
                            ]
                        )
                    time.sleep(0.25)
            print("exit", proc.returncode, flush=True)
            return proc.returncode
        finally:
            if broker:
                broker.terminate()
                broker.wait()


failures = []
for i, case in enumerate(cases):
    if a.cases and case[0] not in a.cases:
        continue
    for engine in ["kafka", "hermes"] if i % 2 == 0 else ["hermes", "kafka"]:
        if a.engine and a.engine != engine:
            continue
        if measure(case[0], engine, *case[1:]):
            failures.append((case[0], engine))
if failures:
    raise SystemExit(f"Failed runs: {failures}")
