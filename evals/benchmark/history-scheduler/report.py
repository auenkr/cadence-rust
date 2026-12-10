#!/usr/bin/env python3
"""Summarize hosted History scheduler events over successful SDK completions."""
import argparse
import csv
from datetime import datetime
import json
from pathlib import Path
import re


RECORDER = re.compile(r"\bhistory-(tokio-scheduler|virtual-queue|immediate-queue|sqlite-sites) ms=(\d+) (.*)$")


def read(path):
    return json.loads(path.read_text())


def marker_ns(path):
    return int(datetime.fromisoformat(path.read_text().strip()).timestamp() * 1e9)


def recorder_rows(path, start_ns, end_ns, completion_ns):
    snapshots = {}
    for line in path.read_text().splitlines():
        match = RECORDER.search(line)
        if not match:
            continue
        name, clock, fields = match.groups()
        ns = int(clock) * 1_000_000
        if start_ns <= ns <= end_ns:
            counters = {key: int(value) for key, value in
                        (field.split("=") for field in fields.split())}
            snapshots.setdefault(name, []).append((ns, counters))

    results = {}
    for name in ("tokio-scheduler", "virtual-queue", "immediate-queue", "sqlite-sites"):
        observed = snapshots.get(name, [])
        if len(observed) < 2:
            raise ValueError(f"{path}: too few in-window {name} snapshots")
        first_ns, first = observed[0]
        last_ns, last = observed[-1]
        success = sum(first_ns < ns <= last_ns for ns in completion_ns)
        if not success or first_ns >= last_ns or not first.keys() <= last.keys():
            raise ValueError(f"{path}: invalid {name} window")
        delta = {key: last[key] - first.get(key, 0) for key in last}
        if any(value < 0 for value in delta.values()):
            raise ValueError(f"{path}: counters reset in {name} window")
        if name == "tokio-scheduler":
            if delta["reclaimed"] > delta["offered"]:
                raise ValueError(f"{path}: incomplete {name} handoff window")
            delta["not_reclaimed"] = delta["offered"] - delta["reclaimed"]
        results[name] = {
            "first_ns": first_ns,
            "last_ns": last_ns,
            "snapshots": len(observed),
            "successful": success,
            "observations": delta,
            "per_success": {key: value / success for key, value in delta.items()},
        }
    return results


def perf_rows(path):
    events = {}
    for row in csv.reader(path.open()):
        if len(row) >= 3 and row[2] in ("context-switches", "cpu-migrations", "task-clock"):
            events[row[2]] = {"count": float(row[0]), "unit": row[1], "raw_fields": row}
    if len(events) != 3:
        raise ValueError(f"{path}: missing perf stat events")
    return events


def report(out, both_arms=False):
    cells = read(out / "sql-backend-summary.json")
    for cell in cells:
        rep = cell["repetition"] - 1
        arm = cell["arm"]
        tag = f"{rep:02d}-{arm}-c{cell['concurrency']}"
        marker = out / f"measurement-{tag}"
        start = marker_ns(marker.with_suffix(".start"))
        end = marker_ns(marker.with_suffix(".end"))
        readings = perf_rows(out / f"context-switches-{tag}.csv")
        cell["context_switch_sample"] = {
            "markers": read(out / f"context-switches-{tag}.json"),
            "events": readings,
            "switches_per_success": readings["context-switches"]["count"] / cell["successful"],
            "migrations_per_success": readings["cpu-migrations"]["count"] / cell["successful"],
        }
        if both_arms or arm == "rust":
            completion_ns = [
                sample["start_unix_nano"] + round(sample["latency_ms"] * 1e6)
                for sample in read(out / f"result-{tag}-samples.json")
            ]
            if len(completion_ns) != cell["successful"]:
                raise ValueError(f"{tag}: SDK sample count does not match")
            cell["recorder"] = recorder_rows(
                out / f"services-{rep:02d}-{arm}.log", start, end, completion_ns
            )
    return cells


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("bench_output", type=Path)
    parser.add_argument("--both-arms", action="store_true")
    args = parser.parse_args()
    print(json.dumps(report(args.bench_output, args.both_arms), indent=2))


if __name__ == "__main__":
    main()
