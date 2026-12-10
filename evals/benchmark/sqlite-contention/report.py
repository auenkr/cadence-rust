#!/usr/bin/env python3
"""Reduce cumulative SQLite probe logs over complete seconds of the SDK window."""

import argparse
from collections import defaultdict
from datetime import datetime
import json
import math
from pathlib import Path
import re
import statistics
import sys


LINE = re.compile(r"^(?:[\w-]+-)?(?P<role>frontend|history|matching|worker)-\d+\s*\|\s+SQLITE_CONTENTION (?P<time>\d+) (?P<rate>\d+) (?P<metrics>.*)$")
REQUIRED_ROLES = {"frontend", "history", "matching"}
SYNC_CALLS = re.compile(r"^@sync_calls\[(\d+), (.*), (-?\d+)\]: (\d+)$", re.M)
SYNC_NS = re.compile(r"^@sync_ns\[(\d+), (.*)\]: (\d+)$", re.M)
LOCK_CALLS = re.compile(r"^@(posix|wal_write)_lock_calls\[(\d+), (-?\d+)\]: (\d+)$", re.M)


def timestamp_ns(text):
    return round(datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp() * 1e9)


def metrics_between(first, last, completions, seconds):
    counts = [end - start for start, end in zip(first, last, strict=True)]
    calls, success, nanos, *buckets = counts
    if min(counts) < 0:
        raise ValueError("probe counters went backwards during the measurement")
    samples = sum(buckets)

    def percentile_us(q):
        target = math.ceil(samples * q)
        cumulative = 0
        for index, count in enumerate(buckets):
            cumulative += count
            if cumulative >= target:
                if index == 0:
                    return [0, 0]
                return [(1 << (index - 1)) / 1000, ((1 << index) - 1) / 1000
                        if index + 1 < len(buckets) else None]

    estimated_ns = nanos * calls / samples if samples else None
    return {
        "calls": calls,
        "successful_calls": success,
        "calls_per_successful_sdk_workflow": calls / completions,
        "timing_samples": samples,
        "sample_mean_us": nanos / samples / 1000 if samples else None,
        "sample_p50_us_interval": percentile_us(.50) if samples else None,
        "sample_p95_us_interval": percentile_us(.95) if samples else None,
        "sample_p99_us_interval": percentile_us(.99) if samples else None,
        "estimated_ms_per_successful_sdk_workflow": estimated_ns / completions / 1e6
        if estimated_ns is not None else None,
        "estimated_phase_seconds_per_wall_second": estimated_ns / 1e9 / seconds
        if estimated_ns is not None else None,
    }


def read_snapshots(log):
    snapshots = defaultdict(list)
    for line in log.read_text().splitlines():
        match = LINE.match(line)
        if not match:
            continue
        metrics = {name: tuple(map(int, values.split(","))) for name, values in
                   (field.split("=") for field in match["metrics"].split())}
        snapshots[match["role"]].append((int(match["time"]), int(match["rate"]), metrics))
    return snapshots


def summarize(directory):
    cells = json.loads((directory / "sql-backend-summary.json").read_text())
    output = {"measurement": cells, "sampling_overhead": [], "probe": []}
    for repetition in sorted({cell["repetition"] for cell in cells}):
        for concurrency in sorted({cell["concurrency"] for cell in cells}):
            pair = {cell["arm"]: cell for cell in cells if cell["repetition"] == repetition
                    and cell["concurrency"] == concurrency}
            if pair.keys() != {"control", "rust", "sampled"}:
                raise ValueError(f"missing stock, disabled or sampled arm: {pair.keys()}")
            output["sampling_overhead"].append({
                "repetition": repetition, "concurrency": concurrency,
                **{f"{measure}_{name}_pct": (pair[arm][measure] / pair[baseline][measure] - 1) * 100
                   for measure in ("full_workflows_per_second", "middle_half_workflows_per_second")
                   for name, arm, baseline in (("disabled_vs_stock", "rust", "control"),
                                               ("sampled_vs_disabled", "sampled", "rust"))},
            })
            for arm in pair:
                tag = f"{repetition - 1:02d}-{arm}"
                snapshots = read_snapshots(directory / f"services-{tag}.log")
                if arm != "sampled":
                    if snapshots:
                        raise ValueError(f"recording was active in {tag}")
                    continue
                if not REQUIRED_ROLES <= snapshots.keys():
                    raise ValueError(f"{tag}: missing SQLite counters for {REQUIRED_ROLES - snapshots.keys()}")
                result = json.loads((directory / f"result-{tag}-c{concurrency}.json").read_text())
                begin = timestamp_ns(result["measured_start_utc"])
                end = timestamp_ns(result["measured_end_utc"])
                samples = json.loads((directory / f"result-{tag}-c{concurrency}-samples.json").read_text())
                completion_times = [sample["start_unix_nano"] + round(sample["latency_ms"] * 1e6)
                                    for sample in samples]
                for role, series in snapshots.items():
                    window = sorted(s for s in series if begin <= s[0] <= end)
                    if len(window) < 2 or {s[1] for s in window} != {32}:
                        raise ValueError(f"{tag} {role}: insufficient snapshots or changed sample rate")
                    start_ns, rate, first = window[0]
                    end_ns, _, last = window[-1]
                    completions = sum(start_ns < completed <= end_ns for completed in completion_times)
                    seconds = (end_ns - start_ns) / 1e9
                    if completions == 0:
                        raise ValueError(f"{tag} {role}: empty SDK window")
                    output["probe"].append({
                        "repetition": repetition, "concurrency": concurrency, "role": role,
                        "sample_rate": rate, "window_seconds": seconds,
                        "successful_sdk_workflows": completions,
                        "metrics": {name: metrics_between(first[name], last[name], completions, seconds)
                                    for name in first},
                    })
    if not output["probe"]:
        raise ValueError("empty contention report")
    return output


def summarize_kernel(directory):
    cells = json.loads((directory / "sql-backend-summary.json").read_text())
    output = {"measurement": cells, "kernel": []}
    for cell in cells:
        if cell["arm"] != "kernel":
            continue
        tag = f'{cell["repetition"] - 1:02d}-kernel-c{cell["concurrency"]}'
        meta = json.loads((directory / f"kernel-{tag}.json").read_text())
        log = (directory / f"kernel-{tag}.log").read_text()
        roles = {pid: name for name, pid in meta["pids"].items()}
        seconds = (meta["end_unix_nano"] - meta["start_unix_nano"]) / 1e9
        success = cell["successful"]
        syncs = defaultdict(lambda: {"calls": 0, "failed": 0})
        for pid, file, result, count in SYNC_CALLS.findall(log):
            key = (roles[int(pid)], file)
            syncs[key]["calls"] += int(count)
            if int(result):
                syncs[key]["failed"] += int(count)
        for pid, file, nanos in SYNC_NS.findall(log):
            key = (roles[int(pid)], file)
            syncs[key]["elapsed_ns"] = int(nanos)
        if not syncs or any(not activity["calls"] or "elapsed_ns" not in activity for activity in syncs.values()):
            raise ValueError(f"{tag}: incomplete sync counters")
        locks = [{"scope": scope, "role": roles[int(pid)], "result": int(result), "calls": int(count)}
                 for scope, pid, result, count in LOCK_CALLS.findall(log)]
        if not locks:
            raise ValueError(f"{tag}: no POSIX lock attempts were recorded")
        output["kernel"].append({
            "repetition": cell["repetition"], "concurrency": cell["concurrency"],
            "observed_seconds": seconds, "measurement_seconds": cell["elapsed_seconds"],
            "successful_sdk_workflows": success,
            "syncs": [{"role": role, "file": file, **activity,
                       "elapsed_ms_per_successful_sdk_workflow": activity["elapsed_ns"] / success / 1e6,
                       "mean_us": activity["elapsed_ns"] / activity["calls"] / 1000}
                      for (role, file), activity in sorted(syncs.items())],
            "posix_lock_calls": locks,
        })
    if not output["kernel"]:
        raise ValueError("empty kernel observer report")
    return output


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--kernel", action="store_true")
    args = parser.parse_args()
    report = summarize_kernel(args.directory) if args.kernel else summarize(args.directory)
    print(json.dumps(report, indent=2))
    overhead = report.get("sampling_overhead")
    if not overhead:
        return
    for key in overhead[0]:
        if key.endswith("_pct"):
            median = statistics.median(row[key] for row in overhead)
            print(f"{key}: median {median:+.2f}%", file=sys.stderr)


if __name__ == "__main__":
    main()
