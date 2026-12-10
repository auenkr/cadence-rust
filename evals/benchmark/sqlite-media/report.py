#!/usr/bin/env python3
"""Summarize SQLite media comparisons and the optional syscall diagnostics."""
import argparse
from collections import defaultdict
import json
from pathlib import Path
import re

TARGET = 3899
BUDGET = 2000 / TARGET
COUNTER = re.compile(r"^@(calls|elapsed_ns|off_cpu_ns|on_cpu_ns)\[(\d+), ([12])(?:, (-?\d+))?\]: (\d+)$")


def paired(path):
    records = json.loads((path / "summary.json").read_text())
    for record in records:
        if "middle_half_wp_s" in record:
            continue
        samples = json.loads((path / record["cell"] / "sdk-samples.json").read_text())
        finishes = sorted(sample["start_unix_nano"] + sample["latency_ms"] * 1e6 for sample in samples)
        lower, upper = len(finishes) // 4, (len(finishes) * 3) // 4
        record["middle_half_wp_s"] = (upper - lower) * 1e9 / (finishes[upper] - finishes[lower])
    arms = {record["cell"]: record for record in records}
    pairs = []
    for shape in ("echo", "activities"):
        for pair in (1, 2):
            base = arms[f"{shape}-{pair}-ext4"]
            ram = arms[f"{shape}-{pair}-tmpfs"]
            if base["failed"] or ram["failed"] or base["requests"] != ram["requests"]:
                raise ValueError(f"{shape} pair {pair} has different successful populations")
            record = {"shape": shape, "pair": pair}
            for name in ("wp_s", "middle_half_wp_s", "stack_cpu_ms", "stack_cpu_ceiling_at_observed_cost"):
                record[f"{name}_ratio"] = ram[name] / base[name]
            record["p99_ratio"] = ram["latency_ms"]["p99"] / base["latency_ms"]["p99"]
            record["tmpfs_cpu_budget_multiple"] = ram["stack_cpu_ms"] / BUDGET
            record["tmpfs_peer_cpu_without_history_ms"] = ram["stack_cpu_ms"] - ram["cpu_ms"]["history"]["usage"]
            record["target_sdk_cores_at_tmpfs_cost"] = TARGET * ram["sdk_cpu_ms"] / 1000
            pairs.append(record)
    return pairs


def waits(path):
    records = json.loads((path / "summary.json").read_text())
    results = {}
    for record in records:
        cell = path / record["cell"]
        manifest = json.loads((cell / "initial-runtime.json").read_text())
        roles = {int(data["pid"]): name for name, data in manifest.items()}
        counts = defaultdict(lambda: {"count": 0, "nonzero_returns": 0})
        raw = cell / "waits.log"
        if not raw.is_file():
            continue
        for line in raw.read_text().splitlines():
            match = COUNTER.match(line)
            if not match:
                continue
            metric, pid, kind, ret, value = match.groups()
            role = roles[int(pid)]
            operation = "sync" if kind == "1" else "futex_wait"
            key = (role, operation)
            if metric == "calls":
                counts[key]["count"] += int(value)
                if ret != "0":
                    counts[key]["nonzero_returns"] += int(value)
            else:
                counts[key][metric] = int(value)
        items = {}
        for (role, operation), data in counts.items():
            count = record["requests"] - record["failed"]
            row = items.setdefault(role, {})
            row[operation] = {"calls_per_completion": data["count"] / count,
                              "nonzero_returns": data["nonzero_returns"]}
            for name in ("elapsed", "off_cpu", "on_cpu"):
                if f"{name}_ns" in data:
                    row[operation][f"{name}_ms_per_completion"] = data[f"{name}_ns"] / count / 1e6
        results[record["cell"]] = items
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("paired", type=Path)
    parser.add_argument("--profile", type=Path)
    args = parser.parse_args()
    result = {"target_echo_per_second": TARGET, "budget_cpu_ms": BUDGET, "paired": paired(args.paired)}
    if args.profile:
        result["diagnostic_syscalls"] = waits(args.profile)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
