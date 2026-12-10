#!/usr/bin/env python3
"""Summarize SQLite media comparisons and the optional syscall diagnostics."""
import argparse
from collections import defaultdict
import gzip
import json
from pathlib import Path
import re

TARGET = 3899
BUDGET = 2000 / TARGET
COUNTER = re.compile(r"^@(calls|elapsed_ns|off_cpu_ns|on_cpu_ns)\[(\d+), ([12])(?:, (-?\d+))?\]: (\d+)$")
PERF_HEADER = re.compile(r"^\s*(\d+)/\d+\s+(\d+)\s+cpu-clock:")
PERF_GROUPS = {
    "sqlite_sync": re.compile(r"fdatasync|fsync|unixSync|sqlite3OsSync", re.I),
    "sqlite_vm_btree_pager": re.compile(r"sqlite3(?:_step|Vdbe|Btree|Pager|Wal)|vdbeExec", re.I),
    "http2_rpc": re.compile(r"h2::|hyper::|tonic::"),
    "tchannel": re.compile(r"tchannel::|cadence_tchannel::"),
    "scheduler_mutex": re.compile(r"futex|parking_lot|::scheduler::|sched_yield"),
}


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


def perf(path):
    results = {}
    for record in json.loads((path / "summary.json").read_text()):
        cell = path / record["cell"]
        source = cell / "perf-stacks.log.gz"
        if not source.is_file():
            continue
        manifest = json.loads((cell / "initial-runtime.json").read_text())
        roles = {int(data["pid"]): name for name, data in manifest.items()}
        by_role = defaultdict(lambda: defaultdict(int))
        with gzip.open(source, "rt") as stream:
            for stack in stream.read().split("\n\n"):
                if not stack.strip():
                    continue
                header, *frames = stack.splitlines()
                match = PERF_HEADER.match(header)
                if not match:
                    continue
                pid, weight = map(int, match.groups())
                if pid not in roles:
                    continue
                counts = by_role[roles[pid]]
                counts["samples"] += 1
                counts["period_ns"] += weight
                if frames:
                    counts["leaf_kernel_ns"] += weight if "[kernel.kallsyms]" in frames[0] else 0
                    counts["leaf_unresolved_ns"] += weight if "[unknown]" in frames[0] else 0
                for name, pattern in PERF_GROUPS.items():
                    if any(pattern.search(frame) for frame in frames):
                        counts[f"inclusive_{name}_ns"] += weight
                    if frames and pattern.search(frames[0]):
                        counts[f"leaf_{name}_ns"] += weight
                if any(PERF_GROUPS["sqlite_vm_btree_pager"].search(frame) for frame in frames) and not any(
                        PERF_GROUPS["sqlite_sync"].search(frame) for frame in frames):
                    counts["inclusive_sqlite_without_sync_ns"] += weight
        results[record["cell"]] = {
            role: {**dict(counts), "represented_fraction_of_cgroup_cpu":
                   counts["period_ns"] / (record["requests"] * record["cpu_ms"][role]["usage"] * 1e6)}
            for role, counts in by_role.items()
        }
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("paired", type=Path)
    parser.add_argument("--profile", type=Path)
    parser.add_argument("--waits", type=Path)
    args = parser.parse_args()
    result = {"target_echo_per_second": TARGET, "budget_cpu_ms": BUDGET, "paired": paired(args.paired)}
    if args.profile:
        result["diagnostic_cpu"] = perf(args.profile)
    if args.waits:
        result["diagnostic_syscalls"] = waits(args.waits)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
