#!/usr/bin/env python3
"""Summarize downloaded local-History benchmark artifacts."""
import argparse
from collections import Counter
import gzip
import json
from pathlib import Path
import re
from statistics import median


CONTAINER = "cadence-local-history"
STACK_SYMBOLS = {
    "codec": ("prost::", "tonic::codec::", "encode_raw", "merge_field"),
    "http2": ("h2::", "hyper::proto::h2::"),
    "socket": ("sock_sendmsg", "sock_recvmsg", "tcp_v4_connect", "tcp_sendmsg",
               "tcp_recvmsg", "ip_queue_xmit", "tcp_close"),
    "scheduler_or_wakeup": ("try_to_wake_up", "__schedule", "finish_task_switch",
                            "futex_", "tokio::runtime::task::waker",
                            "tokio::runtime::scheduler::multi_thread::worker::wake"),
}


def read_json(path):
    return json.loads(path.read_text())


def profile(path, successes):
    stack_counts = Counter()
    stacks = 0
    with gzip.open(path / "perf-stacks.txt.gz", "rt", errors="replace") as lines:
        stack = []
        for line in lines:
            if line.strip():
                if not line.startswith("#"):
                    stack.append(line)
                continue
            if stack and "cpu-clock:" in stack[0]:
                joined = "".join(stack[1:])
                stacks += 1
                for group, symbols in STACK_SYMBOLS.items():
                    if any(symbol in joined for symbol in symbols):
                        stack_counts[group] += 1
            stack.clear()
    counters = {}
    for line in (path / "perf-stat.txt").read_text().splitlines():
        found = re.match(r"\s*([\d,.]+)\s+(msec\s+)?(task-clock|context-switches|cpu-migrations)\b", line)
        if found:
            value = float(found.group(1).replace(",", ""))
            counters[found.group(3)] = value / successes
    return {
        "actual_cpu_samples": stacks,
        "inclusive_sample_share_pct": {
            group: 100 * stack_counts[group] / stacks for group in STACK_SYMBOLS
        } if stacks else {},
        "perf_events_per_completion": counters,
    }


def cell(path, binaries):
    sdk = read_json(path / "sdk.json")
    successes = sdk["successful"]
    resources = read_json(path / "resources.json")["containers"][CONTAINER]
    cgroup = read_json(path / "cgroups.json")
    before = cgroup["before"][CONTAINER]
    after = cgroup["after"][CONTAINER]
    if binaries != (path / "initial-binaries.sha256").read_text():
        raise ValueError(f"{path}: live binaries differ from immutable artifact")
    if (path / "db-before.txt").read_text() != (path / "db-after.txt").read_text():
        raise ValueError(f"{path}: database identity or WAL settings changed")
    if sdk["failed"] or sdk["errors"] or successes != sdk["requests"]:
        raise ValueError(f"{path}: incomplete SDK workload")
    samples = read_json(path / "sdk-samples.json")
    completions = sorted(row["start_unix_nano"] + round(row["latency_ms"] * 1e6) for row in samples)
    assert len(completions) == successes
    lo, hi = successes // 4, 3 * successes // 4
    counters = path / "initial-local-calls.txt"
    hits = {}
    if counters.exists():
        for line in counters.read_text().splitlines():
            _, method, count = line.split()
            hits[method.removeprefix("method=")] = int(count.removeprefix("count="))
    return {
        "mode": sdk["label"],
        "conditions": {key: sdk[key] for key in
                       ("shape", "requests", "warmup", "concurrency", "payload_bytes",
                        "transport", "sticky_execution", "target_rate")},
        "successes": successes,
        "errors": sdk["failed"],
        "typed_dispatches_including_warmup": hits,
        "throttled_us": cgroup["delta"][CONTAINER]["throttled_usec"],
        "metrics": {
            "full_per_second": sdk["successful_workflows_per_second"],
            "middle_half_per_second": (hi - lo) * 1e9 / (completions[hi] - completions[lo]),
            **{f"{key}_ms": value for key, value in sdk["latency_ms"].items()},
            "total_cpu_ms": resources["cpu_seconds"] * 1000 / successes,
            **{
                f"{field}_cpu_ms": (after[f"{field}_usec"] - before[f"{field}_usec"]) / 1000 / successes
                for field in ("user", "system")
            },
            "peak_memory_mib": resources["peak_cgroup_memory_bytes"] / 2**20,
        },
        **({"profile": profile(path, successes)} if (path / "perf-stat.txt").exists() else {}),
    }


def summarize(path):
    binaries = (path / "rust-binaries.sha256").read_text()
    cells = [cell(item, binaries) for item in sorted(path.glob("[1-4]-*"))
             if (item / "sdk.json").exists()]
    pairs = []
    for offset in range(0, len(cells) - 1, 2):
        by_mode = {item["mode"]: item for item in cells[offset:offset + 2]}
        network, local = by_mode["network"], by_mode["local"]
        if network["conditions"] != local["conditions"]:
            raise ValueError(f"{path}: paired cells differ in SDK configuration")
        pairs.append({
            key: 100 * (local["metrics"][key] / value - 1)
            for key, value in network["metrics"].items() if value
        })
    return {
        "path": str(path),
        "binary_source": (path / "head.txt").read_text().strip(),
        "binaries": binaries.splitlines(),
        "cells": cells,
        "paired_delta_pct": pairs,
        "median_paired_delta_pct": {
            key: median(pair[key] for pair in pairs if key in pair)
            for key in pairs[0]
        } if pairs else {},
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("artifacts", nargs="+", type=Path)
    print(json.dumps([summarize(path) for path in parser.parse_args().artifacts], indent=2))
