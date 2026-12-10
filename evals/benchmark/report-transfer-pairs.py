#!/usr/bin/env python3
"""Compact the paired transfer benchmark evidence from a verified Actions ZIP."""
import argparse
import json
from pathlib import Path
from zipfile import ZipFile


def read_json(archive, path):
    return json.loads(archive.read(path))


def report(archive):
    cells = read_json(archive, "summary.json")
    sequence = [
        (shape, pair, arm)
        for shape in ("echo", "activities")
        for pair, order in ((1, ("stock", "reuse")), (2, ("reuse", "stock")), (0, ("stock", "reuse")))
        for arm in order
    ]
    if [(row["shape"], row["pair"], row["arm"]) for row in cells] != sequence:
        raise ValueError("benchmark did not complete both reverse-order pairs and diagnostic cells")

    identities = None
    for row in cells:
        cell = row["cell"]
        sdk_result = read_json(archive, f"{cell}/sdk.json")
        if row["failed"] or sdk_result["successful"] != row["requests"]:
            raise ValueError(f"{cell} did not complete its SDK workload")
        for phase in ("initial", "measured", "recovered"):
            runtime = read_json(archive, f"{cell}/{phase}-runtime.json")
            hashes = {role: info["sha256"] for role, info in runtime.items()}
            hashes["sdk"] = read_json(archive, f"{cell}/driver.json")["sha256"]
            if identities is None:
                identities = hashes
            if hashes != identities:
                raise ValueError(f"{cell} used different live binaries in {phase}")
        for left, right in (("initial-databases", "recovered-databases"), ("before-kill-history", "after-kill-history")):
            if read_json(archive, f"{cell}/{left}.json") != read_json(archive, f"{cell}/{right}.json"):
                raise ValueError(f"{cell} changed {left} during recovery")
        row["stack_system_cpu_ms"] = sum(role["system"] for role in row["cpu_ms"].values())

    pairs = []
    for shape in ("echo", "activities"):
        for index in (1, 2):
            pair = [row for row in cells if row["shape"] == shape and row["pair"] == index]
            base, candidate = sorted(pair, key=lambda row: row["arm"] != "stock")
            if base["requests"] != candidate["requests"]:
                raise ValueError(f"{shape} pair {index} used different population sizes")
            metrics = ("wp_s", "middle_half_wp_s", "stack_cpu_ms", "stack_system_cpu_ms", "peak_stack_bytes")
            deltas = {metric: (candidate[metric] / base[metric] - 1) * 100 for metric in metrics}
            deltas.update({
                key: (candidate["latency_ms"][key] / base["latency_ms"][key] - 1) * 100
                for key in ("p95", "p99")
            })
            role_cpu = {
                role: {
                    key: candidate["cpu_ms"][role][key] - value
                    for key, value in base["cpu_ms"][role].items()
                }
                for role in base["cpu_ms"]
            }
            pairs.append({
                "shape": shape, "pair": index, "change_percent": deltas,
                "change_role_cpu_ms": role_cpu,
            })

    return {
        "head": archive.read("harness-head.txt").decode().strip(),
        "runner_cpu": archive.read("lscpu.txt").decode().strip(),
        "runtime_sha256": identities,
        "conditions": read_json(archive, "conditions.json"),
        "completed_workflows": sum(row["requests"] for row in cells),
        "same_file_recoveries": len(cells),
        "pairs": pairs,
        "cells": cells,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    args = parser.parse_args()
    with ZipFile(args.archive) as archive:
        print(json.dumps(report(archive), indent=2))


if __name__ == "__main__":
    main()
