#!/usr/bin/env python3
"""Preserve matched contrasts and cell provenance from downloaded qualification artifacts."""
import argparse
import json
from pathlib import Path
from statistics import median

METRICS = (
    "full_workflows_per_second",
    "middle_half_workflows_per_second",
    "p99_ms",
    "stack_cpu_ms_per_success",
    "context_switches_per_success",
    "migrations_per_success",
    "peak_memory_mib",
    "stack_cpu_fraction_of_two_cpus",
)


def fields(path, delimiter):
    return dict(
        line.strip().split(delimiter, 1)
        for line in path.read_text().splitlines()
        if delimiter in line
    )


def read(path):
    return json.loads(path.read_text())


def percentage(before, after):
    if before is None or after is None or before == 0:
        return None
    return 100 * (after / before - 1)


def compare(cells, first, second):
    return {
        key: percentage(cells[first][key], cells[second][key])
        for key in METRICS
    }


def summarize(folder):
    if (folder / "runner.exit").read_text().strip() != "0":
        raise ValueError(f"measurement failed in {folder}")
    design = fields(folder / "design.txt", "=")
    cells = read(folder / "report.json")
    names = sorted(cells)
    order = [name.split("-", 1)[1] for name in names]
    expected = {
        ("fixed-echo", "forward"): ["split", "isolated", "isolated", "split"],
        ("fixed-echo", "reverse"): ["isolated", "split", "split", "isolated"],
        ("allocator", "forward"): ["split", "split-one-arena", "split-one-arena", "split"],
        ("diagnostic", "forward"): ["split", "isolated", "isolated", "split"],
        ("placement", "forward"): ["split", "isolated", "isolated", "split"],
        ("placement", "reverse"): ["isolated", "split", "split", "isolated"],
        ("stock-policy", "forward"): ["stock", "stock-wide-pool", "stock-wide-pool", "stock"],
        ("stock", "forward"): ["stock", "split", "isolated", "isolated", "split", "stock"],
        ("stock", "reverse"): ["isolated", "split", "stock", "stock", "split", "isolated"],
    }[design["cohort"], design["order"]]
    if order != expected:
        raise ValueError(f"unexpected order in {folder}: {order}")
    for name, cell in cells.items():
        sdk = read(folder / name / "sdk.json")
        resources = read(folder / name / "resources.json")
        target_rate = sdk["target_rate"]
        if target_rate:
            starts = sorted(sample["start_unix_nano"] for sample in read(folder / name / "sdk-samples.json"))
            slips = sorted((start - starts[0]) / 1e6 - index * 1000 / target_rate
                           for index, start in enumerate(starts))
            cell["relative_start_schedule_slip_p99_ms"] = slips[len(slips) * 99 // 100]
            cell["relative_start_schedule_slip_max_ms"] = slips[-1]
        cell["elapsed_seconds"] = sdk["elapsed_seconds"]
        cell["stack_cpu_fraction_of_two_cpus"] = cell["stack_cpu_seconds"] / (2 * sdk["elapsed_seconds"])
        cell["stack_user_cpu_ms_per_success"] = resources["stack_cpu"]["user_usec"] / (1000 * cell["successful"])
        cell["stack_system_cpu_ms_per_success"] = resources["stack_cpu"]["system_usec"] / (1000 * cell["successful"])
        cell["processes"] = resources["processes"]
        if "wait_counters" in resources:
            cell["wait_counters"] = resources["wait_counters"]
        cell["live_binaries"] = (folder / name / "initial-binaries.sha256").read_text().splitlines()
        arena_logs = sorted((folder / name).glob("initial-*-arena.txt"))
        if arena_logs:
            cell["arena_config"] = {log.name: log.read_text().splitlines() for log in arena_logs}
        history_cap = folder / name / "initial-history-cap.txt"
        if history_cap.exists():
            cell["history_runtime_blocking_thread_cap"] = history_cap.read_text().strip()
        cell["database_identity"] = (folder / name / "db-after.txt").read_text().splitlines()
    contrasts = [("split", "isolated")]
    if design["cohort"] == "allocator":
        contrasts = [("split", "split-one-arena")]
    if design["cohort"] == "stock-policy":
        contrasts = [("stock", "stock-wide-pool")]
    if design["cohort"] == "stock":
        contrasts.extend([("stock", "split"), ("stock", "isolated")])
    half = len(names) // 2
    pairs = []
    for group in (names[:half], names[half:]):
        layout = {name.split("-", 1)[1]: name for name in group}
        for base, candidate in contrasts:
            first, second = layout[base], layout[candidate]
            pairs.append({
                "comparison": f"{candidate}_vs_{base}",
                "baseline": first,
                "candidate": second,
                "effect_pct": compare(cells, first, second),
            })
    spread = {}
    for layout in sorted(set(order)):
        first, second = [name for name in names if name.endswith(f"-{layout}")]
        spread[layout] = compare(cells, first, second)
    return {
        **design,
        "runner_cpu_model": fields(folder / "cpu.txt", ":")["Model name"].strip(),
        "cpu_topology": (folder / "cpu-topology.txt").read_text().splitlines(),
        "affinity": fields(folder / "cpu-affinity.txt", "="),
        "filesystem": (folder / "filesystem.txt").read_text().splitlines(),
        "image": (folder / "runner-image.txt").read_text().splitlines(),
        "kernel": (folder / "kernel.txt").read_text().strip(),
        "probe_binary_source": (folder / "head.txt").read_text().strip(),
        "harness_source": (folder / "harness-head.txt").read_text().strip(),
        "artifact_sha256": (folder / "artifact.sha256").read_text().strip(),
        "cells": cells,
        "pairs": pairs,
        "within_layout_second_vs_first_pct": spread,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("artifacts", nargs="+", type=Path)
    args = parser.parse_args()
    results = [summarize(path) for path in args.artifacts]
    aggregates = {}
    for result in results:
        group = "/".join(result[key] for key in ("cohort", "shape", "pace"))
        for pair in result["pairs"]:
            key = f"{group}/{pair['comparison']}"
            aggregates.setdefault(key, []).append(pair["effect_pct"])
    by_group = {}
    for key, pairs in sorted(aggregates.items()):
        metrics = {}
        for metric in METRICS:
            values = [pair[metric] for pair in pairs if pair[metric] is not None]
            if values:
                metrics[metric] = {"paired_pct": values, "median_pct": median(values)}
        by_group[key] = metrics
    print(json.dumps({"runs": results, "contrasts": by_group}, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
