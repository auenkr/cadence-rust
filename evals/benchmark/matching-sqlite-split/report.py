#!/usr/bin/env python3
"""Reduce a downloaded matching-sqlite-split artifact to compact evidence."""
import argparse
import json
from pathlib import Path
import statistics


def load(path):
    return json.loads(path.read_text())


def collect(directory):
    plan = load(directory / "plan.json")
    results = {}
    binary_hashes = {}
    for path in sorted(directory.glob("*/summary.json")):
        cell = path.parent
        lane, rep, arm = cell.name.rsplit("-", 2)
        summary = load(path)
        if not summary["errors"]:
            summary.pop("errors")
        result = load(cell / "runtime-before.json")
        for service, identity in result.items():
            digest = identity["sha256"]
            if digest != binary_hashes.setdefault(service, digest):
                raise ValueError(f"different executable for {service} in {cell}")
        if summary["target_rate"]:
            starts = sorted(s["start_unix_nano"] for s in load(cell / "result-samples.json"))
            if len(starts) > 1:
                interval = (starts[-1] - starts[0]) / 1e9
                gaps = [(end - begin) / 1e6 for begin, end in zip(starts, starts[1:])]
                summary["observed_workflow_starts_per_second"] = (len(starts) - 1) / interval
                summary["median_start_spacing_ms"] = statistics.median(gaps)
                summary["maximum_start_spacing_ms"] = max(gaps)
        recovery = cell / "sigkill-wal-bytes.json"
        if recovery.exists():
            summary["sigkill_wal_bytes"] = load(recovery)
            summary["seeded_queue"] = load(cell / "task-state-seeded.json")
            summary["reopened_queue"] = load(cell / "task-state-restarted.json")
            summary["recovered_queue"] = load(cell / "task-state-recovered.json")
        lock_file = cell / "wal-write-lock-attempts.json"
        if lock_file.exists():
            attempts = load(lock_file)
            summary["lock_syscall_returns"] = attempts
            summary["write_lock_eagain_pct"] = {
                service: 100 * counts.get("-11", 0) / sum(counts.values())
                for service, counts in attempts.items() if counts
            }
        results.setdefault(lane, {}).setdefault(rep, {})[arm] = summary
    comparisons = {}
    for lane, repetitions in results.items():
        for rep, arms in repetitions.items():
            if set(arms) != {"combined", "split"}:
                continue
            combined, split = arms["combined"], arms["split"]
            metrics = ["successful_workflows_per_second", "middle_half_workflows_per_second",
                       "stack_cpu_ms_per_success", "peak_cgroup_mib"]
            comparison = {
                key: 100 * (split[key] / combined[key] - 1)
                for key in metrics if split[key] is not None and combined[key]
            }
            comparisons.setdefault(lane, {})[rep] = comparison
    return {"plan": plan, "live_rust_sha256": binary_hashes, "results": results,
            "split_vs_combined_pct": comparisons}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("artifact_directory", type=Path)
    args = parser.parse_args()
    print(json.dumps(collect(args.artifact_directory), indent=2))


if __name__ == "__main__":
    main()
