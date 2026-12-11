#!/usr/bin/env python3
"""Calculate paired changes and decide whether the exact candidate needs qualification."""

import json
import os
from pathlib import Path
from statistics import median
import sys


def load(path):
    return json.loads(path.read_text())


def main(out, control, pgo, previous):
    sizes = {
        arm: [int(line.split()[0]) for line in (package / "sizes.txt").read_text().splitlines()]
        for arm, package in (("control", control), ("pgo", pgo), ("previous_pgo", previous))
    }
    keys = ("elf_bytes", "archive_bytes")
    package_growth = {key: after / before - 1
                      for key, before, after in zip(keys, sizes["control"], sizes["pgo"], strict=True)}
    comparisons = {}
    reasons = []
    for shape in ("echo", "activities"):
        layout = out / shape
        cells = load(layout / "sql-backend-summary.json")
        pairs = {}
        for cell in cells:
            arm = cell["arm"]
            tag = f"{cell['repetition'] - 1:02d}-{arm}-c{cell['concurrency']}"
            rss = load(layout / f"rss-{tag}.json")
            cpu = cell["cpu_s_per_1000"]
            stack = sum(value for role, value in cpu.items() if role != "sdk")
            pairs.setdefault(cell["repetition"], {})[arm] = {
                "stack_cpu_ms_per_success": stack, "stack_and_sdk_cpu_ms_per_success": stack + cpu["sdk"],
                "rate": cell["full_workflows_per_second"], "p95_ms": cell["latency_ms"]["p95"],
                "p99_ms": cell["latency_ms"]["p99"], "peak_sum_rss_bytes": rss["peak_sum_rss_bytes"],
                "peak_cgroup_bytes": cell["peak_total_sampled_cgroup_memory_bytes"],
            }
        if len(pairs) != 4:
            raise RuntimeError(f"{shape}: expected four complete pairs")
        changes = [
            {metric: pair["rust"][metric] / before - 1 for metric, before in pair["control"].items()}
            for pair in pairs.values()
        ]
        center = {metric: median(row[metric] for row in changes) for metric in changes[0]}
        comparisons[shape] = {"pairs": pairs, "fractional_changes": changes, "median_change": center}
        if center["stack_cpu_ms_per_success"] > -0.10 or any(
            row["stack_cpu_ms_per_success"] >= 0 for row in changes
        ):
            reasons.append(f"{shape}: stack CPU savings below 10% median or inconsistent across pairs")
        if center["rate"] < -0.03:
            reasons.append(f"{shape}: median completion rate fell over 3%")
        if any(center[metric] > 0.10 for metric in ("p95_ms", "p99_ms", "peak_sum_rss_bytes")):
            reasons.append(f"{shape}: median tail latency or RSS increased over 10%")
    size_budget = min(0.10, *(-shape["median_change"]["stack_cpu_ms_per_success"]
                              for shape in comparisons.values()))
    if any(change > max(0, size_budget) for change in package_growth.values()):
        reasons.append("ELF or archive growth exceeded the smaller CPU gain or 10%, whichever is lower")
    if any(size >= before for size, before in zip(sizes["pgo"], sizes["previous_pgo"], strict=True)):
        reasons.append("Both installed ELF and archive must shrink compared with the previous PGO package")
    decision = {
        "qualify": not reasons, "archive_reasons": reasons,
        "package_sizes": {arm: dict(zip(keys, size, strict=True)) for arm, size in sizes.items()},
        "fractional_package_growth": package_growth, "workloads": comparisons,
    }
    report = json.dumps(decision, indent=2) + "\n"
    print(report)
    (out / "decision.json").write_text(report)
    with open(os.environ["GITHUB_OUTPUT"], "a") as output:
        print(f"qualify={'true' if decision['qualify'] else 'false'}", file=output)


if __name__ == "__main__":
    main(*(Path(arg) for arg in sys.argv[1:]))
