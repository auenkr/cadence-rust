"""Render paired SDK suite summaries without assuming a specific benchmark run."""
import argparse
import hashlib
import json
import math
import re
from pathlib import Path
import statistics


SERVICES = ("frontend", "matching", "history", "worker")
STACK = SERVICES + ("mysql",)


def verified_deployment(manifest, key, arm, service=None):
    if service is not None and manifest.get("service") != service:
        return False
    if manifest.get("service") != "all":
        return True
    actual = manifest.get("running_sha256", {}).get(key, {})
    for service in SERVICES:
        prefix = f"rust_{service}" if arm == "rust" and service in ("history", "worker") else arm
        digest = manifest.get(prefix + "_binary_sha256", "").split()
        if not digest or not re.fullmatch(r"[a-f0-9]{64}", digest[0]) or actual.get(service) != digest[0]:
            return False
    return True


def verified_outage(fault):
    blocked = fault.get("blocked_unix_seconds")
    restored = fault.get("restored_unix_seconds")
    return (fault.get("kind") == "mysql TCP INPUT DROP"
            and all(isinstance(t, (int, float)) and math.isfinite(t) and t > 0
                    for t in (blocked, restored))
            and restored - blocked >= 3)


def median(values):
    values = list(values)
    if not values or None in values:
        return None
    return statistics.median(values)


def fmt(value):
    return "unavailable" if value is None else f"{value:.2f}"


def arm_runs(stage, arm):
    return {k: v for k, v in stage["runs"].items() if k.endswith("-" + arm)}


def aggregate(stage, arm, service=None):
    manifest = stage.get("manifest", {})
    count = manifest.get("repetitions", 3)
    offset = manifest.get("repetition_offset", 0)
    expected = {f"{i:02}-{arm}" for i in range(offset, offset + count)}
    arrivals = math.ceil(stage["rate"] * manifest.get("duration", 30))
    records = arm_runs(stage, arm)
    runs = list(records.values())
    complete = (
        count > 0 and arrivals > 0 and records.keys() == expected
        and all(verified_deployment(manifest, key, arm, service) for key in expected)
        and stage.get("exit_code") == 0 and not stage.get("failures")
        and all(r["measured"] == r["correct"] == arrivals and not r["errors"]
                and r.get("generator_valid") is True for r in runs)
    )
    # Keep counts for diagnostics. Partial repetitions cannot supply medians.
    valid = runs if complete else []
    resources = []
    for run in valid:
        containers = run.get("resources", {}).get("containers", {})
        resources.append({
            service: next((v for k, v in containers.items()
                           if k.endswith(f"-{service}-1")), {})
            for service in STACK
        })

    def total(metric, scale=1, names=SERVICES):
        values = [[core[s].get(metric) for s in names] for core in resources]
        return median(None if None in row else sum(row) / scale for row in values)

    return {
        "complete": complete,
        "target_met": complete and all(r.get("target_met") is True for r in runs),
        "runs": len(runs), "expected": count,
        "correct": sum(r["correct"] for r in runs),
        "errors": sum(sum(r["errors"].values()) for r in runs),
        "throughput": median(r.get("completions_per_second") for r in valid),
        "latency": {
            p: median(r.get("latency_ms", {}).get("completion_ms", {}).get(p) for r in valid)
            for p in ("p50", "p95", "p99")
        },
        "cpu": total("average_cpu_cores"),
        "stack_cpu_ms_per_workflow": total("cpu_seconds", arrivals / 1000, STACK),
        "mysql_cpu_ms_per_workflow": total("cpu_seconds", arrivals / 1000, ("mysql",)),
        "memory": total("peak_cgroup_memory_bytes", 1048576),
        "rss": total("peak_summed_process_rss_bytes", 1048576),
        "per_service": {
            s: [median(core[s].get(metric) for core in resources)
                for metric in ("average_cpu_cores", "peak_cgroup_memory_bytes",
                               "peak_summed_process_rss_bytes")]
            for s in SERVICES
        },
    }


def build(paths, statuses):
    if not paths:
        raise ValueError("no suite-summary.json artifacts")
    lines = ["# Cadence SDK benchmark", "",
             "Medians use complete repetitions for each deployment. CPU and memory cover "
             "Frontend, Matching, History and system Worker. Memory sums sampled container peaks. "
             "Compare resources only at matched completion rates.", ""]
    for run in statuses:
        lines.append(f"- [{run.get('service', 'CI')}]({run['url']}) {run['conclusion']} "
                     f"at `{run['headSha']}`")

    for path in sorted(paths):
        suite = json.loads(path.read_text())
        if not suite["stages"]:
            raise ValueError(f"empty suite in {path}")
        lines.extend(["", f"## {suite['service']}", ""])
        passing = {"go": [], "rust": []}
        for stage in suite["stages"]:
            manifest = stage.get("manifest", {})
            lines.extend([f"### {stage['mode']} at {stage['rate']} starts/s", "",
                          f"Source `{manifest.get('source_head') or suite.get('source_head') or 'unknown'}` "
                          f"· harness `{manifest.get('head', 'unknown')}` "
                          f"· exit code `{stage.get('exit_code', 'unknown')}`", ""])
            if manifest.get("scope"):
                lines.extend([manifest["scope"], ""])
            diagnostic = manifest.get("alternate_smt", False)
            if diagnostic:
                lines.extend(["**Alternate SMT placement (diagnostic only).**", ""])
            cpus = manifest.get("cpu_affinity", {}).get("services_and_db", [])
            siblings = manifest.get("thread_siblings", {})
            if len(cpus) == 2 and all(str(cpu) in siblings for cpu in cpus):
                same = siblings[str(cpus[0])] == siblings[str(cpus[1])]
                placement = "share a core" if same else "span two cores"
                lines.extend([f"Service and MySQL CPUs {cpus[0]} and {cpus[1]} {placement} "
                              "according to the runner topology.", ""])
            if stage.get("failures"):
                lines.extend(["Recorded failures in " + ", ".join(sorted(stage["failures"])), ""])
            lines.extend([
                "| Arm | Runs | Result | Correct | Errors | Completions/s | p50 ms | p95 ms | p99 ms | CPU cores | Peak MiB | RSS MiB |",
                "|---|---|---|---|---|---|---|---|---|---|---|---|",
            ])
            details = []
            for arm in ("go", "rust"):
                result = aggregate(stage, arm, suite["service"])
                status = "target met" if result["target_met"] else "target missed"
                if stage["mode"] == "capacity" and result["target_met"] and not diagnostic:
                    passing[arm].append(stage["rate"])
                if stage["mode"] == "recovery":
                    runs = arm_runs(stage, arm).values()
                    times = [r["recovery"]["seconds_after_restore"] for r in runs
                             if r.get("recovery", {}).get("recovered") and verified_outage(r.get("fault", {}))]
                    status = "recovered" if len(times) == result["expected"] else "recovery missed"
                    details.append(f"- {arm} recovered in {len(times)}/{result['expected']} runs. "
                                   f"Median seconds among recoveries {fmt(median(times))}.")
                if not result["complete"]:
                    status = "incomplete or invalid"
                metrics = [result["throughput"], *result["latency"].values(),
                           result["cpu"], result["memory"], result["rss"]]
                lines.append(f"| {arm} | {result['runs']}/{result['expected']} | {status} | "
                             f"{result['correct']} | {result['errors']} | "
                             + " | ".join(map(fmt, metrics)) + " |")
                if result["stack_cpu_ms_per_workflow"] is not None:
                    details.append(
                        f"- {arm} services and MySQL used {fmt(result['stack_cpu_ms_per_workflow'])} "
                        f"CPU-ms per workflow, including {fmt(result['mysql_cpu_ms_per_workflow'])} "
                        "CPU-ms for MySQL. The measurement includes drain time.")
                for name, (cpu, memory, rss) in result["per_service"].items():
                    if cpu is not None:
                        mib = [fmt(v / 1048576 if v is not None else None) for v in (memory, rss)]
                        details.append(f"- {arm} {name} used {fmt(cpu)} cores, "
                                       f"{mib[0]} MiB peak and {mib[1]} MiB RSS.")
            lines.extend(["", *details, ""])
            for key in ("rust_tree", "go_tree", "sdk_lock_sha256", "driver_sha256",
                        "go_binary_sha256", "rust_binary_sha256", "rust_history_binary_sha256", "rust_worker_binary_sha256"):
                if key in manifest:
                    lines.append(f"- {key} `{manifest[key]}`")
            for arm, text in stage.get("resolved_compose", {}).items():
                lines.append(f"- {arm} Compose SHA-256 `{hashlib.sha256(text.encode()).hexdigest()}`")
            lines.append("")
        for arm, rates in passing.items():
            if rates:
                lines.append(f"- Highest passing tested rate for {arm} was {max(rates)} starts/s.")
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("downloads", type=Path)
    parser.add_argument("--statuses", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    paths = list(args.downloads.rglob("suite-summary.json"))
    report = build(paths, json.loads(args.statuses.read_text()))
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(report)


if __name__ == "__main__":
    main()
