#!/usr/bin/env python3
"""Measure transfer counters during the pinned two-CPU SQLite SDK workload."""
import argparse
from collections import Counter
import importlib.util
import json
import os
import re
from pathlib import Path
import subprocess
import tempfile

MEDIA_PIN = "b1a99c65a7d29914e82874ee1e85133b7677628b"
ROOT = Path(__file__).resolve().parents[3]
EXPERIMENT = "CADENCE_EXPERIMENT_TRANSFER_CACHE_PAGES"


def load_media(out):
    source = out / "pinned-media-run.py"
    source.write_bytes(subprocess.check_output(
        ["git", "show", f"{MEDIA_PIN}:evals/benchmark/sqlite-media/run.py"], cwd=ROOT))
    # The pinned module resolves paired helpers relative to its source path.
    import sys
    sys.path.insert(0, str(ROOT / "evals/benchmark/paired"))
    spec = importlib.util.spec_from_file_location("sqlite_media", source)
    media = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(media)
    media.ROOT = ROOT
    media.PROJECT = "durable-transfer-handoff"
    return media


def collect_counts(media, cell, requests):
    def timestamp(name):
        ns = (cell.out / name).stat().st_mtime_ns
        return f"{ns // 10**9}.{ns % 10**9:09d}"

    counts = Counter()
    for role in ("history", "matching"):
        container = media.output(*cell.compose, "ps", "-q", role)
        lines = subprocess.check_output(
            ["docker", "logs", "--since", timestamp("ready"), "--until", timestamp("end"), container],
            stderr=subprocess.STDOUT, text=True)
        for line in lines.splitlines():
            stage = re.search(r"DTRACE .*?stage=(\w+)|HOPTRACE .*?boundary=(\w+)", line)
            if stage:
                counts[f"{role}.{stage[1] or stage[2]}"] += 1
                if stage[1] == "transfer_cached_page_batch":
                    ranges = int(line.split("ranges=", 1)[1].split()[0])
                    counts["history.transfer_cache_ranges_batched"] += ranges
                    counts["history.transfer_cache_reads_avoided"] += ranges - 1
            if role == "history" and "cached-immediate-queue-reader" in line:
                if "cache hit " in line:
                    counts["history.transfer_cache_hit"] += 1
                if "cache miss " in line:
                    counts["history.transfer_cache_miss"] += 1
            if role == "history" and "component=transfer-queue-v2" in line:
                if "processing new tasks " in line:
                    counts["history.transfer_range_advance"] += 1
                if "merge slice to virtual queue " in line:
                    counts["history.transfer_merge_attempt"] += 1
                if "DTRACE queuev2 load wait_ms=" in line:
                    counts["history.transfer_load_wakeup"] += 1
                if "got tasks from virtual queue counter=" in line:
                    counts["history.transfer_loaded"] += int(line.split("counter=", 1)[1].split()[0])

    if not counts["history.transfer_cache_hit"] and not counts["history.transfer_cached_page_batch"]:
        raise RuntimeError("transfer cache trace is missing")
    for key in ("history.transfer_range_advance", "history.d_add_decision_sent", "history.transfer_loaded"):
        if not counts[key]:
            raise RuntimeError(f"missing required transfer trace {key}")
    return {"counts": dict(counts), "per_workflow": {key: n / requests for key, n in counts.items()}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bundle", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--pair", action="store_true")
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    media = load_media(args.out)
    cpus = sorted(os.sched_getaffinity(0))
    if len(cpus) < 4:
        raise RuntimeError("need two service CPUs and two separate SDK CPUs")
    os.sched_setaffinity(0, cpus[2:])
    summary = []
    with tempfile.TemporaryDirectory(prefix="durable-transfer-", dir=os.environ["RUNNER_TEMP"]) as work:
        mount = media.find_mount(work)
        if mount["fstype"] != "ext4":
            raise RuntimeError(f"ext4 unavailable: {mount}")
        media.save(args.out / "conditions.json", {"mount": mount, "cpus": cpus})
        cells = []
        for shape, requests, diagnostic_requests in (("echo", 6000, 1000), ("activities", 1800, 350)):
            orders = (("stock", "reuse"), ("reuse", "stock")) if args.pair else (("stock",),)
            for pair, order in enumerate(orders, 1):
                cells.extend((shape, requests, False, arm, pair) for arm in order)
            arms = ("stock", "reuse") if args.pair else ("stock",)
            cells.extend((shape, diagnostic_requests, True, arm, 0) for arm in arms)
        for shape, requests, trace, arm, pair in cells:
            out = args.out / f"{shape}-{'trace' if trace else pair}-{arm}"
            out.mkdir()
            data = Path(work) / out.name
            data.mkdir()
            cell = media.Cell(out, data, args.bundle, cpus[:2], cpus[2:], None)
            try:
                cell.setup()
                path = out / "compose.json"
                compose = json.loads(path.read_text())
                if arm == "reuse":
                    compose["services"]["history"]["environment"][EXPERIMENT] = "1"
                if trace:
                    for role in ("history", "matching"):
                        compose["services"][role]["environment"]["CADENCE_TRACE_DECISION"] = "1"
                    compose["services"]["history"]["environment"]["RUST_LOG"] = (
                        "warn,decision_trace=info,cadence_history::wiring::assembly::queue_v2_wiring=debug")
                media.save(path, compose)
                identities, groups = cell.launch("initial")
                cell.register()
                original = cell.databases("initial")
                result = media.benchmark(cell, shape, identities, groups, False, requests, 128)
                result.update(arm=arm, pair=pair, diagnostic=trace)
                if trace:
                    result.update(collect_counts(media, cell, requests))
                    media.save(out / "counts.json", result["counts"])
                summary.append(result)
                cell.verify("measured")
                cell.recovery(identities, original, 1 if shape == "echo" else 10)
                media.save(args.out / "summary.json", summary)
                print(json.dumps(summary[-1]), flush=True)
            finally:
                cell.close()
                subprocess.run(["sudo", "-n", "rm", "-rf", "--", data], check=True)


if __name__ == "__main__":
    main()
