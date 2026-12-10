#!/usr/bin/env python3
"""Measure stack CPU for branch reads using the pinned SQLite WAL/FULL SDK lane."""
import argparse
import importlib.util
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

PIN = "b1a99c65a7d29914e82874ee1e85133b7677628b"
ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "evals/benchmark/paired"))

def load(out, filename):
    path = out / filename
    path.write_bytes(subprocess.check_output(
        ["git", "show", f"{PIN}:evals/benchmark/sqlite-media/{filename}"], cwd=ROOT))
    if path.suffix == ".py":
        spec = importlib.util.spec_from_file_location(path.stem, path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bundle", type=Path)
    parser.add_argument("out", type=Path)
    args = parser.parse_args()
    media = load(args.out, "run.py")
    report = load(args.out, "report.py")
    load(args.out, "waits.bt")
    media.ROOT = ROOT
    media.PROJECT = "decision-history"
    report.PERF_GROUPS.update({
        "branch_read": re.compile(r"cadence_persistence::history_reader::read_history_branch"),
        "branch_select": re.compile(r"history_reader::(store_read|read_branch_page)|select_from_history_node"),
        "history_decode": re.compile(r"cadence_thrift::history_blob::decode|history_reader::decode_batch"),
    })
    cpus = sorted(os.sched_getaffinity(0))
    if len(cpus) < 4:
        raise RuntimeError("need two service CPUs and two separate SDK CPUs")
    os.sched_setaffinity(0, cpus[2:])
    summary = []
    with tempfile.TemporaryDirectory(prefix="decision-history-", dir=os.environ["RUNNER_TEMP"]) as work:
        mount = media.find_mount(work)
        if mount["fstype"] != "ext4":
            raise RuntimeError(f"ext4 unavailable: {mount}")
        media.save(args.out / "conditions.json", {"mount": mount, "cpus": cpus})
        for shape, requests, concurrency in (("echo", 6000, 128), ("activities", 1800, 128), ("history", 64, 8)):
            out = args.out / shape
            out.mkdir()
            data = Path(work) / shape
            data.mkdir()
            cell = media.Cell(out, data, args.bundle, cpus[:2], cpus[2:], "perf")
            try:
                cell.setup()
                identities, groups = cell.launch("initial")
                cell.register()
                cell.databases("initial")
                summary.append(media.benchmark(cell, shape, identities, groups, False, requests, concurrency))
                cell.verify("measured")
                media.save(args.out / "summary.json", summary)
                print(json.dumps(summary[-1]), flush=True)
            finally:
                cell.close()
                subprocess.run(["sudo", "-n", "rm", "-rf", "--", data], check=True)
            profile = report.perf(args.out)
            if not profile.get(shape, {}).get("frontend", {}).get("inclusive_branch_read_ns"):
                raise RuntimeError(f"missing attributed Frontend history reads for {shape}")
            media.save(args.out / "profile-summary.json", profile)

if __name__ == "__main__":
    main()
