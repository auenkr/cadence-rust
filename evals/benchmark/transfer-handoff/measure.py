#!/usr/bin/env python3
"""Measure transfer counters during the pinned two-CPU SQLite SDK workload."""
import argparse
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import tempfile
from urllib.request import urlopen

MEDIA_PIN = "b1a99c65a7d29914e82874ee1e85133b7677628b"
ROOT = Path(__file__).resolve().parents[3]
PORT = 9090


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


def scrape(media, cell, phase):
    for role in ("history", "matching"):
        container = media.output(*cell.compose, "ps", "-q", role)
        address = media.output(
            "docker", "inspect", "--format",
            "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", container)
        with urlopen(f"http://{address}:{PORT}/metrics", timeout=10) as response:
            (cell.out / f"{phase}-{role}.prom").write_bytes(response.read())


def measure(media, cell, shape, identities, groups, requests):
    snapshot = media.extra_snapshot
    observations = 0

    def with_counters(groups):
        nonlocal observations
        if observations == 0:
            scrape(media, cell, "before")
        result = snapshot(groups)
        if observations == 1:
            scrape(media, cell, "after")
        observations += 1
        return result

    media.extra_snapshot = with_counters
    try:
        result = media.benchmark(cell, shape, identities, groups, False, requests, 128)
        if observations != 2:
            raise RuntimeError(f"expected two CPU snapshots, observed {observations}")
        return result
    finally:
        media.extra_snapshot = snapshot


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bundle", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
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
        for shape, requests in (("echo", 6000), ("activities", 1800)):
            out = args.out / shape
            out.mkdir()
            data = Path(work) / shape
            data.mkdir()
            cell = media.Cell(out, data, args.bundle, cpus[:2], cpus[2:], None)
            try:
                cell.setup()
                path = out / "compose.json"
                compose = json.loads(path.read_text())
                for role in ("history", "matching"):
                    compose["services"][role]["environment"]["PROMETHEUS_ENDPOINT"] = f"0.0.0.0:{PORT}"
                media.save(path, compose)
                identities, groups = cell.launch("initial")
                cell.register()
                original = cell.databases("initial")
                summary.append(measure(media, cell, shape, identities, groups, requests))
                cell.verify("measured")
                cell.recovery(identities, original, 1 if shape == "echo" else 10)
                media.save(args.out / "summary.json", summary)
                print(json.dumps(summary[-1]), flush=True)
            finally:
                cell.close()
                subprocess.run(["sudo", "-n", "rm", "-rf", "--", data], check=True)


if __name__ == "__main__":
    main()
