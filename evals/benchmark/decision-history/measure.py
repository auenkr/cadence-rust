#!/usr/bin/env python3
"""Measure stack CPU for branch reads using the pinned SQLite WAL/FULL SDK lane."""
import argparse
from collections import Counter, defaultdict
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
        if filename == "run.py":
            source = path.read_text()
            expected = "self.expected[expected_exe]"
            if source.count(expected) != 1:
                raise RuntimeError("pinned media runtime verification has changed")
            # The diagnostic executable is mounted on only the Frontend role.
            exec(compile(source.replace(expected, "self.expected.get(role, " + expected + ")"),
                         str(path), "exec"), module.__dict__)
        else:
            spec.loader.exec_module(module)
        return module

def collect_counts(media, cell, requests):
    # The driver rewrites the end marker after its post-measurement gap queries.
    # Its result file preserves the original measured interval at nanosecond precision.
    sdk = json.loads((cell.out / "sdk.json").read_text())
    window = {key: sdk[key] for key in ("measured_start_utc", "measured_end_utc")}
    if not all(window.values()):
        raise RuntimeError(f"missing SDK timing boundaries: {window}")
    container = media.output(*cell.compose, "ps", "-q", "frontend")
    logs = subprocess.check_output(
        ["docker", "logs", "--since", window["measured_start_utc"],
         "--until", window["measured_end_utc"], container],
        stderr=subprocess.STDOUT, text=True)
    counts = defaultdict(Counter)
    for line in logs.splitlines():
        if "history page counts" not in line:
            continue
        kind = re.search(r"\bkind=(\w+)", line)[1]
        row = counts[kind]
        row["pages"] += 1
        page = {key: int(value) for key, value in re.findall(r"\b([a-z_]+)=(\d+)\b", line)}
        row.update(page)
        row["entirely_repeated_pages"] += int(
            0 < page["accepted_batches"] == page["repeated_batches"])
        row["entirely_seen_in_decision_pages"] += int(
            0 < page["accepted_batches"] == page["seen_in_decision_batches"])
    if not counts["DecisionPoll"]["pages"] or not (
            counts["CloseEvent"]["pages"] or counts["RawCloseEvent"]["pages"]):
        raise RuntimeError(f"incomplete decision / SDK result counts: {dict(counts)}")
    if any(row["skipped_keys"] for row in counts.values()):
        raise RuntimeError("the diagnostic deduplication tracker saturated")
    return {
        "window": window,
        "by_route": {kind: {"totals": row, "per_completion": {k: v / requests for k, v in row.items()}}
                     for kind, row in counts.items() if row["pages"]},
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bundle", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("--frontend", type=Path)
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
        cells = (("echo", 6000, 128), ("activities", 1800, 128), ("history", 64, 8))
        if args.frontend:
            cells = (("echo", 1800, 128), ("activities", 500, 128), ("history", 32, 8))
        for shape, requests, concurrency in cells:
            out = args.out / shape
            out.mkdir()
            data = Path(work) / shape
            data.mkdir()
            cell = media.Cell(out, data, args.bundle, cpus[:2], cpus[2:],
                              None if args.frontend else "perf")
            try:
                cell.setup()
                if args.frontend:
                    path = out / "compose.json"
                    compose = json.loads(path.read_text())
                    frontend = compose["services"]["frontend"]
                    frontend["environment"]["RUST_LOG"] = "warn,decision_history_reads=info"
                    frontend["volumes"].append(f"{args.frontend}:/usr/local/bin/cadence-server-real:ro")
                    media.save(path, compose)
                    cell.expected["frontend"] = media.output("sha256sum", args.frontend).split()[0]
                identities, groups = cell.launch("initial")
                cell.register()
                cell.databases("initial")
                summary.append(media.benchmark(cell, shape, identities, groups, False, requests, concurrency))
                if args.frontend:
                    summary[-1]["history_pages"] = collect_counts(media, cell, requests)
                cell.verify("measured")
                media.save(args.out / "summary.json", summary)
                print(json.dumps(summary[-1]), flush=True)
            finally:
                cell.close()
                subprocess.run(["sudo", "-n", "rm", "-rf", "--", data], check=True)
            if not args.frontend:
                profile = report.perf(args.out)
                if not profile.get(shape, {}).get("frontend", {}).get("inclusive_branch_read_ns"):
                    raise RuntimeError(f"missing attributed Frontend history reads for {shape}")
                media.save(args.out / "profile-summary.json", profile)

if __name__ == "__main__":
    main()
