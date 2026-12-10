#!/usr/bin/env python3
"""Count ordinary server operations for exact cohorts from the pinned SDK workload."""
from collections import Counter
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
STAGES = {
    "audit_add_activity", "audit_record_activity_started", "audit_decision_complete",
    "audit_create_commit", "audit_update_append", "audit_update_commit",
    "d_add_decision_sent", "d2_add_decision_returned", "e_record_started_received",
    "g_record_started_returned",
}
TRACE = re.compile(r"DTRACE .*?stage=(\w+) wf=(\S+) run=(\S+)(.*)")


def load_media(out):
    source = subprocess.check_output(
        ["git", "show", f"{PIN}:evals/benchmark/sqlite-media/run.py"], cwd=ROOT, text=True)
    checks = {
        "self.expected[expected_exe]": "self.expected.get(role, self.expected[expected_exe])",
        '"-sticky=false"': '"-sticky=" + ("true" if SDK_STICKY else "false")',
    }
    for old, new in checks.items():
        if source.count(old) != 1:
            raise RuntimeError(f"pinned harness changed at {old}")
        source = source.replace(old, new)
    path = out / "pinned-media-run.py"
    sys.path.insert(0, str(ROOT / "evals/benchmark/paired"))
    spec = importlib.util.spec_from_file_location("sqlite_media", path)
    media = importlib.util.module_from_spec(spec)
    exec(compile(source, str(path), "exec"), media.__dict__)
    media.ROOT = ROOT
    media.PROJECT = "local-dispatch-audit"
    return media


def count(media, cell, requests, activities, sticky):
    rows = json.loads((cell.out / "sdk-samples.json").read_text())
    cohort = {(row["workflow_id"], row["run_id"]): Counter() for row in rows}
    if len(cohort) != requests:
        raise RuntimeError("SDK cohort size mismatch")
    container = media.output(*cell.compose, "ps", "-q", "history")
    logs = subprocess.check_output(
        ["docker", "logs", container], stderr=subprocess.STDOUT, text=True)
    for line in logs.splitlines():
        match = TRACE.search(line)
        if not match or match[1] not in STAGES or (match[2], match[3]) not in cohort:
            continue
        c = cohort[match[2], match[3]]
        c[match[1]] += 1
        c.update({key: int(value) for key, value in re.findall(
            r"\b(local|request_eager|eager|events)=(\d+)", match[4])})
    totals = Counter()
    exceptional = Counter()
    for c in cohort.values():
        totals.update(c)
        for key, ok in {
            "create_once": c["audit_create_commit"] == 1,
            "decision_admission": c["d_add_decision_sent"] == c["e_record_started_received"],
            "decision_return": c["g_record_started_returned"] == c["e_record_started_received"],
            "decision_terminal": c["audit_decision_complete"] ==
                c["g_record_started_returned"] + c["eager"],
            "activity_route": c["local"] + c["audit_record_activity_started"] == activities,
            "activity_admission": c["audit_add_activity"] == c["audit_record_activity_started"],
            "sticky_request": (c["request_eager"] > 0) == sticky,
            "commit_presence": c["audit_update_commit"] >= c["audit_update_append"] > 0,
        }.items():
            if not ok:
                exceptional[key] += 1
    if not totals["audit_decision_complete"] or not totals["local"] or exceptional["create_once"]:
        raise RuntimeError(f"missing trace records: {totals}, {exceptional}")
    return {"totals": totals, "per_workflow": {k: v / requests for k, v in totals.items()},
            "workflows_with_count_mismatch": exceptional}


def main(bundle, binaries, out):
    media = load_media(out)
    cpus = sorted(os.sched_getaffinity(0))
    if len(cpus) < 4:
        raise RuntimeError("need two service CPUs and two SDK CPUs")
    os.sched_setaffinity(0, cpus[2:])
    summary = []
    with tempfile.TemporaryDirectory(dir=os.environ["RUNNER_TEMP"]) as work:
        mount = media.find_mount(work)
        if mount["fstype"] != "ext4":
            raise RuntimeError(f"need ext4: {mount}")
        media.save(out / "conditions.json", {"mount": mount, "cpus": cpus})
        cells = (("echo", 1000, False), ("activities", 350, False),
                 ("echo", 1000, True), ("activities", 350, True))
        for shape, requests, sticky in cells:
            media.SDK_STICKY = sticky
            activities = 1 if shape == "echo" else 10
            name = shape + ("-sticky-diagnostic" if sticky else "-fixed")
            results, data = out / name, Path(work) / name
            results.mkdir()
            data.mkdir()
            cell = media.Cell(results, data, bundle, cpus[:2], cpus[2:], None)
            try:
                cell.setup()
                path = results / "compose.json"
                compose = json.loads(path.read_text())
                for role, exe in (("history", "cadence-history"),
                                  ("frontend", "cadence-server-real"),
                                  ("matching", "cadence-server-real")):
                    service = compose["services"][role]
                    service["volumes"].append(f"{binaries / exe}:/usr/local/bin/{exe}:ro")
                    cell.expected[role] = media.output("sha256sum", binaries / exe).split()[0]
                env = compose["services"]["history"]["environment"]
                env.update(CADENCE_TRACE_DECISION="1", RUST_LOG="warn,decision_trace=info")
                media.save(path, compose)
                identities, groups = cell.launch("initial")
                cell.register()
                databases = cell.databases("initial")
                result = media.benchmark(cell, shape, identities, groups, False, requests, 128)
                result["operations"] = count(media, cell, requests, activities, sticky)
                summary.append(result)
                cell.verify("measured")
                media.save(out / "summary.json", summary)
                cell.recovery(identities, databases, activities)
                print(json.dumps(result), flush=True)
            finally:
                cell.close()
                subprocess.run(["sudo", "-n", "rm", "-rf", "--", data], check=True)


if __name__ == "__main__":
    main(*map(Path, sys.argv[1:]))
