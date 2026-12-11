#!/usr/bin/env python3
"""Count notifier operations for exact cohorts from the pinned SDK workload."""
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
TRACE = re.compile(r"DTRACE .*?stage=(notifier_\w+) wf=(\S+) run=(\S+)(.*)")
OPERATIONS = (
    "subscriptions", "forward_tasks_spawned", "forward_tasks_started",
    "forward_tasks_stopped", "subscriber_channels", "adapter_channels",
    "dispatches", "dispatches_without_subscribers", "global_enqueue_attempts",
    "subscriber_send_attempts", "subscriber_messages", "adapter_receive_messages",
    "adapter_messages", "poll_received_messages",
    "forward_receiver_wake_callbacks", "poll_receiver_wake_callbacks",
)


def load_media(out):
    source = subprocess.check_output(
        ["git", "show", f"{PIN}:evals/benchmark/sqlite-media/run.py"], cwd=ROOT, text=True)
    old = "self.expected[expected_exe]"
    if source.count(old) != 1:
        raise RuntimeError(f"pinned harness changed at {old}")
    source = source.replace(old, "self.expected.get(role, self.expected[expected_exe])")
    path = out / "pinned-media-run.py"
    sys.path.insert(0, str(ROOT / "evals/benchmark/paired"))
    spec = importlib.util.spec_from_file_location("sqlite_media", path)
    media = importlib.util.module_from_spec(spec)
    exec(compile(source, str(path), "exec"), media.__dict__)
    media.ROOT = ROOT
    media.PROJECT = "notifier-audit"
    return media


def add_event(counts, stage, values):
    if stage == "notifier_watch":
        for key in ("subscriptions", "forward_tasks_spawned", "subscriber_channels", "adapter_channels"):
            counts[key] += 1
    elif stage == "notifier_forward_start":
        counts["forward_tasks_started"] += 1
    elif stage == "notifier_forward_stop":
        counts["forward_tasks_stopped"] += 1
    elif stage == "notifier_dispatch":
        counts["dispatches"] += 1
        counts["dispatches_without_subscribers"] += values["subscribers"] == 0
        counts["subscriber_send_attempts"] += values["subscribers"]
        counts["subscriber_messages"] += values["sent"]
    elif stage == "notifier_enqueue":
        counts["global_enqueue_attempts"] += 1
    elif stage == "notifier_forward":
        counts["adapter_receive_messages"] += 1
        counts["adapter_messages"] += values["sent"]
    elif stage == "notifier_poll_receive":
        counts["poll_received_messages"] += 1
    elif stage == "notifier_forward_wake":
        counts["forward_receiver_wake_callbacks"] += 1
    elif stage == "notifier_poll_wake":
        counts["poll_receiver_wake_callbacks"] += 1
    else:
        raise RuntimeError(f"Unknown notifier stage: {stage}")


def count(media, cell, requests):
    rows = json.loads((cell.out / "sdk-samples.json").read_text())
    cohort = {(row["workflow_id"], row["run_id"]) for row in rows}
    if len(cohort) != requests:
        raise RuntimeError("SDK cohort size mismatch")
    container = media.output(*cell.compose, "ps", "-q", "history")
    logs = subprocess.check_output(
        ["docker", "logs", container], stderr=subprocess.STDOUT, text=True)
    measured = Counter(dict.fromkeys(OPERATIONS, 0))
    process = measured.copy()
    by_workflow = {}
    for line in logs.splitlines():
        match = TRACE.search(line)
        if not match:
            continue
        stage, workflow, run, details = match.groups()
        values = {key: int(value) for key, value in re.findall(r"(\w+)=(\d+)", details)}
        add_event(process, stage, values)
        if (workflow, run) in cohort:
            add_event(measured, stage, values)
            add_event(by_workflow.setdefault((workflow, run), Counter()), stage, values)
    if len(by_workflow) != requests or any(counts["dispatches"] == 0 for counts in by_workflow.values()):
        raise RuntimeError("Some measured workflows lack a dispatch trace")
    if measured["adapter_messages"] and not all(
        measured[key] for key in ("forward_receiver_wake_callbacks", "poll_receiver_wake_callbacks")
    ):
        raise RuntimeError("Traffic did not exercise both wake probes")
    if any(counts["adapter_receive_messages"] > counts["subscriber_messages"]
           or counts["poll_received_messages"] > counts["adapter_messages"]
           for counts in (measured, process)):
        raise RuntimeError("Delivery accounting is inconsistent")
    # A successful send can wake one receiver, or none if it has yet to park.
    # Initial task scheduling and channel-close wakes are separate from message delivery.
    wakes = measured["subscriber_messages"] + measured["adapter_messages"]
    return {"totals": measured, "all_process_since_boot": process,
            "per_workflow": {key: value / requests for key, value in measured.items()},
            "delivery_wakes_upper_bound": wakes,
            "adapter_initial_schedules": measured["forward_tasks_spawned"],
            "adapter_input_close_wakes_upper_bound": measured["forward_tasks_spawned"],
            "dispatches_per_workflow_histogram":
                Counter(counts["dispatches"] for counts in by_workflow.values())}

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
        cells = (("echo", 1000), ("activities", 350))
        for shape, requests in cells:
            activities = 1 if shape == "echo" else 10
            name = shape + "-fixed"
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
                result["operations"] = count(media, cell, requests)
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
