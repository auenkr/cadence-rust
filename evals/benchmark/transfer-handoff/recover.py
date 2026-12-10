#!/usr/bin/env python3
"""Crash and fence the repeated decision transfer in a durable SQLite SDK echo."""
import argparse
from contextlib import closing
from hashlib import sha256
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import tempfile

from measure import EXPERIMENT, load_media


ECHO_EVENTS = [
    "WorkflowExecutionStarted",
    "DecisionTaskScheduled", "DecisionTaskStarted", "DecisionTaskCompleted",
    "ActivityTaskScheduled", "ActivityTaskStarted", "ActivityTaskCompleted",
    "DecisionTaskScheduled", "DecisionTaskStarted", "DecisionTaskCompleted",
    "WorkflowExecutionCompleted",
]


def task_snapshot(data, task):
    coordinates = (task["shard_id"], task["task_id"])
    uri = (data / "cadence.db").as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=3)) as connection:
        row = connection.execute(
            "SELECT data, data_encoding FROM transfer_tasks WHERE shard_id = ? AND task_id = ?",
            coordinates).fetchone()
        range_id, = connection.execute(
            "SELECT range_id FROM shards WHERE shard_id = ?", coordinates[:1]).fetchone()
    return {"range_id": range_id, "transfer_sha256": sha256(row[0]).hexdigest() if row else None,
            "encoding": row[1] if row else None}


def fence(data, task, old_range):
    # The fixture is owned by the service container UID. A runner-side writer
    # changes only the durable range, independently of the paused owner.
    program = """
from contextlib import closing
import sqlite3
import sys

database, shard, previous_range = sys.argv[1:]
new_range = int(previous_range) + 1
with closing(sqlite3.connect(database, timeout=3)) as connection, connection:
    connection.execute("PRAGMA synchronous = FULL")
    cursor = connection.execute(
        "UPDATE shards SET range_id = ? WHERE shard_id = ? AND range_id = ?",
        (new_range, int(shard), int(previous_range)))
    if cursor.rowcount != 1:
        raise RuntimeError("could not advance the expected lease")
"""
    subprocess.run(["sudo", "-n", "python3", "-c", program, str(data / "cadence.db"),
                    str(task["shard_id"]), str(old_range)], check=True)
    return old_range + 1


def validate_history(history):
    events = history["events"] if isinstance(history, dict) else history
    if [event["eventType"] for event in events] != ECHO_EVENTS:
        raise RuntimeError(f"unexpected SDK history: {[event['eventType'] for event in events]}")
    if [event["eventId"] for event in events] != list(range(1, 12)):
        raise RuntimeError("SDK history contains gaps or duplicate event IDs")
    linked_events = [(3, 2), (4, 2), (6, 5), (7, 5), (9, 8), (10, 8)]
    for event_id, scheduled_id in linked_events:
        kind = ECHO_EVENTS[event_id - 1]
        attrs = events[event_id - 1][kind[0].lower() + kind[1:] + "EventAttributes"]
        if attrs["scheduledEventId"] != scheduled_id:
            raise RuntimeError(f"wrong scheduled event link for event {event_id}")
    activity = events[6]["activityTaskCompletedEventAttributes"]
    workflow = events[10]["workflowExecutionCompletedEventAttributes"]
    started = events[0]["workflowExecutionStartedEventAttributes"]
    if activity["result"] != started["input"] or workflow["result"] != started["input"]:
        raise RuntimeError("SDK payload changed across transfer recovery")


def recover(media, cell, phase):
    cell.setup()
    compose_path = cell.out / "compose.json"
    compose = json.loads(compose_path.read_text())
    compose["services"]["history"]["environment"].update({
        EXPERIMENT: "1",
        "CADENCE_TRANSFER_FAULT": phase,
        "CADENCE_TRACE_DECISION": "1",
        "RUST_LOG": "warn,decision_trace=info,cadence_history::shard_context=info",
    })
    media.save(compose_path, compose)
    initial, _ = cell.launch("initial")
    cell.register()
    databases = cell.databases("initial")
    env = {**os.environ, "GOMAXPROCS": str(len(cell.driver_cpus))}
    sdk_output = cell.out / "sdk.json"
    marks = {name: cell.out / name for name in ("start", "ready", "end")}
    sdk_command = [
        "taskset", "-c", ",".join(map(str, cell.driver_cpus)),
        str(cell.bundle / "cadence-benchmark"),
        "-endpoint", f"127.0.0.1:{media.CLIENT_PORT}", "-domain", "benchmark",
        "-label", f"transfer-{phase}", "-shape", "echo", "-payload-bytes", "16",
        "-sticky=false", "-warmup", "0", "-requests", "1", "-concurrency", "1",
        "-measurement-start-file", str(marks["start"]),
        "-collector-ready-file", str(marks["ready"]),
        "-measurement-end-file", str(marks["end"]),
        "-output", str(sdk_output),
    ]
    media.save(cell.out / "sdk-command.json", sdk_command)
    marker = cell.data / "transfer-fault.json"
    with (cell.out / "sdk.log").open("w") as sdk_log:
        sdk = subprocess.Popen(sdk_command, env=env, stdout=sdk_log, stderr=subprocess.STDOUT)
        try:
            media.wait_until(lambda: marks["start"].exists() or sdk.poll() is not None, 45)
            if sdk.poll() is not None or marks["end"].exists():
                raise RuntimeError("SDK exited before it started the requested workload")
            sdk_hash = media.digest_live(sdk.pid)
            if sdk_hash != (cell.bundle / "driver.sha256").read_text().split()[0]:
                raise RuntimeError(f"unexpected SDK live SHA-256 {sdk_hash}")
            media.save(cell.out / "driver.json", {"pid": sdk.pid, "sha256": sdk_hash})
            marks["ready"].touch()
            media.wait_until(lambda: marker.exists() or sdk.poll() is not None, 45)
            if not marker.exists():
                raise RuntimeError("SDK exited without reaching the fault checkpoint")
            task = json.loads(marker.read_text())
            if task["phase"] != phase or task["schedule_id"] != 8:
                raise RuntimeError(f"unexpected intercepted task: {task}")
            media.save(cell.out / "checkpoint.json", task)
            original = task_snapshot(cell.data, task)
            if not original["transfer_sha256"]:
                raise RuntimeError("the intercepted transfer row has been lost or acknowledged")
            media.save(cell.out / "before-fault-row.json", original)
            history = initial["history"]["container"]
            lines = subprocess.check_output(["docker", "logs", history], stderr=subprocess.STDOUT, text=True)
            trace = [line for line in lines.splitlines() if task["workflow_id"] in line and "DTRACE" in line]
            (cell.out / "trace-before-fault.log").write_text("\n".join(trace) + "\n")
            dispatched = any("stage=d2_add_decision_returned" in line and "schedule_id=8" in line
                             for line in trace)
            if dispatched != (phase == "dispatch"):
                raise RuntimeError("the targeted decision crossed the wrong Matching boundary")
            if phase == "fence":
                advanced_range = fence(cell.data, task, original["range_id"])
                media.save(cell.out / "fence.json", {"new_range_id": advanced_range})
                marker.with_suffix(".resume").touch()
            else:
                cell.run(["docker", "kill", "--signal", "KILL", history], "sigkill")
                status = json.loads(media.output("docker", "inspect", "--format", "{{json .State}}", history))
                media.save(cell.out / "crashed-state.json", status)
                if status["Running"] or status["OOMKilled"] or status["ExitCode"] != 137:
                    raise RuntimeError("expected an externally injected History SIGKILL")
                if task_snapshot(cell.data, task) != original:
                    raise RuntimeError("the committed row changed before recovery")
                cell.run(["docker", "start", history], "history-restart")
            if sdk.wait(timeout=90):
                raise RuntimeError("the original SDK execution did not complete")
        finally:
            if sdk.poll() is None:
                sdk.kill()
                sdk.wait()
    sdk_result = json.loads(sdk_output.read_text())
    if sdk_result["successful"] != 1 or sdk_result["failed"] != 0:
        raise RuntimeError(f"unexpected SDK result: {sdk_result}")
    recovered, _ = cell.verify("recovered")
    for role in recovered:
        restarted = phase != "fence" and role == "history"
        if (initial[role]["pid"] != recovered[role]["pid"]) != restarted:
            raise RuntimeError(f"unexpected restart state for {role}")
    if cell.databases("recovered") != databases:
        raise RuntimeError("recovery changed database identity")
    sample, = json.loads((cell.out / "sdk-samples.json").read_text())
    if (sample["workflow_id"], sample["run_id"]) != (task["workflow_id"], task["run_id"]):
        raise RuntimeError("SDK completed a different run")
    path = cell.out / "recovered-history.json"
    cli = cell.cli_args("workflow", "show", "--wid", task["workflow_id"], "--rid", task["run_id"],
                        "--output_filename", str(path))
    media.wait_until(lambda: cell.run(cli, "read-recovered-history", check=False, timeout=10).returncode == 0, 30)
    validate_history(json.loads(path.read_text()))
    media.wait_until(lambda: task_snapshot(cell.data, task)["transfer_sha256"] is None, 75)
    after = task_snapshot(cell.data, task)
    if after["range_id"] <= original["range_id"] + (phase == "fence"):
        raise RuntimeError("the interrupted workflow did not advance its durable ownership")
    media.save(cell.out / "after-ack-row.json", after)
    return {"task": task, "before": original, "after": after,
            "sdk_elapsed_seconds": sdk_result["elapsed_seconds"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--bundle", required=True, type=Path)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    media = load_media(args.out)
    cpus = sorted(os.sched_getaffinity(0))
    if len(cpus) < 4:
        raise RuntimeError("need two service CPUs and two separate SDK CPUs")
    os.sched_setaffinity(0, cpus[2:])
    results = {}
    with tempfile.TemporaryDirectory(prefix="transfer-recovery-", dir=os.environ["RUNNER_TEMP"]) as tmp:
        mount = media.find_mount(tmp)
        if mount["fstype"] != "ext4":
            raise RuntimeError(f"ext4 unavailable: {mount}")
        media.save(args.out / "conditions.json", {"mount": mount, "cpus": cpus})
        for phase in ("commit", "dispatch", "fence"):
            data = Path(tmp) / phase
            data.mkdir()
            out = args.out / phase
            out.mkdir()
            cell = media.Cell(out, data, args.bundle, cpus[:2], cpus[2:], None)
            try:
                results[phase] = recover(media, cell, phase)
                media.save(args.out / "recovery-summary.json", results)
            finally:
                cell.close()
                subprocess.run(["sudo", "-n", "rm", "-rf", "--", data], check=True)


if __name__ == "__main__":
    main()
