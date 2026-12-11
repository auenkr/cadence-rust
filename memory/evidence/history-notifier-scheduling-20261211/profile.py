#!/usr/bin/env python3
"""Attribute uninstrumented stock CPU-clock samples to History notifier scopes."""
import gzip
import hashlib
import json
from pathlib import Path
import re
import sys
import zipfile

DIGEST = "ffce8bd249462941b5067d965c17bb7811d7ea9910ce53826445d832faec98ab"
BLOCK = re.compile(r"^\s*(\d+)/\d+\s+(\d+) cpu-clock:", re.MULTILINE)
FORWARD = r"NotifierAdapter[^\n]*::watch_history_event::\{closure"
WATCH = r"NotifierAdapter[^\n]*::(?:unwatch_history_event|watch_history_event)"
DISPATCH = (
    r"cadence_history::[^\n]*(?:notify_history_event|notify_new_history_event|"
    r"dispatch_history_event_notification|enqueue_history_event_notification)"
)
HISTORY_POLL = r"cadence_history::[^\n]*(?:poll_mutable_state|long_poll_for_event_id)"
FRONTEND_POLL = r"cadence_frontend::[^\n]*(?:poll_mutable_state|get_workflow_execution_history)"
SCOPES = {
    "forward_task": {"history": FORWARD},
    "subscription_and_forwarding": {"history": WATCH},
    "notification_production_and_dispatch": {"history": DISPATCH},
    "notifier_union": {"history": "|".join((WATCH, DISPATCH))},
    "entire_named_poll_and_notifier_union": {
        "history": "|".join((WATCH, DISPATCH, HISTORY_POLL)),
        "frontend": FRONTEND_POLL,
    },
}


def read_cell(archive, row):
    name = row["cell"]
    identities = json.loads(archive.read(f"{name}/initial-runtime.json"))
    driver = json.loads(archive.read(f"{name}/driver.json"))
    pids = {int(identity["pid"]): role for role, identity in identities.items()}
    payload = gzip.decompress(archive.read(f"{name}/perf-stacks.log.gz")).decode()
    blocks = list(BLOCK.finditer(payload))
    totals = dict.fromkeys(pids.values(), 0)
    groups = {name: {"samples": 0, "ns": 0} for name in SCOPES}
    for i, block in enumerate(blocks):
        role = pids.get(int(block[1]))
        if role is None:
            continue
        ns = int(block[2])
        totals[role] += ns
        stack = payload[block.end():blocks[i + 1].start() if i + 1 < len(blocks) else len(payload)]
        for key, owners in SCOPES.items():
            if role in owners and re.search(owners[role], stack):
                groups[key]["ns"] += ns
                groups[key]["samples"] += 1
    if not all(totals.values()) or row["failed"]:
        raise RuntimeError(f"incomplete stock profile for {name}")

    def per_workflow(ns):
        return round(ns / row["requests"] / 1e6, 6)

    for group in groups.values():
        group["cpu_ms_per_workflow"] = per_workflow(group["ns"])
        group["fraction_of_stack_cpu"] = group["cpu_ms_per_workflow"] / row["stack_cpu_ms"]

    return {
        "workflows": row["requests"], "failures": row["failed"], "wp_s": row["wp_s"],
        "latency_ms": row["latency_ms"], "stack_cpu_ms_per_workflow": row["stack_cpu_ms"],
        "cgroup_cpu_ms_per_workflow": {role: c["usage"] for role, c in row["cpu_ms"].items()},
        "sample_cpu_ms_per_workflow": {role: per_workflow(ns) for role, ns in totals.items()},
        "scopes": groups,
        "live_hashes": {role: value["sha256"] for role, value in identities.items()} | {"sdk": driver["sha256"]},
    }


if __name__ == "__main__":
    path = Path(sys.argv[1])
    if hashlib.sha256(path.read_bytes()).hexdigest() != DIGEST:
        raise SystemExit("stock profile ZIP digest mismatch")
    with zipfile.ZipFile(path) as archive:
        result = {
            "run": 48653931933, "run_head": archive.read("harness-head.txt").decode().strip(),
            "runtime_source": archive.read("control-head.txt").decode().strip(),
            "archive_sha256": DIGEST,
            "conditions": json.loads(archive.read("conditions.json")),
            "cells": {row["shape"]: read_cell(archive, row)
                      for row in json.loads(archive.read("summary.json"))},
        }
    print(json.dumps(result, indent=2))
