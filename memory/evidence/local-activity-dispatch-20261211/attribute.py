#!/usr/bin/env python3
"""Summarize named CPU-clock stacks from the verified hosted stock archive."""
from collections import Counter
import gzip
import hashlib
import json
from pathlib import Path
import re
import sys
import zipfile

DIGEST = "ffce8bd249462941b5067d965c17bb7811d7ea9910ce53826445d832faec98ab"
SCOPES = {
    "history_activity_offer": ("history", r"queue_deps::.*::add_activity_task"),
    "history_activity_record_start": ("history", r"cadence_history::.*::record_activity_task_started"),
    "history_decision_offer": ("history", r"queue_deps::.*::add_decision_task"),
    "history_decision_record_start": ("history", r"cadence_history::.*::(?:handle_decision_task_started|record_decision_task_started)"),
    "history_complete_decision": ("history", r"EngineDecisionHandler.*::completed_run"),
    "history_append": ("history", r"cadence_(?:history|persistence)::.*::append_history_nodes"),
    "history_execution_update": ("history", r"EngineExecutionContext.*::write_update|cadence_persistence::.*SqlWorkflowStore.*::update"),
    "matching_activity_task": (
        "matching",
        r"cadence_matching::.*::(?:add_activity_task|poll_for_activity_task|start_activity_native|"
        r"record_activity_task_started|retry[^<]*::<[^,]*::RecordActivityTaskStartedRequest)",
    ),
    "matching_decision_task": (
        "matching",
        r"cadence_matching::.*::(?:add_decision_task|poll_for_decision_task|start_decision_native|"
        r"record_decision_task_started|retry[^<]*::<[^,]*::RecordDecisionTaskStartedRequest)",
    ),
}
BLOCK = re.compile(r"^\s*(\d+)/\d+\s+(\d+) cpu-clock:", re.MULTILINE)


def read_cell(archive, row):
    name = row["cell"]
    identities = json.loads(archive.read(f"{name}/initial-runtime.json"))
    pids = {int(identity["pid"]): role for role, identity in identities.items()}
    payload = gzip.decompress(archive.read(f"{name}/perf-stacks.log.gz")).decode()
    matches = list(BLOCK.finditer(payload))
    totals, scopes, samples = Counter(), Counter(), Counter()
    for i, match in enumerate(matches):
        role = pids.get(int(match[1]))
        if role is None:
            continue
        ns = int(match[2])
        totals[role] += ns
        stack = payload[match.end():matches[i + 1].start() if i + 1 < len(matches) else len(payload)]
        for key, (owner, expression) in SCOPES.items():
            if owner == role and re.search(expression, stack):
                scopes[key] += ns
                samples[key] += 1

    def per_workflow(ns):
        return round(ns / row["requests"] / 1_000_000, 6)

    return {
        "workflows": row["requests"],
        "cgroup_cpu_ms_per_workflow": {role: c["usage"] for role, c in row["cpu_ms"].items()},
        "stack_cpu_ms_per_workflow": row["stack_cpu_ms"],
        "sample_cpu_ms_per_workflow": {role: per_workflow(ns) for role, ns in totals.items()},
        "scopes": {key: {"samples": samples[key], "cpu_ms_per_workflow": per_workflow(scopes[key])}
                   for key in SCOPES},
        "live_hashes": {role: value["sha256"] for role, value in identities.items()},
    }


if __name__ == "__main__":
    path = Path(sys.argv[1])
    if hashlib.sha256(path.read_bytes()).hexdigest() != DIGEST:
        raise SystemExit("stock profile ZIP digest mismatch")
    with zipfile.ZipFile(path) as archive:
        result = {row["shape"]: read_cell(archive, row)
                  for row in json.loads(archive.read("summary.json"))}
    print(json.dumps(result, indent=2))
