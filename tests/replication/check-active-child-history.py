"""Check the child run lineage from the pinned active-active scenario."""

import json
import sys
from pathlib import Path


def read_history(directory, workflow_id):
    return json.loads((directory / f"{workflow_id}.json").read_text())


def check_children(directory, parent_id, prefix, region, child_version):
    parent_history = read_history(directory, parent_id)
    parent_run = parent_history[0]["workflowExecutionStartedEventAttributes"][
        "originalExecutionRunId"
    ]
    started = {}
    for event in parent_history:
        attrs = event.get("childWorkflowExecutionStartedEventAttributes")
        if attrs:
            child_id = attrs["workflowExecution"]["workflowId"]
            if child_id in started:
                raise ValueError(f"{parent_id} recorded multiple starts for {child_id}")
            started[child_id] = (event["version"], attrs)

    expected_ids = {f"{prefix}-{index}" for index in range(4)}
    if started.keys() != expected_ids:
        raise ValueError(f"{parent_id} child starts: {sorted(started)}")

    # The scenario moves each parent from version 0 on cluster0 to 2 on cluster1.
    for child_id in sorted(expected_ids):
        start_version, recorded = started[child_id]
        first_event = read_history(directory, child_id)[0]
        child = first_event["workflowExecutionStartedEventAttributes"]
        actual_version = first_event.get("version", 0)
        child_run = recorded["workflowExecution"]["runId"]
        print(f"{child_id} run={child_run} start={actual_version} parent_record={start_version}")
        if start_version != 2 or actual_version != child_version:
            raise ValueError(f"{child_id} has unexpected parent or child start version")
        if child["originalExecutionRunId"] != child_run:
            raise ValueError(f"{parent_id} recorded a different run for {child_id}")
        if child["parentWorkflowExecution"] != {"workflowId": parent_id, "runId": parent_run}:
            raise ValueError(f"{child_id} has a different parent execution")
        if child["parentInitiatedEventId"] != recorded["initiatedEventId"]:
            raise ValueError(f"{child_id} was started by a different parent event")
        if child["activeClusterSelectionPolicy"]["clusterAttribute"] != {
            "scope": "region",
            "name": region,
        }:
            raise ValueError(f"{child_id} did not inherit the parent cluster attribute")


if __name__ == "__main__":
    histories = Path(sys.argv[1])
    check_children(histories, "aa-adoption-region0-parent", "aa-adopted-child", "region0", 0)
    check_children(
        histories, "aa-stale-branch-running-parent", "aa-stale-branch-running-child", "region1", 2
    )
