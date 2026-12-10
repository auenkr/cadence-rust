"""Verify and normalize a closed diagnostics report for the Worker comparison."""

import base64
import json
import sys
from pathlib import Path


def main(arm_dir):
    target = json.loads((arm_dir / "diagnostics-target-history.json").read_text())
    starter = json.loads((arm_dir / "diagnostics-starter-history.json").read_text())
    query = json.loads((arm_dir / "diagnostics-query.json").read_text())
    raw_result = base64.b64decode(
        starter[-1]["workflowExecutionCompletedEventAttributes"]["result"], validate=True
    )
    (arm_dir / "diagnostics-completion.json").write_bytes(raw_result)
    assert query == json.loads(raw_result), "Closed query differs from persisted completion"
    assert query["DiagnosticsCompleted"] is True

    timeouts = query["DiagnosticsResult"]["Timeouts"]
    [issue] = timeouts["Issues"]
    [root_cause] = timeouts["RootCause"]
    assert issue["InvariantType"] == "The Workflow Execution has timed out"
    assert issue["Reason"] == target[-1]["workflowExecutionTimedOutEventAttributes"]["timeoutType"]
    assert root_cause["IssueID"] == issue["IssueID"]
    assert root_cause["RootCauseType"] == "There are no pollers for the tasklist"
    assert root_cause["Metadata"]["PollersMetadata"]["TaskListName"] == "diagnostics-unpolled"

    metadata = issue["Metadata"]
    assert metadata["EventID"] == target[-1]["eventId"]
    assert metadata["ConfiguredTimeout"] == 5_000_000_000
    execution = metadata["ExecutionTimeout"]
    assert execution["Tasklist"]["name"] == "diagnostics-unpolled"
    assert execution["ExecutionTime"] == target[-1]["timestamp"] - target[0]["timestamp"]
    assert execution["ExecutionTime"] > 0
    assert execution["LastOngoingEvent"] == target[-2]

    # Validate per-run values against persisted history before removing them.
    del execution["ExecutionTime"]
    del execution["LastOngoingEvent"]["timestamp"]
    execution["LastOngoingEvent"].pop("taskId", None)
    (arm_dir / "diagnostics-report-comparable.json").write_text(
        json.dumps(query, indent=2, sort_keys=True) + "\n"
    )


if __name__ == "__main__":
    main(Path(sys.argv[1]))
