"""Check closed executions from the pinned Go canary's single-cluster suite."""

import argparse
from collections import Counter
import json
from pathlib import Path


# Direct children from go/canary/sanity.go. Nested workflows such as batch
# targets and cancellation.external are intentionally terminated or cancelled.
BASIC = {
    "sanity", "echo", "signal", "visibility", "concurrent-execution",
    "query", "timeout", "localactivity", "cancellation", "retry", "reset",
}
ADVANCED = {"searchAttributes", "batch", "archival.history", "archival.visibility"}
STATUSES = ("COMPLETED", "FAILED", "CANCELED", "TERMINATED", "CONTINUED_AS_NEW", "TIMED_OUT")


def check(rows, advanced):
    if not isinstance(rows, list):
        raise ValueError("Expected a JSON list of closed workflows")
    counts = Counter()
    required = {f"workflow.{case}" for case in (BASIC | ADVANCED if advanced else BASIC)}
    for row in rows:
        status = row["closeStatus"]
        if type(status) is int and 0 <= status < len(STATUSES):
            status = STATUSES[status]
        if status not in STATUSES:
            raise ValueError(f"Unexpected close status {status!r}")
        name = row["type"]["name"]
        counts[name, status] += 1
        if name in required and status not in ("COMPLETED", "CONTINUED_AS_NEW"):
            print("failed execution", json.dumps({
                "case": name,
                "status": status,
                "runId": (row.get("execution") or {}).get("runId"),
                "startTime": row.get("startTime"),
                "closeTime": row.get("closeTime"),
            }))

    passed = True
    for name in sorted(required):
        completed = counts[name, "COMPLETED"]
        failures = sum(counts[name, state] for state in STATUSES
                       if state not in ("COMPLETED", "CONTINUED_AS_NEW"))
        print(f"{name} completed={completed} not-completed={failures}")
        if not completed or failures:
            passed = False
    return passed


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("closed", type=Path)
    parser.add_argument("--advanced", action="store_true")
    args = parser.parse_args()
    raise SystemExit(0 if check(json.loads(args.closed.read_text()), args.advanced) else 1)
