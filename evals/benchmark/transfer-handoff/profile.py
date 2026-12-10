#!/usr/bin/env python3
"""Reduce sampled CPU for History queues on the exact durable SDK workload."""
import argparse
import importlib.util
import json
from pathlib import Path
import re

PATTERNS = {
    "queue_v2": r"cadence_history::queuev2::",
    "virtual_slice": r"cadence_history::queuev2::virtual_slice::",
    "virtual_queue": r"cadence_history::queuev2::virtual_queue::",
    "cached_reader": r"cadence_history::queuev2::queue_(reader|cached|mem)",
    "advance_or_merge": r"process_new_tasks|merge_by_range|merge_with_last_slice|merge_get_task_progress",
    "active_transfer_executor": r"cadence_history::task::transfer_active_task_executor::",
    "matching_offer_transport": r"TransferDepsImpl.*add_(decision|activity)_task|grpc_matching.*add_(decision|activity)_task",
    "execution_info": r"get_execution_info|ActiveMutableState.*execution_info",
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    spec = importlib.util.spec_from_file_location("sqlite_media_report", args.directory / "pinned-report.py")
    report = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(report)
    report.PERF_GROUPS.update({key: re.compile(value) for key, value in PATTERNS.items()})
    result = report.perf(args.directory)
    records = json.loads((args.directory / "summary.json").read_text())
    for record in records:
        cell = result.get(record["cell"], {})
        if "history" not in cell:
            raise RuntimeError(f"no History samples for {record['cell']}")
        for role, details in cell.items():
            details["inclusive_cpu_ms_per_workflow"] = {
                key.removeprefix("inclusive_").removesuffix("_ns"): weight / record["requests"] / 1e6
                for key, weight in details.items() if key.startswith("inclusive_")}
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
