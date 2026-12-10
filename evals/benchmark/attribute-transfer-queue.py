#!/usr/bin/env python3
"""Attribute the retained History CPU-clock samples to queue and persistence paths."""
from collections import Counter
import gzip
import json
from pathlib import Path
import re
import sys


HEADER = re.compile(r"^\s*(\d+)/\d+\s+(\d+)\s+cpu-clock:")
QUEUE = "cadence_history::queuev2::"
PATHS = {
    "advance": r"queue_base::.*process_new_tasks",
    "virtual_queue": r"virtual_queue::",
    "read": r"queue_reader_cached_base::|queue_reader_cached_immediate::|queue_mem::",
    "ack": r"queue_base::.*update_queue_state|range_complete_history_task|HistoryTaskSqlStore.*range_complete",
    "transfer_executor": r"::transfer_active_task_executor::",
    "offer_adapter": r"TransferDepsImpl.*add_(decision|activity)_task",
}
WORK = {
    "format": r"::fmt::|alloc::fmt|core::fmt|alloc::raw_vec",
    "lock_or_schedule": r"futex|parking_lot|::scheduler::|sched_yield",
    "sqlite": r"sqlite3(?:_step|Vdbe|Btree|Pager|Wal)|vdbeExec|unixSync",
    "sqlite_sync": r"fdatasync|fsync|unixSync|sqlite3OsSync",
    "wire": r"h2::|hyper::|tonic::",
}


def attribute(path, record):
    cell = path / record["cell"]
    manifest = json.loads((cell / "initial-runtime.json").read_text())
    pid = int(manifest["history"]["pid"])
    totals = Counter()
    samples = Counter()
    with gzip.open(cell / "perf-stacks.log.gz", "rt") as stream:
        for stack in stream.read().split("\n\n"):
            header, _, frames = stack.partition("\n")
            match = HEADER.match(header)
            if match is None or int(match[1]) != pid:
                continue
            weight = int(match[2])
            scopes = [name for name, pattern in PATHS.items() if re.search(pattern, frames)]
            if QUEUE in frames:
                scopes.append("any_queue")
            work = [name for name, pattern in WORK.items() if re.search(pattern, frames)]
            for name in ("history", *scopes):
                totals[name] += weight
                samples[name] += 1
                for kind in work:
                    key = f"{name}/{kind}"
                    totals[key] += weight
                    samples[key] += 1
    completed = record["requests"] - record["failed"]
    if not completed or not samples["any_queue"]:
        raise RuntimeError(f"missing SDK completions or queue samples for {cell.name}")
    return {
        name: {"samples": samples[name], "cpu_ms_per_workflow": weight / completed / 1e6}
        for name, weight in sorted(totals.items())
    }


def main():
    path = Path(sys.argv[1])
    records = json.loads((path / "summary.json").read_text())
    print(json.dumps({record["cell"]: attribute(path, record) for record in records}, indent=2))


if __name__ == "__main__":
    main()
