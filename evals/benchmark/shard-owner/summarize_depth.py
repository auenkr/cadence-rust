"""Reduce the hosted same-runner initialized journal depth sweep."""

import json
import sys
from pathlib import Path
from statistics import median

TARGET = 3899
NATIVE_MS = 0.246
NATIVE_RANGE_MS = (0.244, 0.292)
CPU_BUDGET_MS = 2000 / TARGET


def device_counters(start, end, seconds):
    # Linux whole-device block layer counters. Sectors are always 512 bytes.
    delta = [after - before for before, after in zip(start, end, strict=True)]
    assert len(delta) >= 11
    reads, writes = delta[0], delta[4]
    tail = delta[11:] + [0] * 6
    discard, discard_ms, flush, flush_ms = tail[0], tail[3], tail[4], tail[5]
    return {
        "read_iops": reads / seconds,
        "write_iops": writes / seconds,
        "discard_iops": discard / seconds,
        "flush_iops": flush / seconds,
        "read_bytes_per_s": delta[2] * 512 / seconds,
        "write_bytes_per_s": delta[6] * 512 / seconds,
        "read_wait_ms": delta[3] / reads if reads else None,
        "write_wait_ms": delta[7] / writes if writes else None,
        "discard_wait_ms": discard_ms / discard if discard else None,
        "flush_wait_ms": flush_ms / flush if flush else None,
        "avg_queue_depth": delta[10] / (1000 * seconds),
        "busy_percent": 100 * delta[9] / (1000 * seconds),
        "inflight_at_start_end": [start[8], end[8]],
    }


def reduce_cell(log):
    cell, = (json.loads(line) for line in log.read_text().splitlines() if line.startswith("{"))
    cell["name"] = log.stem
    workflows = sum(cell["workflow_buckets"])
    cell["durable_records_per_s"] = sum(cell["record_buckets"]) / cell["seconds"]
    cell["replays_per_s"] = workflows / cell["seconds"]
    seconds = cell["counter_s"]
    if names := cell.get("block_names"):
        cell["block_devices"] = {
            name: device_counters(start, end, seconds)
            for name, start, end in zip(names, cell["block_start"], cell["block_end"], strict=True)
        }
        cell["block_device"] = cell["block_devices"][names[0]]
    else:
        cell["block_device"] = device_counters(cell["block_start"], cell["block_end"], seconds)
    cell["selected_cpu_busy_percent"] = 100 * cell["pair_busy_s"] / (2 * cell["counter_s"])
    cell["guest_busy_cores"] = cell["guest_busy_s"] / cell["counter_s"]

    time_log = log.with_suffix(".time").read_text()
    rss = next(line for line in time_log.splitlines() if "Maximum resident set size" in line)
    cell["peak_process_rss_kib"] = int(rss.rsplit(":", 1)[1])

    # Project elapsed-window CPU per completion at the fixed SDK target.
    accounts = {
        "process": cell["user_s"] + cell["system_s"],
        "selected_pair": cell["pair_busy_s"],
        "guest": cell["guest_busy_s"],
    }
    cell["cpu"] = {}
    for account, seconds in accounts.items():
        journal_ms = 1000 * seconds / (cell["replays_per_s"] * cell["counter_s"])
        left = CPU_BUDGET_MS - journal_ms - NATIVE_MS
        cell["cpu"][account] = {
            "journal_cpu_ms_per_replay": journal_ms,
            "remaining_cpu_ms_per_workflow": left,
            "remaining_cores_at_target": left * TARGET / 1000,
            "remaining_cpu_ms_native_range": [
                CPU_BUDGET_MS - journal_ms - native for native in reversed(NATIVE_RANGE_MS)
            ],
        }
    return cell


def main(root):
    logs = sorted(root.glob("depth-*.log"))
    assert logs, root
    cells = [reduce_cell(log) for log in logs]
    for index, cell in enumerate(cells):
        if cell["shards"] == 32:
            continue
        before = next(control for control in reversed(cells[:index]) if control["shards"] == 32)
        after = next(control for control in cells[index + 1:] if control["shards"] == 32)
        cell["controls"] = [before["name"], after["name"]]
        baseline = median(control["durable_records_per_s"] for control in (before, after))
        cell["durable_record_rate_vs_controls"] = cell["durable_records_per_s"] / baseline
    print(json.dumps({
        "target_sdk_workflows_per_s": TARGET,
        "target_records_per_s": TARGET * (0.922 * 12 + 0.078 * 14),
        "all_server_cpu_ms_per_workflow": CPU_BUDGET_MS,
        "native_history_cpu_ms_per_workflow": NATIVE_MS,
        "cells": cells,
    }, indent=2))


if __name__ == "__main__":
    main(Path(sys.argv[1]))
