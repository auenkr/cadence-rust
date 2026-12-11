#!/usr/bin/env python3
"""Reduce recorded timing cells; the native CPU envelope comes from 064f932e1."""
import json
from pathlib import Path
import sys

TARGET = 3899
BUDGET = 2000 / TARGET
NATIVE = 0.246
NATIVE_RANGE = (0.244, 0.292)


def reduce(cell):
    workflows = cell["workflows"]
    records = cell["records"]
    wall = cell["wall_s"]
    assert records == 12 * workflows + 2 * cell["fallback"]
    process_ms = 1000 * (cell["user_s"] + cell["system_s"]) / workflows
    pair_ms = 1000 * cell["pair_busy_s"] / workflows
    guest_ms = 1000 * cell["guest_busy_s"] / workflows
    return {
        "cell": cell["cell"],
        "initialized": cell["initialized"],
        "workflow_replays_per_s": workflows / wall,
        "records_per_s": records / wall,
        "middle_workflow_replays_per_s": cell["middle_workflows_per_s"],
        "percent_of_target_workflows_per_s": 100 * (workflows / wall) / TARGET,
        "records_per_replay": records / workflows,
        "required_records_per_s_at_measured_mix": records / workflows * TARGET,
        "process_cpu_ms_per_replay": process_ms,
        "process_system_cpu_ms_per_replay": 1000 * cell["system_s"] / workflows,
        "process_cpu_us_per_record": process_ms * workflows * 1000 / records,
        "two_cpu_busy_ms_per_replay": pair_ms,
        "two_cpu_kernel_ms_per_replay": 1000 * cell["pair_kernel_s"] / workflows,
        "two_cpu_busy_us_per_record": pair_ms * workflows * 1000 / records,
        "guest_busy_ms_per_replay": guest_ms,
        "guest_kernel_ms_per_replay": 1000 * cell["guest_kernel_s"] / workflows,
        "guest_busy_us_per_record": guest_ms * workflows * 1000 / records,
        "combined_process_and_native_cpu_ms_per_replay": process_ms + NATIVE,
        "combined_two_cpu_busy_and_native_ms_per_replay": pair_ms + NATIVE,
        "combined_guest_busy_and_native_ms_per_replay": guest_ms + NATIVE,
        "remaining_cpu_ms_at_native_median": BUDGET - NATIVE - process_ms,
        "remaining_cpu_ms_across_native_pairs": [
            BUDGET - end - process_ms for end in reversed(NATIVE_RANGE)
        ],
        "remaining_two_cpu_busy_ms_at_native_median": BUDGET - NATIVE - pair_ms,
        "remaining_guest_busy_ms_at_native_median": BUDGET - NATIVE - guest_ms,
    }


def main(path):
    cells = [json.loads(line) for line in path.read_text().splitlines() if line.startswith('{"cell":')]
    assert len(cells) == 4 and [cell["initialized"] for cell in cells] == [False, True, True, False]
    print(json.dumps({
        "target_sdk_workflows_per_s": TARGET,
        "total_cpu_ms_budget": BUDGET,
        "native_engine_and_execution_encoder_cpu_ms": NATIVE,
        "remaining_cpu_ms_before_journal": BUDGET - NATIVE,
        "target_records_per_s_at_92_2_percent_local": (12 + 2 * 0.078) * TARGET,
        "remaining_cpu_us_per_record_at_observed_sdk_mix": (BUDGET - NATIVE) * 1000 / (12 + 2 * 0.078),
        "cells": [reduce(cell) for cell in cells],
    }, indent=2))


if __name__ == "__main__":
    main(Path(sys.argv[1]))
