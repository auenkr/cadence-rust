"""Compare padded and short positioned writes on the same initialized storage."""

import json
import sys
from pathlib import Path
from statistics import median
from struct import unpack_from

from summarize_depth import TARGET, reduce_cell

SLOT = 4096
HEADER = 16
FOOTER = 12
SEAL = bytes([0xA7]) * 8


def frames(path, short):
    data = path.read_bytes()
    assert data[:8] == (b"shard-v2" if short else b"shard-v1"), path
    offset = SLOT
    while data[offset:offset + HEADER] != bytes(HEADER):
        magic, payload, sequence = unpack_from("<4sIQ", data, offset)
        frame = HEADER + payload + FOOTER
        stride = ((frame + SLOT - 1) // SLOT) * SLOT
        written = frame if short else stride
        assert magic == b"jr01" and sequence == offset, path
        seal_end = offset + written
        assert data[seal_end - len(SEAL):seal_end] == SEAL, path
        assert not any(data[seal_end:offset + stride]), path
        yield offset, data[offset:offset + HEADER + payload], data[seal_end - FOOTER:seal_end]
        offset += stride


def sizes(root):
    report = {}
    for route in ("local", "matching"):
        control = list(frames(root / f"{route}-initialized-differential", False))
        treatment = list(frames(root / f"{route}-short-differential", True))
        assert control == treatment, route
        report[route] = {
            kind: [len(frame) + FOOTER for _, frame, _ in treatment[phase::2]]
            for phase, kind in enumerate(("append_bytes", "mutation_bytes"))
        }
    return report


def summarize(root, treatment="short"):
    prefix, baseline = {
        "short": ("short-frame", "padded"),
        "direct": ("direct-io", "padded"),
        "joined": ("joined-transition", "direct"),
    }[treatment]
    order = (baseline, treatment, treatment, baseline)
    cells = [reduce_cell(log) for log in sorted(root.glob(f"{prefix}-*.log"))]
    if treatment == "direct" and cells and cells[0]["name"].endswith("-direct"):
        order = (treatment, "padded", "padded", treatment)
    assert len(cells) == len(order), root
    for index, (cell, arm) in enumerate(zip(cells, order, strict=True)):
        assert cell["name"] == f"{prefix}-{index:02d}-{arm}", cell
        assert cell["shards"] == cell["clients"] == 32
        assert set(cell["active_owners"]) == {32}
        cell["arm"] = arm
        acks = sum(cell["record_buckets"])
        calls = cell["userspace_write_calls"]
        # The snapshots and receipt buckets have slightly different boundaries.
        assert abs(acks - calls) < acks * 0.01, (acks, calls)
        cell["userspace_bytes_per_write"] = cell["userspace_write_bytes"] / calls
        for device in cell["block_devices"].values():
            device["write_requests_per_record"] = device["write_iops"] / cell["durable_records_per_s"]
            device["write_bytes_per_record"] = device["write_bytes_per_s"] / cell["durable_records_per_s"]
    by_arm = {
        arm: median(cell["durable_records_per_s"] for cell in cells if cell["arm"] == arm)
        for arm in (baseline, treatment)
    }
    rates = {
        arm: median(cell["replays_per_s"] for cell in cells if cell["arm"] == arm)
        for arm in by_arm
    }
    return {
        "target_sdk_workflows_per_s": TARGET,
        "target_records_per_s": TARGET * (0.922 * 12 + 0.078 * 14) / (2 if treatment == "joined" else 1),
        "slot_bytes": SLOT,
        "median_records_per_s": by_arm,
        f"median_{treatment}_to_{baseline}_record_rate": by_arm[treatment] / by_arm[baseline],
        "median_replays_per_s": rates,
        f"median_{treatment}_to_{baseline}_replay_rate": rates[treatment] / rates[baseline],
        "cells": cells,
    }


if __name__ == "__main__":
    command, path = sys.argv[1:]
    actions = {
        "sizes": sizes,
        "summarize": summarize,
        "direct": lambda root: summarize(root, "direct"),
        "joined": lambda root: summarize(root, "joined"),
    }
    print(json.dumps(actions[command](Path(path)), indent=2))
