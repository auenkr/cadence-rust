#!/usr/bin/env python3
"""Report inclusive weights from a Matching-only folded perf stack file."""

import argparse
from collections import Counter
import json
from pathlib import Path


FRAGMENTS = {
    "persistence": (
        "matching_sqlite", "sqlite3", "rusqlite", "matching_persistence_native",
    ),
    "sqlite_preparation": (
        "sqlite3LockAndPrepare", "sqlite3RunParser", "sqlite3Prepare", "sqlite3_prepare",
    ),
    "queue_maintenance": (
        "matching_gc", "run_garbage_collection", "task_list_size", "persist_ack",
        "complete_tasks_less_than",
    ),
    "task_and_poller_scheduling": (
        "matching_reader_native", "matching_dispatch_native", "matching_writer_native",
        "matching_sync_native", "matching_engine_poll_native", "ReaderTurnBytes",
        "register_read", "ack_manager",
    ),
    "rpc_and_codec": (
        "matching_history_native", "matching_history_tchannel_native",
        "thrift_matching_native", "grpc_matching", "tchannel", "tonic", "h2::", "prost",
    ),
    "background": (
        "ringpop", "matching_membership", "matching_scaler_runtime_native",
        "refresh_domains_locked", "matching_registry_native::flush",
    ),
    "blocking_pool": (
        "runtime::blocking", "matching_blocking", "spawn_blocking",
    ),
    "kernel_task_wakes": (
        "futex", "try_to_wake_up", "finish_task_switch",
    ),
}


def summarize(path):
    total = 0
    covered = 0
    matching = Counter()
    leaves = Counter()
    with path.open() as file:
        for line in file:
            stack, _, count = line.rstrip().rpartition(" ")
            count = int(count)
            total += count
            leaves[stack.rpartition(";")[2]] += count
            groups = [key for key, fragments in FRAGMENTS.items()
                      if any(fragment in stack for fragment in fragments)]
            covered += count if groups else 0
            for group in groups:
                matching[group] += count
    if not total:
        raise ValueError(f"{path} contains no samples")
    return {
        "profile": path.name,
        "total_samples": total,
        "samples_without_a_matching_fragment": total - covered,
        "inclusive_groups": {
            key: {"samples": matching[key], "percent": round(100 * matching[key] / total, 3)}
            for key in FRAGMENTS
        },
        "top_self_frames": leaves.most_common(20),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folded", type=Path, nargs="+")
    args = parser.parse_args()
    print(json.dumps({"inclusive_fragments": FRAGMENTS,
                      "profiles": [summarize(path) for path in args.folded]}, indent=2))


if __name__ == "__main__":
    main()
