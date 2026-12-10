#!/usr/bin/env python3
"""Attribute a History folded profile without charging descendant SQL to Tokio."""
import argparse
from collections import Counter
import json
from pathlib import Path
import re


KERNEL_SCHEDULER = re.compile(
    r"^(?:__schedule|try_to_wake_up|finish_task_switch|schedule_idle|schedule_timeout)(?:$|\.)"
)
TOKIO_RUNTIME = re.compile(r"tokio::runtime::")
SQL = re.compile(r"sqlite3|history_sql_(?:sqlite|backend)|fsync|fdatasync")
SQL_PATHS = {
    "workflow_load": re.compile(
        r"SqlWorkflowStore(?:::get(?=;|::)| as [^;]+>::get_workflow_execution(?=;|::))"
    ),
    "workflow_write": re.compile(
        r"SqlWorkflowStore(?:::(?:create|update)(?=;|::)| as [^;]+>::(?:create|update)_workflow_execution(?=;|::))"
    ),
    "append_history": re.compile(r"SqlHistoryV2Store as [^;]+>::append_history_nodes(?=;|::)"),
}


def measure(path):
    total = 0
    weights = Counter()
    lines = Counter()
    for line in path.read_text().splitlines():
        stack, amount = line.rsplit(" ", 1)
        frames = stack.split(";")
        amount = int(amount)
        total += amount
        leaf = frames[-1]
        kernel_scheduler = any(KERNEL_SCHEDULER.search(frame) for frame in frames)
        tokio_leaf = bool(TOKIO_RUNTIME.search(leaf)) and "::poll" not in leaf
        sql = bool(SQL.search(stack))
        priority = "task::priority_assigner" in stack
        categories = {
            "kernel_scheduler_subtree": kernel_scheduler,
            "tokio_runtime_nonpoll_leaf": tokio_leaf,
            "scheduler_union": kernel_scheduler or tokio_leaf,
            "scheduler_union_with_sql_ancestor": (kernel_scheduler or tokio_leaf) and sql,
            "blocking_pool_spawn_task_subtree": "blocking::pool::Spawner>::spawn_task" in stack,
            "block_in_place_named_ancestry": "::block_in_place" in stack,
            "priority_lookup_subtree": priority,
            "priority_lookup_scheduler_union": priority and (kernel_scheduler or tokio_leaf),
            "virtual_queue_subtree": "queuev2::virtual_queue::VirtualQueueImpl" in stack,
            "immediate_queue_subtree": "queuev2::queue_immediate::ImmediateQueue" in stack,
        }
        for name, pattern in SQL_PATHS.items():
            matches = bool(pattern.search(stack + ";"))
            categories[name] = matches
            categories[f"{name}_scheduler"] = matches and (kernel_scheduler or tokio_leaf)
        for key, matched in categories.items():
            if matched:
                weights[key] += amount
                lines[key] += 1
    return {
        "profile": path.name,
        "total_weight": total,
        "categories": {
            key: {"weight": amount, "distinct_folded_lines": lines[key], "share": amount / total}
            for key, amount in sorted(weights.items())
        },
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("folded", type=Path, nargs="+")
    args = parser.parse_args()
    print(json.dumps([measure(path) for path in args.folded], indent=2))


if __name__ == "__main__":
    main()
