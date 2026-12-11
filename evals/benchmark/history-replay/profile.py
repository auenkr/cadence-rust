#!/usr/bin/env python3
"""Attribute native replay perf stacks, from the leaf toward the worker."""

import argparse
from collections import Counter
import gzip
import json
from pathlib import Path
import re


# Order breaks ties for symbols that describe a specialized operation in a
# broader phase. A sample is exclusive to its first recognized stack frame.
PHASES = {
    "fixture_reset": r"history_replay::reset\b|clear_all_for_test",
    "fixture_store": (
        r"real_engine_harness::.*(?:MemExecutions|MemHistory|MemNodeStore|apply_mutation"
        r"|merge_keyed|store_tasks|set_current)"
    ),
    "fixture_collaborators": r"real_engine_harness::.*(?:TestDomains|ActiveHere|TestClock)",
    "history_blob_codec": r"cadence_thrift::history_blob::(?:encode|decode)",
    "task_row_encoding": r"::(?:transfer|timer|replication)_task_to_struct\b",
    "execution_row_codec": r"snapshot_to_execution_row|sql_workflow_execution_info_to_struct",
    "mutable_state_blob_encoding": (
        r"(?:^|::)(?:activity_info|child_execution_info|timer_info|request_cancel_info|signal_info)"
        r"_to_struct\b|::version_histories_to_thrift\b|engine_close::enc\b"
    ),
    "read_start_event": r"::(?:preload_start_event|ev_start_event|read_events)\b|history_reader::read_history_branch",
    "task_derivation": (
        r"(?:^|::)(?:gen_\w*(?:timer|task)s?|gen_record_workflow_started|generate_replication_tasks"
        r"|create_next_(?:activity|user)_timer|allocate_(?:transfer|timer)_ids|generate_task_ids?)\b"
    ),
    "state_load": r"::(?:from_snapshot|snapshot_to_envelope|reload_state)\b",
    "event_cache": r"events::EventCache|::(?:cached_event|write_event_to_cache)\b",
    "execution_cache_and_admission": (
        r"EngineExecutionCache|CacheMap|ExecutionLease"
        r"|::(?:ensure_active_domain|start_transaction_(?:version|at_version)|load_(?:cached_)?state)\b"
    ),
    "post_write_notifications": r"::(?:notify_tasks_via|notify_history_event|finish_update)\b",
    "transaction_preparation": (
        r"::(?:close_transaction|flush_buffered|assign_event_ids|append_new_branch|prepare_update"
        r"|write_update|snapshot_of|finish_transaction)\b"
    ),
    "state_apply_and_validate": (
        r"EngineOps|decision::(?:task_handler|attr_checker)"
        r"|::(?:new_for_start|start_event_with|push_event|ev_activity_\w+"
        r"|add_decision_task_\w+|validate_start_workflow_execution_request|start_limits)\b"
    ),
    "other_engine": r"^<?cadence_history::(?:engine::|wiring::assembly::engine_)",
    "replay_requests_and_driver": r"history_replay::(?:token|Echo|cpu_ns|run_worker)\b",
}
PATTERNS = {name: re.compile(pattern) for name, pattern in PHASES.items()}
SUBPHASES = {
    name: re.compile(pattern)
    for name, pattern in {
        "buffered_event_flush": r"::(?:flush_buffered|assign_event_ids)\b",
        "close_transaction": r"::close_transaction\b",
        "timer_selection": r"(?:^|::)create_next_(?:activity|user)_timer\b",
        "terminal_start_event_preload_caller": r"(?:^|::)(?:preload_start_event|ev_start_event)\b",
        "history_read": r"::read_events\b|history_reader::read_history_branch",
        "cache_scope_construction": r"EngineExecutionCache.*::(?:cache_scope|lru_scope)\b",
        "decision_attribute_validation": r"EngineOps.*::validate\b|decision::attr_checker",
    }.items()
}
FRAME = re.compile(r"^\s*([a-f0-9]+)\s+(.+)$")
HEADER = re.compile(r"\b(?P<pid>\d+)/(?P<tid>\d+)\s+cpu-clock:u:")
CODEC_DRIVER = re.compile(r"(?:^|history_replay::)time_codec\b")
VERIFY = re.compile(r"history_replay::(?:verify|fixtures)\b")
ENGINE = re.compile(r"cadence_history::(?:engine::|wiring::assembly::engine_)")


def read_samples(path):
    with gzip.open(path, "rt") as stream:
        tid, stack = None, []
        for line in stream:
            header = HEADER.search(line)
            if header:
                if stack:
                    yield tid, stack
                tid = int(header["tid"])
                stack = []
            elif tid is not None and (match := FRAME.match(line)):
                symbol = match[2].split("+0x", 1)[0].split("::<", 1)[0]
                stack.append(symbol)
        if stack:
            yield tid, stack


def summarize(path):
    sample_counts = Counter()
    inclusive = Counter()
    exclusive = Counter()
    subphases = Counter()
    residual_leaves = Counter()
    other_engine_anchors = Counter()
    for _, stack in read_samples(path):
        sample_counts["all"] += 1
        if any(VERIFY.search(frame) for frame in stack):
            sample_counts["verification"] += 1
            continue
        if any(CODEC_DRIVER.search(frame) for frame in stack):
            sample_counts["standalone_codec"] += 1
            continue
        if not any(ENGINE.search(frame) or "history_replay::run_worker" in frame for frame in stack):
            sample_counts["outside_recognized_replay"] += 1
            continue
        sample_counts["recognized_replay"] += 1
        nearest = "unresolved"
        anchor = None
        hits = set()
        for frame in stack:
            for phase, pattern in PATTERNS.items():
                if pattern.search(frame):
                    hits.add(phase)
                    if nearest == "unresolved":
                        nearest = phase
                        anchor = frame
        subphases.update(
            name for name, pattern in SUBPHASES.items() if any(pattern.search(frame) for frame in stack)
        )
        exclusive[nearest] += 1
        inclusive.update(hits)
        if nearest in ("unresolved", "replay_requests_and_driver"):
            residual_leaves[stack[0]] += 1
        if nearest == "other_engine":
            other_engine_anchors[anchor] += 1
    assert sample_counts["recognized_replay"], f"{path}: no recognized engine replay samples"
    return {
        "counts": dict(sample_counts),
        "exclusive": dict(exclusive.most_common()),
        "inclusive": dict(inclusive.most_common()),
        "inclusive_subphases": dict(subphases.most_common()),
        "residual_leaves": dict(residual_leaves.most_common(30)),
        "other_engine_anchors": dict(other_engine_anchors.most_common(30)),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("samples", type=Path)
    args = parser.parse_args()
    print(json.dumps(summarize(args.samples), indent=2))
