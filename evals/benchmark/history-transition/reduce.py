"""Partition on-CPU History samples by tagged RPC and deepest identifiable phase."""
from collections import Counter, defaultdict
from functools import lru_cache
import gzip
import json
from pathlib import Path
import re
import sys

RPCS = {
    "create": "start_workflow_execution",
    "decision_started": "record_decision_task_started",
    "decision_completed": "respond_decision_task_completed",
    "terminal": "",
    "activity_started": "record_activity_task_started",
    "activity_completed": "respond_activity_task_completed",
}
TAGGED_RPC = re.compile(
    r"^cadence_history::wiring::server::grpc::transition_([a-z_]+)(?:::\{closure#\d+\})?::poll"
)
FALLBACK_RPC = re.compile(r"(?:grpc_g[12]::|GrpcHistory as .*?HistoryApi>::|HistoryEngine>::)")
RESPONSE_NAMES = {
    cls: "".join(part.capitalize() for part in method.split("_")) + "Response"
    for cls, method in RPCS.items() if method
}
DETACHED_TASK = re.compile(r"grpc::detached(?:<|::)")
EXECUTION_CLASS = re.compile(
    r"SqlWorkflowStore.*?::(?:update|create|update_workflow_execution|create_workflow_execution|apply_mutation_tx|apply_snapshot_tx)(?:::|$|\s)"
)
PHASES = {
    "vfs_sync": r"unixSync|full_fsync|fdatasync|\bfsync\b|vfs_fsync",
    "vfs_pwrite": r"unixWrite|robust_pwrite|\bpwrite64\b|(?:sys_|ksys_)pwrite64",
    "vfs_pread": r"unixRead|robust_pread|\bpread64\b|(?:sys_|ksys_)pread64",
    "vfs_lock": r"unix(?:Shm)?(?:Lock|Unlock)|unixFileLock|osSetPosixAdvisoryLock",
    "history_event_encoding": r"history_blob::encode",
    "execution_blob_encoding": r"snapshot_to_execution_row|sql_workflow_execution_info_to_struct|execution_info_to_sql",
    "task_blob_encoding": r"(?:transfer|timer|replication)_task_to_struct|encode_history_task",
    "mutable_state_apply": (
        r"EngineMutableState|engine_close::|mutable_state_bridge::|engine_activity::"
        r"|engine_decision::.*(?:apply|mutate|complete)|decision::handler::.*apply"
    ),
    "mutable_state_load": r"EngineExecutionContext.*(?:load_state|load_cached_state|reload_state)",
    "history_append": r"SqlHistoryV2Store.*append_history_nodes",
    "execution_transaction": EXECUTION_CLASS.pattern,
    "execution_conditions": r"SqlWorkflowStore.*(?:lock_condition|lock_shard|assert_current|current_tx)",
    "execution_current_write": r"SqlWorkflowStore.*current_write",
    "execution_row_write": r"SqlWorkflowStore.*execution_write",
    "execution_maps": r"SqlWorkflowStore.*?::(?:maps|signals)(?:::|$|\s)",
    "execution_tasks": r"SqlWorkflowStore.*?::tasks(?:::|$|\s)",
    "sql_adapter": r"SqliteTx|rusqlite::|SqlitePool.*(?:autocommit|transaction)",
    "sqlite_vm": r"sqlite3_step|sqlite3VdbeExec|sqlite3Btree|sqlite3Pager|sqlite3Wal",
    "sqlite_prepare": r"sqlite3LockAndPrepare|sqlite3RunParser|sqlite3Prepare|sqlite3_prepare_v[23]",
    "notify_and_wake": r"notify_tasks|notify_history_event|finish_update|futex_wake|try_wake_up|\.wake_by_ref",
    "queue_dispatch": r"TransferActiveTaskExecutor|transfer_active_task_executor|queuev2|process_transfer_task",
    "background": r"timer_task_executor|replicator|shard_controller|ack_manager|task_processor|membership",
    "transport": r"tonic::|h2::|hyper::|tchannel::",
    "scheduler": r"tokio::runtime|tokio::park|__schedule|raw_task::",
}
COMPILED = {name: re.compile(pattern) for name, pattern in PHASES.items()}
PHASE_ORDER = {name: i for i, name in enumerate(PHASES)}
VFS_PHASES = tuple(name for name in PHASES if name.startswith("vfs_"))


def load(path):
    return json.loads(path.read_text())


def cpu_ms(resources, role):
    start, end = (resources[f"processes_{point}"][role] for point in ("before", "after"))
    ticks = end["user_ticks"] + end["system_ticks"] - start["user_ticks"] - start["system_ticks"]
    return 1000 * ticks / resources["host_ticks_per_second"]


def disk_delta(resources):
    def snapshot(point):
        result = {}
        for line in resources[point]["io_stat"]:
            device, *values = line.split()
            result[device] = {key: int(value) for key, value in (field.split("=") for field in values)}
        return result

    before, after = snapshot("before"), snapshot("after")
    return {
        device: {key: value - before.get(device, {}).get(key, 0) for key, value in fields.items()}
        for device, fields in after.items()
    }


def classify_rpc(frames, tagged):
    if tagged:
        for frame in frames:
            match = TAGGED_RPC.match(frame)
            if match:
                return match[1]
        return "outside_tagged_rpc"
    for cls, method in RPCS.items():
        if method and any(
            (FALLBACK_RPC.search(frame) and f"::{method}" in frame)
            or (DETACHED_TASK.search(frame) and RESPONSE_NAMES[cls] in frame)
            for frame in frames
        ):
            return "decision_completed_including_terminal" if cls == "decision_completed" else cls
    return "unclassified_rpc"


@lru_cache(maxsize=16384)
def frame_phases(frame):
    symbol = frame.split(" (", 1)[0].split("+0x", 1)[0].split("::<", 1)[0]
    return tuple(name for name, term in COMPILED.items() if term.search(symbol))


def profile(cell, total_history_ms, completed, tagged):
    with gzip.open(cell / "history-stacks.json.gz", "rt") as archive:
        stacks = json.load(archive)
    total = sum(count for _, count in stacks)
    rpc_samples, inclusive, exclusive, leaves = (defaultdict(Counter) for _ in range(4))
    for frames, count in stacks:
        cls = classify_rpc(frames, tagged)
        # C VFS can unwind through an optimized SQLite/libc frame. A recognizable
        # VFS frame is stronger evidence than a generic kernel/scheduler leaf.
        hits = {}
        for depth, frame in enumerate(frames):
            for phase in frame_phases(frame):
                hits.setdefault(phase, depth)
        vfs = [name for name in VFS_PHASES if name in hits]
        nearest = min(vfs or hits, default="unassigned", key=lambda name: (hits[name], PHASE_ORDER[name]))
        for bucket in ("all", cls):
            rpc_samples[bucket]["samples"] += count
            inclusive[bucket].update({name: count for name in PHASES if name in hits})
            exclusive[bucket][nearest] += count
            leaves[bucket][frames[0]] += count

    if tagged:
        assert set(RPCS) <= rpc_samples.keys(), "tagged profile is missing an RPC class"

    def estimate(count):
        return {
            "samples": count,
            "history_percent": round(100 * count / total, 4),
            "cpu_ms_per_workflow": round(total_history_ms * count / total / completed, 5),
        }

    return {
        category: {
            "total": estimate(rpc_samples[category]["samples"]),
            "inclusive": {key: estimate(n) for key, n in inclusive[category].most_common()},
            "exclusive": {key: estimate(n) for key, n in exclusive[category].most_common()},
            "leaf_sample_counts": dict(leaves[category].most_common(20)),
        }
        for category in rpc_samples
    }


def cell_summary(cell, tagged):
    sdk = load(cell / "sdk.json")
    resources = load(cell / "resources.json")
    completed = sdk["successful"]
    timeline = sorted(
        row["start_unix_nano"] + row["latency_ms"] * 1e6
        for row in load(cell / "sdk-samples.json")
    )
    assert len(timeline) == completed
    lo, hi = completed // 4, 3 * completed // 4
    result = {
        "successful": completed,
        "failed": sdk["failed"],
        "errors": sdk["errors"],
        "workflows_per_second": sdk["successful_workflows_per_second"],
        "middle_half_per_second": (hi - lo) * 1e9 / (timeline[hi] - timeline[lo]),
        "latency_ms": sdk["latency_ms"],
        "stack_cpu_ms_per_workflow": resources["delta"]["usage_usec"] / 1000 / completed,
        "role_cpu_ms_per_workflow": {
            role: cpu_ms(resources, role) / completed for role in resources["pids"]
        },
        "peak_stack_mib": resources["peak_sampled_memory_bytes"] / 2**20,
        "role_peak_rss_mib": {
            role: counters["lifetime_rss_peak_bytes"] / 2**20
            for role, counters in resources["processes_after"].items()
        },
        "io_full_stall_seconds": resources["delta"]["io_full_stall_usec"] / 1e6,
        "io_by_device": disk_delta(resources),
    }
    if (cell / "durable-transitions.json").exists():
        result["durable_transitions"] = load(cell / "durable-transitions.json")
    if (cell / "history-stacks.json.gz").exists():
        result["profile"] = profile(cell, cpu_ms(resources, "history"), completed, tagged)
    return result


def main(out):
    tagged = (out.parent / "build-evidence/diagnostic.patch").stat().st_size > 0 if (
        out.parent / "build-evidence/diagnostic.patch"
    ).exists() else False
    result = {
        cell.name: cell_summary(cell, tagged)
        for cell in sorted(out.iterdir())
        if (cell / "sdk.json").is_file()
    }
    assert result
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main(Path(sys.argv[1]))
