"""Merge fixed-arrival SDK ledgers in their common offered/completion window."""
import argparse
import json
from pathlib import Path
import random


SECOND = 1_000_000_000


def quantiles_ns(values):
    values = sorted(values)
    return {f"p{p}": values[(len(values) - 1) * p // 100] / 1e6 if values else None
            for p in (50, 95, 99)}


def aggregate(reports, queues):
    if not reports:
        raise ValueError("missing ledgers")
    first = reports[0]
    common = ("shards", "rate", "duration_ns", "window_start_ns", "window_end_ns",
              "sticky", "payload_bytes", "concurrency", "warmup")
    n = first["shards"]
    rate = first["rate"]
    start, end = first["window_start_ns"], first["window_end_ns"]
    duration = end - start
    if (n <= 0 or len(reports) != n or rate <= 0 or duration <= 0 or duration % SECOND
            or duration != first["duration_ns"] or start <= 0):
        raise ValueError("invalid aggregate window or number of ledgers")
    if sorted(r["shard"] for r in reports) != list(range(n)):
        raise ValueError("expected exactly one ledger per shard")
    counts = {"shared": 1, "unique": n}
    if len({r["task_list"] for r in reports}) != counts[queues]:
        raise ValueError(f"expected {queues} task lists")

    total = rate * (duration // SECOND)
    started, successful, failed, dropped = [], [], [], []
    clients = []
    per_second = [{"offered": rate, "started": 0, "completed": 0} for _ in range(duration // SECOND)]
    workflow_ids = set()
    for r in sorted(reports, key=lambda r: r["shard"]):
        if any(r[k] != first[k] for k in common):
            raise ValueError(f"shard {r['shard']} has different measurement parameters")
        if r["measured_from_ns"] < start or r["measured_to_ns"] < end or r["cpu_ns"] < 0:
            raise ValueError("invalid client measurement interval")
        expected = range(r["shard"], total, n)
        rows = r["samples"]
        if len(rows) != len(expected):
            raise ValueError(f"shard {r['shard']} has wrong number of arrivals")
        good, bad, missing = 0, 0, 0
        for seq, row in zip(expected, rows):
            deadline = start + seq * SECOND // rate
            if row["seq"] != seq or row["scheduled_ns"] != deadline:
                raise ValueError(f"arrival {seq} has wrong shard or deadline")
            if row.get("dropped"):
                if row.get("started_ns") or not row.get("error") or row.get("completed_ns"):
                    raise ValueError(f"invalid drop record for {seq}")
                missing += 1
                dropped.append(row)
                continue
            t0, t1 = row["started_ns"], row["completed_ns"]
            latency, lag = row.get("latency_ns", 0), row.get("lag_ns", 0)
            if (not deadline <= t0 <= t1 <= r["measured_to_ns"]
                    or abs(latency - (t1 - t0)) > 10_000_000
                    or abs(lag - (t0 - deadline)) > 10_000_000):
                raise ValueError(f"invalid recorded timing for {seq}")
            if not row["workflow_id"] or row["workflow_id"] in workflow_ids:
                raise ValueError("missing or duplicate workflow ID")
            workflow_ids.add(row["workflow_id"])
            started.append(row)
            if t0 < end:
                per_second[(t0 - start) // SECOND]["started"] += 1
            if row.get("error"):
                bad += 1
                failed.append(row)
                continue
            if not row.get("run_id"):
                raise ValueError(f"successful workflow {seq} is missing a run ID")
            successful.append(row)
            good += 1
            if t1 < end:
                per_second[(t1 - start) // SECOND]["completed"] += 1
        elapsed = r["measured_to_ns"] - r["measured_from_ns"]
        if elapsed <= 0:
            raise ValueError("empty client measurement interval")
        clients.append({
            "shard": r["shard"], "task_list": r["task_list"], "cpu_affinity": r["cpu_status"],
            "gomaxprocs": r["gomaxprocs"], "cpu_seconds": r["cpu_ns"] / SECOND,
            "cpu_equivalent_cores": r["cpu_ns"] / elapsed,
            "cpu_ms_per_success": r["cpu_ns"] / 1e6 / good if good else None,
            "successful": good, "failed": bad, "dropped": missing,
            "start_offset_ms": (r["measured_from_ns"] - start) / 1e6,
            "drain_ms": (r["measured_to_ns"] - end) / 1e6,
        })

    seconds = duration / SECOND
    in_window = sum(x["completed"] for x in per_second)
    started_in_window = sum(x["started"] for x in per_second)
    last_result = max([end] + [row["completed_ns"] for row in started])
    # Exactly the same slow fraction and fast sample count as the frozen driver,
    # applied once to the merged results, with a reproducible fast sample.
    ordered = sorted(successful, key=lambda row: (-row["latency_ns"], row["seq"]))
    slow_count = (len(ordered) + 19) // 20
    fast = ordered[slow_count:]
    selected = {"slow": ordered[:slow_count], "fast": random.Random(0).sample(fast, min(20, len(fast)))}
    lag = quantiles_ns(row.get("lag_ns", 0) for row in started)
    middle_start, middle_end = start + duration // 4, end - duration // 4
    middle_completions = sum(middle_start <= row["completed_ns"] < middle_end for row in successful)
    summary = {
        "global_rate": rate, "duration_s": seconds, "window_start_ns": start, "window_end_ns": end,
        "shards": n, "queue_policy": queues, "payload_bytes": first["payload_bytes"], "sticky": first["sticky"],
        "scheduled": total, "starts_in_window": started_in_window, "started": len(started),
        "starts_after_window": len(started) - started_in_window,
        "successful": len(successful), "failed": len(failed), "dropped": len(dropped),
        "completed_in_window": in_window, "completed_after_window": len(successful) - in_window,
        "in_window_started_per_s": started_in_window / seconds,
        "in_window_completion_per_s": in_window / seconds,
        "middle_half_completion_per_s": middle_completions * SECOND / (middle_end - middle_start),
        "drained_completion_per_s": len(successful) * SECOND / (last_result - start),
        "latency_ms": quantiles_ns(row["latency_ns"] for row in successful),
        "scheduled_to_completion_ms": quantiles_ns(row["completed_ns"] - row["scheduled_ns"] for row in successful),
        "generator_lag_ms": lag, "clients": clients, "per_second": per_second,
        "errors": [{"seq": row["seq"], "error": row["error"]} for row in failed + dropped],
    }
    return summary, selected


def check_thresholds(summary, minimum_rate, max_lag):
    failures = []
    if summary["failed"] or summary["dropped"]:
        failures.append("SDK or generator failures")
    if minimum_rate is not None and (summary["in_window_completion_per_s"] < minimum_rate
                                     or summary["middle_half_completion_per_s"] < minimum_rate):
        failures.append("durable completion rate below minimum")
    lag = summary["generator_lag_ms"]["p99"]
    if max_lag is not None and (lag is None or lag > max_lag):
        failures.append("generator lag exceeds limit")
    summary["minimum_completion_per_s"] = minimum_rate
    summary["max_generator_p99_ms"] = max_lag
    summary["qualification_errors"] = failures
    return failures


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--queues", required=True, choices=["shared", "unique"])
    parser.add_argument("--summary", type=Path, required=True)
    parser.add_argument("--tail-selection", type=Path, required=True)
    parser.add_argument("--minimum-rate", type=float)
    parser.add_argument("--max-generator-p99-ms", type=float)
    parser.add_argument("ledgers", type=Path, nargs="+")
    args = parser.parse_args()
    summary, tail = aggregate([json.loads(path.read_text()) for path in args.ledgers], args.queues)
    failures = check_thresholds(summary, args.minimum_rate, args.max_generator_p99_ms)
    args.summary.write_text(json.dumps(summary, indent=2) + "\n")
    args.tail_selection.write_text(json.dumps(tail) + "\n")
    if failures:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
