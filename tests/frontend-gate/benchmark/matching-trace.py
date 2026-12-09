#!/usr/bin/env python3
"""Verify the same-image Matching trace experiment and extract phase distributions."""

from collections import Counter, defaultdict
from hashlib import sha256
import json
import shlex
from pathlib import Path
from statistics import median
import sys


def load(path):
    return json.loads(path.read_text())


def fields(line, marker):
    return dict(field.split("=", 1) for field in line.split(marker, 1)[1].split() if "=" in field)


def distribution(values):
    values = sorted(values)
    return {"n": len(values), **({
        "p50": round(median(values), 4),
        "p95": round(values[int(.95 * (len(values) - 1))], 4),
        "p99": round(values[int(.99 * (len(values) - 1))], 4),
        "max": round(values[-1], 4),
    } if values else {})}


def trace_rows(path, samples, traced):
    matching = defaultdict(lambda: defaultdict(list))
    history = defaultdict(lambda: defaultdict(list))
    waits = defaultdict(dict)
    counts = Counter()
    measured = {(row["workflow_id"], row["run_id"]) for row in samples}
    with path.open(errors="replace") as stream:
        for line in stream:
            if "MTRACE " in line:
                row = fields(line, "MTRACE ")
                stage = row["stage"]
                counts[stage] += 1
                row["t_ns"] = int(row["t_ns"])
                if stage in ("poll_registered", "poll_wait_ended"):
                    waits[int(row["wait"])][stage] = row
                    continue
                key = tuple(bytes.fromhex(row[name]).decode() for name in ("wf_hex", "run_hex"))
                if key in measured:
                    matching[(*key, int(row["schedule"]))][stage].append(row)
            if "DTRACE epoch_ns=" in line and "history-" in line.split("|", 1)[0]:
                row = fields(line, "DTRACE ")
                key = row.get("wf"), row.get("run")
                stage = row["stage"]
                if key in measured and "schedule_id" in row and stage in (
                    "d2_add_decision_returned", "e_record_started_received"
                ):
                    history[(*key, int(row["schedule_id"]))][stage].append(row)
    assert bool(counts) == traced, (path, counts)
    return matching, history, waits, counts


def summarize(samples, matching, history, waits, traced):
    stats = defaultdict(list)
    coverage = Counter()
    intervals = defaultdict(list)
    for wait in waits.values():
        start, end = wait.get("poll_registered"), wait.get("poll_wait_ended")
        if start and end:
            intervals[(start["list_hex"], start["queue_domain"])].append((start["t_ns"], end["t_ns"]))
    for workflow in samples:
        for decision, schedule in enumerate(workflow["schedules"], 1):
            prefix = f"decision{decision}"
            key = workflow["workflow_id"], workflow["run_id"], schedule
            h = history[key]
            ack, receive = (h[name] for name in ("d2_add_decision_returned", "e_record_started_received"))
            coverage[f"{prefix}_expected"] += 1
            if len(ack) == len(receive) == 1:
                # Both lines come from the same History process.
                stats[f"{prefix}.history_ack_to_receive"].append(
                    float(receive[0]["t_ms"]) - float(ack[0]["t_ms"])
                )
            if not traced:
                continue
            m = matching[key]
            claims = m["poll_claimed"]
            if len(claims) != 1:
                coverage[f"{prefix}_ambiguous_claim"] += 1
                continue
            claim = claims[0]
            mode = "sync" if claim["sync"] == "true" else "persisted"
            coverage[f"{prefix}_{mode}"] += 1
            if claim["forwarded"] == "true":
                coverage[f"{prefix}_forwarded"] += 1
                continue
            task = claim["task"]
            attempt = [row for row in m["history_attempt"] if row["task"] == task]
            returned = [row for row in m["history_returned"] if row["task"] == task]
            if len(attempt) != 1 or len(returned) != 1 or returned[0]["ok"] != "true":
                coverage[f"{prefix}_non_single_successful_attempt"] += 1
                continue
            attempt, returned = attempt[0], returned[0]

            def phase(name, start, end):
                stats[f"{prefix}.{mode}.{name}"].append((end["t_ns"] - start["t_ns"]) / 1e6)

            phase("claim_to_history_attempt", claim, attempt)
            phase("history_attempt_to_return", attempt, returned)
            if len(receive) == 1:
                # Same runner, different services. These two edges use realtime.
                stats[f"{prefix}.{mode}.history_attempt_to_receive_wall"].append(
                    (int(receive[0]["epoch_ns"]) - int(attempt["epoch_ns"])) / 1e6
                )
            if mode == "sync":
                continue
            stages = [[row for row in m[stage] if
                       (row["task"], row["list_hex"], row["queue_domain"]) ==
                       (task, claim["list_hex"], claim["queue_domain"])]
                      for stage in ("persisted", "reader_discovered", "reader_head")]
            if any(len(rows) != 1 for rows in stages):
                coverage[f"{prefix}_incomplete_reader_chain"] += 1
                continue
            persisted, discovered, head = [rows[0] for rows in stages]
            coverage[f"{prefix}_full_persisted_chain"] += 1
            phase("persisted_to_discovered", persisted, discovered)
            phase("discovered_to_head", discovered, head)
            phase("head_to_claim", head, claim)
            phase("persisted_to_claim", persisted, claim)
            stats[f"{prefix}.{mode}.task_age_at_claim"].append(int(claim["task_age_us"]) / 1000)
            if len(ack) == 1:
                stats[f"{prefix}.{mode}.ack_to_discovery_wall"].append(
                    (int(discovered["epoch_ns"]) - int(ack[0]["epoch_ns"])) / 1e6
                )
            poll = waits[int(claim["wait"])].get("poll_registered")
            if poll:
                phase("registration_to_claim", poll, claim)
                coverage[f"{prefix}_claim_poller_arrived_after_head"] += poll["t_ns"] > head["t_ns"]
            queue = (head["list_hex"], head["queue_domain"].removeprefix("Some(").removesuffix(")"))
            available = sum(start <= head["t_ns"] < end for start, end in intervals[queue])
            stats[f"{prefix}.{mode}.registered_polls_at_head"].append(available)
    return {"coverage": dict(coverage), "distributions_ms_unless_count": {
        phase: distribution(values) for phase, values in sorted(stats.items())
    }}


def main(root, expected_head):
    out = root / "paired-benchmark"
    meta = load(out / "host.json")
    source = dict(line.split("=", 1) for line in (out / "source.txt").read_text().splitlines())
    assert source["head"] == expected_head
    poller_ab = meta.get("decision_pollers")
    assert bool(poller_ab) != meta["matching_trace"] and meta["shape"] == "echo"
    arms = ("rust-p2", "rust-p4") if poller_ab else ("rust-off", "rust-on")
    if poller_ab:
        assert poller_ab == dict(zip(arms, (2, 4)))
    assert meta["concurrency"] == [128] and meta["warmup"] == 100
    commands = {row["name"]: row for row in load(out / "commands.json")}
    assert commands["cleanup"]["exit_code"] == 0
    mysql_ids, mysql_images = set(), set()
    evidence = {str(p.relative_to(root)): sha256(p.read_bytes()).hexdigest() for p in (
        root / "rust-binary.sha256", root / "drivers.sha256", out / "source.txt",
        out / "host.json", out / "commands.json",
    )}
    cells = []
    for rep in range(meta["repetitions"]):
        for arm in arms:
            stem = f"{rep:02d}-{arm}"
            key = f"{stem}-c128"
            assert commands[f"down-after-{stem}"]["exit_code"] == 0
            assert commands[f"run-{key}"]["exit_code"] == 0
            if poller_ab:
                argv = shlex.split(commands[f"run-{key}"]["command"])
                assert argv[argv.index("-decision-pollers") + 1] == str(poller_ab[arm])
            ids = load(out / f"identities-{stem}.json")
            assert all(ids[name]["image_id"] == source["rust_image"] for name in meta["rust_services"])
            mysql = ids["mysql"]
            assert mysql["Id"] not in mysql_ids
            mysql_ids.add(mysql["Id"])
            mysql_images.add(mysql["Image"])
            result = load(out / f"result-{key}.json")
            n = result["successful"]
            assert n == result["requests"] == meta["requests"] and not result["failed"] and not result["errors"]
            assert result["concurrency"] == 128 and result["warmup"] == 100
            samples = load(out / f"result-{key}-samples.json")
            assert len(samples) == n
            log = out / f"services-{stem}.log"
            traces = trace_rows(log, samples, arm == "rust-on")
            matching, history, _, counts = traces
            schedules = defaultdict(set)
            for wf, run, schedule in history.keys() | matching.keys():
                schedules[(wf, run)].add(schedule)
            for sample in samples:
                sample["schedules"] = sorted(schedules[(sample["workflow_id"], sample["run_id"])])
                assert len(sample["schedules"]) == 2, sample
            samples.sort(key=lambda row: row["latency_ms"], reverse=True)
            all_phases = summarize(samples, *traces[:3], arm == "rust-on")
            tail_phases = summarize(samples[:(n + 19) // 20], *traces[:3], arm == "rust-on")
            if arm == "rust-on":
                assert sum(tail_phases["coverage"].get(f"decision{i}_full_persisted_chain", 0)
                           for i in (1, 2)) > 0, tail_phases
            resource_file = out / f"resources-{key}.json"
            cgroup_file = out / f"cgroup-extra-{key}.json"
            resources = load(resource_file)["containers"]
            mysql_cgroup = load(cgroup_file)["delta"][mysql["Name"].lstrip("/")]
            elapsed = result["elapsed_seconds"]
            files = [log, resource_file, cgroup_file, out / f"identities-{stem}.json",
                     out / f"result-{key}.json", out / f"result-{key}-samples.json"]
            evidence.update({str(p.relative_to(root)): sha256(p.read_bytes()).hexdigest() for p in files})
            cells.append({
                "rep": rep, "arm": arm, "successes": n, "elapsed_seconds": elapsed,
                "workflows_per_s": result["successful_workflows_per_second"],
                "p95_ms": result["latency_ms"]["p95"], "p99_ms": result["latency_ms"]["p99"],
                "matching_cpu_s_per_1000": resources[ids["matching"]["container_name"]]["cpu_seconds"] * 1000 / n,
                "mysql_average_cores": mysql_cgroup["usage_usec"] / (1e6 * elapsed),
                "mysql_throttled_periods": mysql_cgroup["nr_throttled"],
                "mysql_periods": mysql_cgroup["nr_periods"],
                "trace_events_including_warmup": dict(counts),
                "all": all_phases, "slowest_5_pct": tail_phases,
            })
    assert len(mysql_images) == 1
    metrics = ("workflows_per_s", "p95_ms", "p99_ms", "matching_cpu_s_per_1000")
    pair_overhead_pct = [
        {metric: 100 * (on[metric] / off[metric] - 1) for metric in metrics}
        for off, on in zip(cells[::2], cells[1::2])
    ]
    print(json.dumps({
        "source": source, "host": meta, "mysql_image_id": mysql_images.pop(),
        "measurement_input_sha256": evidence,
        "rust_binary_sha256": (root / "rust-binary.sha256").read_text().splitlines(),
        "driver_binary_sha256": (root / "drivers.sha256").read_text().splitlines(),
        "cells": cells,
        ("four_vs_two_decision_pollers_change_pct_by_pair" if poller_ab else
         "trace_on_vs_off_change_pct_by_pair"): pair_overhead_pct,
    }, indent=2))


if __name__ == "__main__":
    main(Path(sys.argv[1]), sys.argv[2])
