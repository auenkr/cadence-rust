#!/usr/bin/env python3
"""Summarize a downloaded paired benchmark artifact without running the workload."""

import argparse
import json
import re
from collections import defaultdict
from itertools import product
from pathlib import Path
from statistics import median


def load(path):
    return json.loads(path.read_text())


def trace_hops(out):
    """Join History stages by workflow and run IDs. Do not join anonymous RPCs by time."""
    stage_re = re.compile(r"DTRACE epoch_ns=(\d+).*? stage=(\S+) wf=(\S+) run=(\S+)")
    stages = defaultdict(lambda: defaultdict(list))
    permit_waits = defaultdict(dict)
    read_times = defaultdict(dict)
    for path in sorted(out.glob("services-*-rust.log")):
        for line in path.read_text(errors="replace").splitlines():
            match = stage_re.search(line)
            if match and match[3] != "-":
                key, stage, timestamp = (match[3], match[4]), match[2], int(match[1])
                stages[key][stage].append(timestamp)
                task = re.search(r"\btask_id=(\d+)", line)
                if task and stage == "c0_transfer_task_read":
                    read_times[key][timestamp] = task[1]
                elif task and stage == "c1_queue_rate_limiter_wait":
                    wait = re.search(r"\bwait_ms=([\d.]+)", line)
                    if wait:
                        permit_waits[key][task[1]] = float(wait[1])
    gaps = {}
    limiter = defaultdict(lambda: {"paired_reads": 0, "recorded_waits_ms": []})
    for tail in sorted(out.glob("result-*-rust-c*-tail-history.json")):
        for sample in load(tail)["slow"]:
            key = sample["workflow_id"], sample["run_id"]
            events = stages.get(key, {})
            for begin, end in (
                ("c0_transfer_task_read", "c_transfer_picked_up"),
                ("c_transfer_picked_up", "d_add_decision_sent"),
                ("d_add_decision_sent", "e_record_started_received"),
                ("d_add_decision_sent", "d2_add_decision_returned"),
                ("d2_add_decision_returned", "e_record_started_received"),
                ("e_record_started_received", "g_record_started_returned"),
                ("e_record_started_received", "f_lock_acquired"),
                ("f_lock_acquired", "f2_update_done"),
            ):
                starts, ends = sorted(events.get(begin, [])), sorted(events.get(end, []))
                if len(starts) == len(ends) == 2 and starts[0] <= ends[0] < starts[1] <= ends[1]:
                    for i, (a, b) in enumerate(zip(starts, ends), 1):
                        gaps.setdefault(f"decision{i}:{begin}->{end}", []).append((b - a) / 1e6)
            notified, reads = events.get("b_transfer_notified", []), sorted(events.get("c0_transfer_task_read", []))
            if len(notified) == 1 and len(reads) == 2 and reads[0] < notified[0] <= reads[1]:
                gaps.setdefault("decision2:notified->read", []).append((reads[1] - notified[0]) / 1e6)
            if len(reads) == 2 and sample["start_unix_nano"] <= reads[0]:
                gaps.setdefault("decision1:client_start->read", []).append((reads[0] - sample["start_unix_nano"]) / 1e6)
                for i, read in enumerate(reads, 1):
                    task = read_times[key].get(read)
                    if task:
                        row = limiter[f"decision{i}"]
                        row["paired_reads"] += 1
                        if task in permit_waits[key]:
                            row["recorded_waits_ms"].append(permit_waits[key][task])
    return {"slow_hops": {phase: {"count": len(values), "median_ms": median(values),
                                  "p95_ms": sorted(values)[int(0.95 * (len(values) - 1))]}
                          for phase, values in sorted(gaps.items())},
            "slow_reads_with_limiter_wait_over_5ms": limiter}


def cpu_profiles(out):
    """Share of weighted perf stacks containing each frame family."""
    families = {
        "mysql_driver": r"\bmysql(?:::|_common::|_async::)",
        "mysql_pool_checkout": r"SyncConnectionPool>::checkout",
        "mysql_connection_setup": r"<mysql::conn::Conn>::(?:connect|new)",
        "mysql_statement_prepare": r"<mysql::conn::Conn>::(?:_prepare|prep)",
        "kernel_syscall": r"\b(?:do_syscall_64|entry_SYSCALL_64|__x64_sys_)",
        "history_sql_update": r"SqlWorkflowStore>::update::",
    }
    patterns = {name: re.compile(pattern) for name, pattern in families.items()}
    profiles = {}
    for path in sorted(out.glob("profile-*.folded")):
        weights = dict.fromkeys(families, 0)
        total = copy_weight = 0
        for line in path.read_text().splitlines():
            stack, count = line.rsplit(" ", 1)
            weight = int(count)
            total += weight
            for name, pattern in patterns.items():
                if pattern.search(stack):
                    weights[name] += weight
            if stack.rsplit(";", 1)[-1] == "memcpy":
                copy_weight += weight
        profiles[path.stem] = {
            "total_weight": total,
            "inclusive_percent": {name: 100 * weight / total for name, weight in weights.items()},
            "memcpy_self_percent": 100 * copy_weight / total,
        }
    return profiles


def sql_counts(out, key, workflow_count):
    before = out / f"sqldigest-reset-{key}.log"
    after = out / f"sqldigest-{key}.log"
    status_re = re.compile(r"^(Com_[a-z_]+|Questions|Bytes_[a-z_]+)\t(\d+)$", re.M)
    baseline = {key: int(value) for key, value in status_re.findall(before.read_text())}
    result = after.read_text()
    counters = {name: int(value) - baseline[name] for name, value in status_re.findall(result)}
    statement_re = re.compile(r"^(\d+)\t\d+\t(Execute|Query)\t(.+)$", re.M)
    return {"counters": counters, "per_workflow_including_warmup": {
                name: count / workflow_count for name, count in counters.items()},
            "general_log_top_groups": [{"calls": int(count), "type": kind, "sql": sql}
                                       for count, kind, sql in statement_re.findall(result)]}


def passive_mysql_counts(out, key):
    status_re = re.compile(r"^(Com_[a-z_]+|Questions|Bytes_[a-z_]+|Innodb_[a-z_]+)\t(\d+)$", re.M)
    before = (out / f"mysql-status-before-{key}.log").read_text()
    after = (out / f"mysql-status-after-{key}.log").read_text()
    baseline = {name: int(value) for name, value in status_re.findall(before)}
    delta = {name: int(value) - baseline[name] for name, value in status_re.findall(after)}
    assert "Innodb_row_lock_time" in delta and "Innodb_log_waits" in delta, key
    assert min(delta.values()) >= 0, key
    settings = list(zip(after.splitlines()[-2].split("\t"), after.splitlines()[-1].split("\t")))
    assert {name for name, _ in settings} == {"version", "innodb_flush_log_at_trx_commit", "sync_binlog", "log_bin"}, key
    assert before.splitlines()[-2:] == after.splitlines()[-2:], key
    return {"delta": delta, "settings": dict(settings)}


def mysql_workflow_digests(out, key, workflow_count):
    def read(edge):
        lines = (out / f"mysql-digests-{edge}-{key}.log").read_text().splitlines()
        assert lines[0].split("\t") == [
            "SCHEMA_NAME", "DIGEST_TEXT", "COUNT_STAR", "SUM_TIMER_WAIT", "SUM_LOCK_TIME", "SUM_ERRORS"
        ], key
        return {(schema, sql): tuple(map(int, values))
                for schema, sql, *values in (line.split("\t") for line in lines[1:])}

    before, after = read("before"), read("after")
    assert before.keys() <= after.keys(), key
    statements = []
    for (schema, sql), values in after.items():
        calls, elapsed, lock, errors = (new - old for new, old in
                                       zip(values, before.get((schema, sql), (0, 0, 0, 0))))
        assert min(calls, elapsed, lock, errors) >= 0, key
        if calls:
            statements.append({"schema": schema, "sql": sql, "calls": calls,
                               "calls_per_started_workflow": calls / workflow_count,
                               "elapsed_ms": elapsed / 1e9, "lock_ms": lock / 1e9, "errors": errors})
    return sorted(statements, key=lambda row: -row["calls"])


def mysql_prepared_counts(out, key):
    def read(edge):
        lines = (out / f"mysql-prepared-{edge}-{key}.log").read_text().splitlines()
        assert lines[0].split("\t") == [
            "OBJECT_INSTANCE_BEGIN", "OWNER_THREAD_ID", "STATEMENT_ID", "SQL_TEXT",
            "COUNT_EXECUTE", "SUM_TIMER_EXECUTE", "SUM_LOCK_TIME", "SUM_ERRORS"
        ], key
        return {tuple(parts[:4]): tuple(map(int, parts[4:]))
                for parts in (line.split("\t") for line in lines[1:])}

    before, after = read("before"), read("after")
    totals = defaultdict(lambda: [0, 0, 0, 0])
    for identity, values in after.items():
        delta = [new - old for new, old in zip(values, before.get(identity, (0, 0, 0, 0)))]
        assert min(delta) >= 0, (key, identity)
        totals[identity[3]] = [old + new for old, new in zip(totals[identity[3]], delta)]
    assert any(sql.startswith("INSERT INTO history_node") and counts[0]
               for sql, counts in totals.items()), key
    return [{"sql": sql, "calls_lower_bound": calls, "elapsed_ms_lower_bound": elapsed / 1e9,
             "lock_ms_lower_bound": lock / 1e9, "errors_lower_bound": errors}
            for sql, (calls, elapsed, lock, errors) in sorted(totals.items(), key=lambda pair: -pair[1][0])
            if calls]


def mysql_pool_counts(out, key, identities):
    def snapshot(edge):
        tables = {}
        headers = {
            "Variable_name": "status",
            "CURRENT_CONNECTIONS": "accounts",
            "EVENT_NAME": "commands",
            "DIGEST_TEXT": "setup_digests",
        }
        for line in (out / f"mysql-pool-{edge}-{key}.log").read_text().splitlines():
            row = line.split("\t")
            header = next((headers[column] for column in row if column in headers), None)
            if header:
                table = tables.setdefault(header, {})
                continue
            if len(row) == 2:
                table[row[0]] = int(row[1])
            elif len(row) == 4 and table is tables.get("accounts"):
                table[tuple(row[:2])] = tuple(map(int, row[2:]))
            elif len(row) == 4 and table is tables.get("commands"):
                table[tuple(row[:3])] = int(row[3])
            elif len(row) == 4 and table is tables.get("setup_digests"):
                table[tuple(row[:2])] = tuple(map(int, row[2:]))
        assert "Connections" in tables["status"], key
        assert "accounts" in tables, key
        return tables

    before, after = snapshot("before"), snapshot("after")
    host_services = {}
    for service, identity in identities.items():
        if service == "mysql":
            continue
        name = identity["container_name"]
        host_services[name] = service
        for network, addresses in identity["network_addresses"].items():
            host_services[f"{name}.{network}"] = service
            host_services[addresses["IPAddress"]] = service

    accounts = []
    for (user, host), (current, total) in sorted(after["accounts"].items()):
        old_current, old_total = before["accounts"].get((user, host), (0, 0))
        new = total - old_total
        disconnected = new + old_current - current
        assert min(new, disconnected) >= 0, (key, user, host)
        commands = {event: value - before.get("commands", {}).get((user, host, event), 0)
                    for (u, h, event), value in after.get("commands", {}).items()
                    if (u, h) == (user, host)}
        accounts.append({"user": user, "host": host, "service": host_services.get(host),
                         "open_before": old_current, "open_after": current, "new": new,
                         "disconnected": disconnected, "commands": commands})

    setup = []
    for (schema, sql), (calls, timer_ps) in sorted(after.get("setup_digests", {}).items()):
        old_calls, old_timer_ps = before.get("setup_digests", {}).get((schema, sql), (0, 0))
        setup.append({"schema": schema, "sql": sql, "calls": calls - old_calls,
                      "elapsed_ms": (timer_ps - old_timer_ps) / 1e9})
    status = {name: value - before["status"][name] for name, value in after["status"].items()
              if name not in {"Max_used_connections", "Threads_connected"}}
    return {"accounts": accounts, "setup": setup, "status_delta": status,
            "max_used_connections": after["status"]["Max_used_connections"]}


def report(root):
    out = root / "paired-benchmark"
    host = load(out / "host.json")
    commands = load(out / "commands.json")
    command_records = {event["name"]: event for event in commands}
    sources = dict(line.split("=", 1) for line in (out / "source.txt").read_text().splitlines())
    assert (root / "paired-runner.exit").read_text().strip() == "0"
    assert command_records["cleanup"]["exit_code"] == 0
    cells, seen_database = [], set()
    arms = host["service_images"]
    for rep, arm in product(range(host["repetitions"]), arms):
        stem = f"{rep:02d}-{arm}"
        identities = load(out / f"identities-{stem}.json")
        db = identities["mysql"]
        if host.get("mysql_history_sql"):
            for field, expected in {"Memory": 1800 << 20, "MemorySwap": 1800 << 20,
                                    "NanoCpus": 1_500_000_000, "PidsLimit": 2048}.items():
                assert db["HostConfig"][field] == expected, (stem, field)
        assert db["Id"] not in seen_database, f"reused MySQL container in {stem}"
        seen_database.add(db["Id"])
        assert command_records[f"down-after-{stem}"]["exit_code"] == 0
        for service, tag in arms[arm].items():
            service_identity = identities[service]
            assert service_identity["image"] == tag, service_identity
            image = "go" if tag == "cadence-go:ci" else "control" if tag == host.get("control_image") else "rust"
            assert service_identity["image_id"] == sources[f"{image}_image"], service_identity
        for c in host["concurrency"]:
            key = f"{stem}-c{c}"
            result = load(out / f"result-{key}.json")
            n, elapsed = result["successful"], result["elapsed_seconds"]
            assert n == result["requests"] == host["requests"], key
            assert result["failed"] == 0 and not result["errors"], key
            assert result["concurrency"] == c and result["payload_bytes"] == host["payload_bytes"], key
            assert result["warmup"] == host["warmup"] and result["sticky_execution"] is False, key
            resources = load(out / f"resources-{key}.json")["containers"]
            cg = load(out / f"cgroup-extra-{key}.json")
            db_name = db["Name"].lstrip("/")
            components = {}
            for service in arms[arm]:
                name = identities[service]["container_name"]
                row, delta = resources[name], cg["delta"][name]
                components[service] = {
                    "cpu_s_per_1000": row["cpu_seconds"] * 1000 / n,
                    "average_cpu_cores": row["average_cpu_cores"],
                    "sampled_peak_mib": row["peak_cgroup_memory_bytes"] / 2**20,
                    "throttled_s": delta["throttled_usec"] / 1e6,
                }
            db_delta = cg["delta"][db_name]
            components["mysql"] = {
                "cpu_s_per_1000": db_delta["usage_usec"] / (1000 * n),
                "average_cpu_cores": db_delta["usage_usec"] / (1e6 * elapsed),
                "throttled_s": db_delta["throttled_usec"] / 1e6,
                "throttled_periods": db_delta["nr_throttled"],
                "periods": db_delta["nr_periods"],
                "largest_endpoint_mib": max(cg[edge][db_name]["memory_bytes"] for edge in ("before", "after")) / 2**20,
            }
            driver = out / f"driver-usage-{key}.json"
            if driver.exists():
                usage = load(driver)
                upper_cpu = usage["user_seconds"] + usage["system_seconds"]
                components["driver"] = {"cpu_s_per_1000_upper": upper_cpu * 1000 / n,
                                        "average_cpu_cores_upper": upper_cpu / elapsed,
                                        "lifetime_peak_rss_mib": usage["peak_rss_kib"] / 1024}
            sampled = load(out / f"result-{key}-tail-history.json")["slow"]
            fractions = []
            for sample in sampled:
                gaps = sample["gaps_ms"]
                if all(gap in gaps for gap in ("2_dec1_scheduled_to_started", "8_dec2_scheduled_to_started")):
                    fractions.append((gaps["2_dec1_scheduled_to_started"] + gaps["8_dec2_scheduled_to_started"])
                                     / sample["latency_ms"])
            completions = sorted(s["start_unix_nano"] + round(s["latency_ms"] * 1e6)
                                 for s in load(out / f"result-{key}-samples.json"))
            assert len(completions) == n, key
            first, last = n // 4, 3 * n // 4
            central_span = (completions[last] - completions[first]) / 1e9
            cells.append({"rep": rep, "arm": arm, "concurrency": c, "successes": n, "errors": result["failed"],
                          "workflows_per_s": result["successful_workflows_per_second"], "elapsed_s": elapsed,
                          "central_50pct_completions_s": central_span,
                          "central_50pct_workflows_per_s": (last - first) / central_span if central_span else None,
                          "p95_ms": result["latency_ms"]["p95"], "p99_ms": result["latency_ms"]["p99"],
                          "slow_history_samples": len(fractions),
                          "slow_median_fraction_waiting_for_decision_start": median(fractions) if fractions else None,
                          "mysql_image": db["Image"], "components": components})
            if host["sql_digest"]:
                cells[-1]["sql"] = sql_counts(out, key, n + host["warmup"])
            if host.get("mysql_status"):
                cells[-1]["mysql_status"] = passive_mysql_counts(out, key)
            if (out / f"mysql-pool-after-{key}.log").exists():
                pool = mysql_pool_counts(out, key, identities)
                pool["rendered_store_config"] = {
                    service: (out / f"pool-config-{stem}-{service}.log").read_text().splitlines()
                    for service in arms[arm]}
                pool["sampled_service_anon_mib"] = {
                    service: resources[identities[service]["container_name"]]["peak_cgroup_anon_bytes"] / 2**20
                    for service in arms[arm]}
                if db_name in resources:
                    components["mysql"]["sampled_peak_mib"] = resources[db_name]["peak_cgroup_memory_bytes"] / 2**20
                    components["mysql"]["sampled_peak_anon_mib"] = resources[db_name]["peak_cgroup_anon_bytes"] / 2**20
                cells[-1]["mysql_pool"] = pool
            if host.get("mysql_history_sql"):
                cells[-1]["sql_digests"] = mysql_workflow_digests(out, key, n + host["warmup"])
                if (out / f"mysql-prepared-after-{key}.log").exists():
                    cells[-1]["sql_prepared"] = mysql_prepared_counts(out, key)
            if host.get("mysql_history_idle_ab"):
                peaks = load(out / f"process-rss-{key}.json")
                assert set(peaks) == set(arms[arm]) | {"mysql"} and all(peaks.values()), key
                cells[-1]["process_lifetime_peak_rss"] = peaks
    if host.get("mysql_history_idle_ab"):
        assert set(arms) == {"rust", "idle20"}, arms
        assert arms["rust"] == arms["idle20"], arms
        assert len({cell["mysql_image"] for cell in cells}) == 1
        for settings in (cell["mysql_status"]["settings"] for cell in cells):
            assert all(settings[key] == "1" for key in ("innodb_flush_log_at_trx_commit", "sync_binlog", "log_bin"))
        for rep, c in product(range(host["repetitions"]), host["concurrency"]):
            configs = {cell["arm"]: cell["mysql_pool"]["rendered_store_config"] for cell in cells
                       if cell["rep"] == rep and cell["concurrency"] == c}
            control, candidate = configs["rust"], configs["idle20"]
            assert len(control["history"]) == 2 and all("databaseName:" in row for row in control["history"])
            expected = ["                maxIdleConns: 20", *control["history"]]
            assert candidate == {**control, "history": expected}, configs
    if host.get("mysql_history_sql"):
        paired = host["control_image"] is not None
        expected_arms = ("control", "rust") if paired else ("rust",)
        assert set(arms) == set(expected_arms), arms
        assert not paired or host["repetitions"] >= 2
        if paired:
            assert all(arms["rust"][service] == arms["control"][service]
                       for service in ("frontend", "matching", "worker")), arms
        expected_runs = [f"run-{rep:02d}-{arm}-c{c}"
                         for rep in range(host["repetitions"])
                         for arm in (expected_arms if rep % 2 == 0 else reversed(expected_arms))
                         for c in host["concurrency"]]
        assert [row["name"] for row in commands if row["name"].startswith("run-")] == expected_runs
        assert len({cell["mysql_image"] for cell in cells}) == 1
        expected_configs = {service: ["                databaseName: cadence",
                                      "                databaseName: cadence_visibility"] for service in arms["rust"]}
        expected_configs["history"].insert(0, "                maxIdleConns: 20")
        for cell in cells:
            assert cell["mysql_pool"]["rendered_store_config"] == expected_configs, cell["mysql_pool"]
            assert cell["mysql_pool"]["status_delta"]["Performance_schema_digest_lost"] == 0
            assert all(cell["mysql_status"]["settings"][key] == "1"
                       for key in ("innodb_flush_log_at_trx_commit", "sync_binlog", "log_bin"))
            assert all(cell["mysql_status"]["delta"][key] > 0 for key in ("Com_stmt_execute", "Com_commit"))
    metadata = {path.name: path.read_text().strip()
                for pattern in ("*.sha256", "machine-spec.md", "control-head.txt", "published-image.txt")
                for path in sorted(root.glob(pattern))}
    summary = {"host": host, "sources": sources, "metadata": metadata, "cells": cells,
               "slow_workflow_trace": trace_hops(out) if host["cpu_profile_services"] else {}}
    if host["cpu_profile_services"]:
        summary["cpu_profiles"] = cpu_profiles(out)
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("artifact", type=Path, help="download or extract the paired-benchmark artifact here")
    args = parser.parse_args()
    print(json.dumps(report(args.artifact), indent=2))
