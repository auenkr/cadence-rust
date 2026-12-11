#!/usr/bin/env python3
"""Summarize native replay CPU from the hosted raw measurement."""
import csv
import json
from pathlib import Path
from statistics import median
import sys

BUDGET_NS = 2e9 / 3899
LOCAL_SHARE = 0.922  # Fixed nonsticky echo census, Actions run 48675704788.
ROUTES = ("local", "matching")
TRANSITIONS = {
    "create", "decision_start_1", "schedule_activity", "matching_activity_start",
    "activity_complete", "decision_start_2", "workflow_complete",
}
CODECS = {"history_encode", "history_decode", "sql_execution_encode"}


def distribution(values):
    return dict(min=min(values), median=median(values), max=max(values))


def summarize(path):
    engines, stages, codecs = {}, {}, {}
    for line in path.read_text().splitlines():
        # The test harness prefixes the very first printed line with the test name.
        if not line.startswith(("engine,", "transition,", "codec,")):
            continue
        kind, sample, route, cpu, count, mode, elapsed, *wall = next(csv.reader([line]))
        key = (int(sample), route, mode)
        cell = {"cpu": int(cpu), "count": int(count), "cpu_ns": int(elapsed)}
        table = {"engine": engines, "transition": stages, "codec": codecs}[kind]
        assert key not in table, key
        if wall:
            cell["wall_ns"] = int(wall[0])
            assert 0 < cell["cpu_ns"] <= 1.02 * cell["wall_ns"], (key, cell)
        assert cell["cpu_ns"] >= 0 and cell["count"] in (4096, 8192), (key, cell)
        table[key] = cell

    samples = sorted({sample for sample, _, _ in engines})
    assert samples == list(range(8)), samples
    assert len(engines) == len(samples) * len(ROUTES) * 2
    assert len(stages) == len(samples) * len(ROUTES) * len(TRANSITIONS)
    assert len(codecs) == len(samples) * len(ROUTES) * len(CODECS)
    route_stats = {}
    combined = []

    def ns(table, key):
        return table[key]["cpu_ns"] / table[key]["count"]

    for sample in samples:
        cpu_set = {engines[sample, route, "false"]["cpu"] for route in ROUTES}
        assert len(cpu_set) == 2, (sample, cpu_set)
        for route in ROUTES:
            reference = engines[sample, route, "false"]
            stage_mode = engines[sample, route, "true"]
            assert (reference["cpu"], reference["count"]) == (stage_mode["cpu"], stage_mode["count"])
            accounted = sum(stages[sample, route, stage]["cpu_ns"] for stage in TRANSITIONS)
            assert 0 < accounted <= stage_mode["cpu_ns"]
            assert (stages[sample, route, "matching_activity_start"]["cpu_ns"] == 0) == (route == "local")
            for table, modes in ((stages, TRANSITIONS), (codecs, CODECS)):
                for mode in modes:
                    cell = table[sample, route, mode]
                    assert (cell["cpu"], cell["count"]) == (reference["cpu"], reference["count"])
        engine = sum(
            weight * ns(engines, (sample, route, "false"))
            for route, weight in zip(ROUTES, (LOCAL_SHARE, 1 - LOCAL_SHARE))
        )
        execution_codec = sum(
            weight * ns(codecs, (sample, route, "sql_execution_encode"))
            for route, weight in zip(ROUTES, (LOCAL_SHARE, 1 - LOCAL_SHARE))
        )
        combined.append({"sample": sample, "engine_ns": engine, "extra_execution_sql_codec_ns": execution_codec,
                         "engine_and_execution_sql_codec_ns": engine + execution_codec,
                         "budget_remaining_ns": BUDGET_NS - engine - execution_codec})

    for route in ROUTES:
        totals = [engines[s, route, "false"] for s in samples]
        assert sorted({row["cpu"] for row in totals}) == sorted(cpu_set)
        assert [row["cpu"] for row in totals] == [totals[0]["cpu"], totals[1]["cpu"]] * 4
        assert [row["count"] for row in totals] == [4096, 4096, 8192, 8192] * 2
        route_stats[route] = {
            "engine_ns": distribution([ns(engines, (s, route, "false")) for s in samples]),
            "runs": totals,
            "cpu_to_wall": distribution([row["cpu_ns"] / row["wall_ns"] for row in totals]),
            "clocked_to_unclocked": distribution([ns(engines, (s, route, "true")) / ns(engines, (s, route, "false"))
                                                  for s in samples]),
            "transition_ns": {name: distribution([ns(stages, (s, route, name)) for s in samples])
                              for name in sorted(TRANSITIONS)},
            "codec_ns": {name: distribution([ns(codecs, (s, route, name)) for s in samples])
                         for name in sorted(CODECS)},
        }

    return {
        "cpu_budget_ns": BUDGET_NS,
        "local_share_in_prior_fixed_echo": LOCAL_SHARE,
        "routes": route_stats,
        "weighted_runs": combined,
        "weighted": {metric: distribution([row[metric] for row in combined])
                     for metric in combined[0] if metric != "sample"},
    }


if __name__ == "__main__":
    print(json.dumps(summarize(Path(sys.argv[1])), indent=2))
