"""Correlate ordinary visibility workflows in advanced canary run 47772980234."""

import csv
import json
import re
import sys
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path


SUFFIX = "/workflow.visibility"
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
SOURCE = re.compile(r"source\[(\{.*\})\]")
SHARD_HITS = re.compile(r"^\[cadence-visibility-dev\]\[(\d+)\].*?total_hits\[(\d+) hits\]")
QUERY_SKEW_NS = 300 * 10**9


def es_millis(timestamp):
    return (datetime.fromisoformat(timestamp.replace(",", ".")) - EPOCH) // timedelta(
        milliseconds=1
    )


def utc(millis):
    return (EPOCH + timedelta(milliseconds=millis)).isoformat(timespec="milliseconds")


def read_kafka(path):
    by_key = {}
    by_workflow = defaultdict(list)
    for line in path.read_text().splitlines():
        clock, partition, offset, workflow = line.split("\t")
        kind, timestamp = clock.split(":")
        assert kind == "CreateTime", clock
        key = (int(partition.split(":")[1]), int(offset.split(":")[1]))
        assert key[0] == 0 and key not in by_key
        by_key[key] = (workflow, int(timestamp))
        by_workflow[workflow].append(key)
    return by_key, by_workflow


def read_slowlogs(path):
    indexed = defaultdict(list)
    searches = defaultdict(lambda: defaultdict(list))
    with path.open() as lines:
        for line in lines:
            if SUFFIX not in line:
                continue
            record = json.loads(line)
            message = record["message"]
            timestamp = es_millis(record["timestamp"])
            source = SOURCE.search(message).group(1)
            payload = json.loads(source)
            if record["type"] == "index_indexing_slowlog":
                if payload["WorkflowID"].endswith(SUFFIX) and "CloseStatus" not in payload:
                    indexed[(payload["WorkflowID"], payload["RunID"])].append(
                        (timestamp, payload)
                    )
            elif record["type"] == "index_search_slowlog":
                query = payload["query"]["bool"]
                matches = {
                    field: spec["query"]
                    for clause in query.get("must", [])
                    for field, spec in clause.get("match", {}).items()
                }
                workflow = matches.get("WorkflowID", "")
                if workflow.endswith(SUFFIX) and any(
                    clause.get("exists", {}).get("field") == "CloseStatus"
                    for clause in query.get("must_not", [])
                ):
                    shard, hits = map(int, SHARD_HITS.match(message).groups())
                    searches[workflow][source].append((timestamp, shard, hits, matches["DomainID"]))
    return indexed, searches


def correlate(path, arm):
    kafka, workflow_records = read_kafka(path / "visibility-kafka-timings.txt")
    indexed, searches = read_slowlogs(path / "elasticsearch.log")
    closed = {
        (row["execution"]["workflowId"], row["execution"]["runId"]): row
        for row in json.loads((path / "closed.json").read_text())
        if row["type"]["name"] == "workflow.visibility"
    }
    assert len(closed) == 23
    assert {workflow for workflow, _ in closed} == set(searches)
    assert set(closed) <= set(indexed)
    assert {workflow for workflow, _ in indexed} == set(workflow_records)
    for (workflow, run), index_logs in sorted(indexed.items()):
        first_index_ms, document = min(index_logs, key=lambda item: item[0])
        start = document["StartTime"]
        key = tuple(map(int, document["KafkaKey"].split("-")))
        assert key == min(workflow_records[workflow])
        assert document["ExecutionStatus"] == 1
        kafka_workflow, publish_ms = kafka[key]
        assert kafka_workflow == workflow
        assert start <= publish_ms * 10**6 <= first_index_ms * 10**6
        identity = (arm, workflow, run, start, document["KafkaKey"], utc(publish_ms),
                    utc(first_index_ms))
        start_to_kafka = f"{(publish_ms * 10**6 - start) / 10**6:.3f}"
        kafka_to_index = first_index_ms - publish_ms
        row = closed.get((workflow, run))
        if row is None:
            assert workflow not in searches
            yield (*identity, "", "", "", "", "", start_to_kafka, kafka_to_index,
                   "", "", "", "", "unobserved")
            continue
        assert row["closeStatus"] == "COMPLETED" and row["startTime"] == start

        # Every completed workflow had a single ListOpen query across five shards.
        ((source, shard_logs),) = searches[workflow].items()
        assert sorted(shard for _, shard, _, _ in shard_logs) == list(range(5))
        assert {domain for _, _, _, domain in shard_logs} == {document["DomainID"]}
        ((hit_ms, hit_shard, hits, _),) = [entry for entry in shard_logs if entry[2]]
        assert hits == 1
        search_ms = min(entry[0] for entry in shard_logs)
        last_shard_ms = max(entry[0] for entry in shard_logs)
        bounds = json.loads(source)["query"]["bool"]["filter"][0]["range"]["StartTime"]
        assert int(bounds["from"]) <= start <= int(bounds["to"])
        query_construct_ns = int(bounds["from"]) + QUERY_SKEW_NS
        assert first_index_ms * 10**6 <= query_construct_ns
        assert query_construct_ns <= hit_ms * 10**6 <= row["closeTime"]

        yield (
            *identity, query_construct_ns, utc(search_ms), utc(hit_ms),
            hit_shard, utc(last_shard_ms), start_to_kafka, kafka_to_index,
            f"{(query_construct_ns - first_index_ms * 10**6) / 10**6:.3f}",
            hit_ms - first_index_ms, f"{(query_construct_ns - start) / 10**6:.3f}",
            f"{(hit_ms * 10**6 - start) / 10**6:.3f}", "completed",
        )


if __name__ == "__main__":
    root = Path(sys.argv[1])
    writer = csv.writer(sys.stdout, dialect="excel-tab", lineterminator="\n")
    writer.writerow((
        "arm", "workflow_id", "run_id", "start_ns", "first_open_kafka_key",
        "kafka_create_utc", "first_open_index_utc", "query_construct_ns",
        "first_shard_utc", "hit_shard_utc", "hit_shard", "last_shard_utc",
        "start_to_kafka_ms", "kafka_to_index_ms", "index_to_query_construct_ms",
        "index_to_hit_ms", "start_to_query_construct_ms", "start_to_hit_ms", "outcome",
    ))
    for arm in ("go", "rust"):
        writer.writerows(correlate(root / f"canary-advanced-{arm}", arm))
