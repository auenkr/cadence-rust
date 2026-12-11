"""Audit the original SDK's measured run IDs against committed SQLite history."""
from collections import Counter
from contextlib import closing
from io import BytesIO
import json
from pathlib import Path
import sqlite3
import struct
import sys
import uuid


def unpack(reader, fmt):
    layout = struct.Struct(">" + fmt)
    return layout.unpack(reader.read(layout.size))


def skip(reader, kind):
    sizes = {2: 1, 3: 1, 4: 8, 6: 2, 8: 4, 10: 8}
    if kind in sizes:
        reader.seek(sizes[kind], 1)
    elif kind == 11:
        length, = unpack(reader, "i")
        reader.seek(length, 1)
    elif kind == 12:
        for field_kind, _ in fields(reader):
            skip(reader, field_kind)
    elif kind == 13:
        key_kind, value_kind, length = unpack(reader, "BBi")
        for _ in range(length):
            skip(reader, key_kind)
            skip(reader, value_kind)
    elif kind in (14, 15):
        item_kind, length = unpack(reader, "Bi")
        for _ in range(length):
            skip(reader, item_kind)
    else:
        raise ValueError(f"unexpected Thrift field type {kind}")


def fields(reader):
    while True:
        kind, = unpack(reader, "B")
        if kind == 0:
            return
        number, = unpack(reader, "h")
        yield kind, number


def events(blob):
    reader = BytesIO(blob)
    version, batch_kind, batch_field, event_kind, length = unpack(reader, "BBhBi")
    assert (version, batch_kind, batch_field, event_kind) == (0x59, 15, 10, 12)
    for _ in range(length):
        event_id = event_type = None
        for kind, number in fields(reader):
            if (kind, number) == (10, 10):
                event_id, = unpack(reader, "q")
            elif (kind, number) == (8, 30):
                event_type, = unpack(reader, "i")
            else:
                skip(reader, kind)
        assert event_id is not None and event_type is not None
        yield event_id, event_type
    assert reader.read() == b"\0"


def audit(database, sample_path, output_path):
    samples = json.loads(sample_path.read_text())
    runs = {uuid.UUID(row["run_id"]).bytes: row["workflow_id"] for row in samples}
    assert len(runs) == len(samples)
    classes = Counter()
    shapes = Counter()
    event_counts = Counter()
    with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as db:
        executions = {
            (run, workflow): (shard, next_id)
            for run, workflow, shard, next_id in db.execute(
                """SELECT run_id, workflow_id, shard_id, next_event_id FROM executions
                   JOIN current_executions USING(shard_id, domain_id, workflow_id, run_id)
                   WHERE close_status=1"""
            )
        }
        for run, workflow in runs.items():
            shard, next_id = executions[run, workflow]
            statements = db.execute(
                """SELECT node_id, branch_id, data, data_encoding FROM history_node
                   WHERE shard_id=? AND tree_id=? ORDER BY node_id""",
                (shard, run),
            )
            expected = 1
            run_types = []
            branches = set()
            for node, branch, blob, encoding in statements:
                assert node == expected and encoding == "thriftrw", (node, expected, encoding)
                branches.add(branch)
                batch = list(events(blob))
                ids, kinds = zip(*batch)
                assert list(ids) == list(range(node, node + len(batch)))
                expected += len(batch)
                run_types.extend(kinds)
                event_counts.update(kinds)
                for event, category in (
                    (0, "create"), (1, "terminal"), (6, "decision_completed"),
                    (11, "activity_completed"), (5, "decision_started"), (10, "activity_started"),
                ):
                    if event in kinds:
                        classes[category] += 1
                        break
                else:
                    classes["other"] += 1
                shapes[",".join(map(str, kinds))] += 1
            assert len(branches) == 1 and expected == next_id
            assert run_types[0] == 0 and run_types[-1] == 1
    output_path.write_text(json.dumps({
        "workflows": len(runs),
        "durable_append_classes": dict(classes),
        "durable_batch_event_types": dict(shapes),
        "durable_event_types": dict(event_counts),
    }, indent=2, sort_keys=True) + "\n")


if __name__ == "__main__":
    audit(*map(Path, sys.argv[1:]))
