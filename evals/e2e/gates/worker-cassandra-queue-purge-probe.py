"""Replay the Worker queue purge audit directly against disposable Cassandra."""

import json
import re
import sys
from collections.abc import Mapping
from contextlib import ExitStack
from datetime import datetime
from pathlib import Path

import cassandra
from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster
from cassandra.policies import FallthroughRetryPolicy
from cassandra.query import SimpleStatement, dict_factory


OUTBOUND = 1
DLQ = -1
CREATED = datetime(2026, 1, 1)
ENQUEUE = (
    "INSERT INTO queue (queue_type, message_id, message_payload, created_time) "
    "VALUES (%s, %s, %s, %s) IF NOT EXISTS"
)
ACKS = "SELECT cluster_ack_level, version FROM queue_metadata WHERE queue_type = %s"
LAST = "SELECT message_id FROM queue WHERE queue_type = %s ORDER BY message_id DESC LIMIT 1"
READ = "SELECT message_id, message_payload FROM queue WHERE queue_type = %s AND message_id > %s LIMIT %s"
DELETE = "DELETE FROM queue WHERE queue_type = %s AND message_id < %s"


def json_value(value):
    if isinstance(value, (bytes, bytearray, memoryview)):
        return "0x" + value.hex()
    if isinstance(value, Mapping):
        return dict(value)
    if isinstance(value, datetime):
        return value.isoformat()
    raise TypeError(f"Unexpected CQL value: {type(value)}")


def log(**fields):
    print(json.dumps(fields, default=json_value), flush=True)


def query(session, actor, cql, args=None):
    log(actor=actor, keyspace=session.keyspace, cql=cql, args=args)
    statement = SimpleStatement(
        cql,
        consistency_level=ConsistencyLevel.LOCAL_QUORUM,
        serial_consistency_level=ConsistencyLevel.SERIAL if " IF " in cql else None,
    )
    rows = list(session.execute(statement, args, timeout=15))
    log(actor=actor, rows=rows)
    return rows


def applied(rows):
    assert len(rows) == 1 and isinstance(rows[0].get("[applied]"), bool), rows
    return rows[0]["[applied]"]


def enqueue(session, actor, queue_type, message_id, payload):
    return applied(query(session, actor, ENQUEUE, (queue_type, message_id, payload, CREATED)))


def allocate(session, actor):
    metadata, = query(session, actor, ACKS, (OUTBOUND,))
    last, = query(session, actor, LAST, (OUTBOUND,))
    next_id = max(last["message_id"], *metadata["cluster_ack_level"].values()) + 1
    log(actor=actor, allocated_id=next_id)
    return next_id


def read(session, actor, queue_type, cursor):
    rows = query(session, actor, READ, (queue_type, cursor, 100))
    return [(row["message_id"], row["message_payload"]) for row in rows]


def create_fixture(session, keyspace, schema):
    query(
        session, "setup",
        f"CREATE KEYSPACE {keyspace} WITH replication = "
        "{'class': 'SimpleStrategy', 'replication_factor': 1}",
    )
    session.set_keyspace(keyspace)
    for table in ("queue", "queue_metadata"):
        ddl = re.search(rf"^CREATE TABLE {table} \([\s\S]+?;", schema, re.MULTILINE)
        assert ddl is not None, table
        query(session, "setup", ddl.group())
    assert applied(query(
        session, "setup",
        "INSERT INTO queue_metadata (queue_type, cluster_ack_level, version, created_time) "
        "VALUES (%s, %s, %s, %s) IF NOT EXISTS",
        (OUTBOUND, {"consumer": 10}, 0, CREATED),
    ))
    assert enqueue(session, "setup", OUTBOUND, 10, b"initial-10")


def replay(a, b, reader, keyspace, schema, purge):
    create_fixture(b, keyspace, schema)
    a.set_keyspace(keyspace)
    reader.set_keyspace(keyspace)

    dlq_rows = [(10, b"dlq-10"), (11, b"dlq-11"), (12, b"dlq-12")]
    for message_id, payload in dlq_rows:
        assert enqueue(b, "setup", DLQ, message_id, payload)

    pending = allocate(a, "writer A")
    assert pending == 11
    # Writer A issues no further CQL until B's inserts, the ack, and the optional purge finish.
    b_rows = [(11, b"writer-b-11"), (12, b"writer-b-12")]
    for message_id, payload in b_rows:
        assert allocate(b, "writer B") == message_id
        assert enqueue(b, "writer B", OUTBOUND, message_id, payload)
    assert read(reader, "consumer", OUTBOUND, 10) == b_rows
    assert applied(query(
        reader, "consumer",
        "UPDATE queue_metadata SET cluster_ack_level = %s, version = %s, last_updated_time = %s "
        "WHERE queue_type = %s IF version = %s",
        ({"consumer": 12}, 1, CREATED, OUTBOUND, 0),
    ))

    # Keep an unacknowledged row above the boundary to check both deletion and cursor scope.
    assert allocate(b, "writer B") == 13
    assert enqueue(b, "writer B", OUTBOUND, 13, b"writer-b-13")
    higher = [(13, b"writer-b-13")]
    metadata = [{"cluster_ack_level": {"consumer": 12}, "version": 1}]
    observed_acks = query(reader, "purger", ACKS, (OUTBOUND,))
    assert observed_acks == metadata
    boundary = min(observed_acks[0]["cluster_ack_level"].values())
    before_resume = [(10, b"initial-10")] + b_rows + higher
    if purge:
        query(reader, "purger", DELETE, (OUTBOUND, boundary))
        before_resume = b_rows[1:] + higher
    assert read(reader, "observer before resume", OUTBOUND, -1) == before_resume
    assert read(reader, "observer before resume", DLQ, -1) == dlq_rows
    assert query(reader, "observer before resume", ACKS, (OUTBOUND,)) == metadata

    accepted = enqueue(a, "writer A resumes", OUTBOUND, pending, b"writer-a-11")
    outbound = read(reader, "observer after resume", OUTBOUND, -1)
    assert read(reader, "consumer after resume", OUTBOUND, boundary) == higher
    assert read(reader, "observer after resume", DLQ, -1) == dlq_rows
    assert query(reader, "observer after resume", ACKS, (OUTBOUND,)) == metadata

    if not purge:
        assert not accepted and outbound == before_resume
        return "LIVE_ROW_CONTROL_REJECTED"
    if not accepted:
        assert outbound == before_resume
        return "STALE_INSERT_REJECTED_IN_THIS_SEQUENCE"
    if outbound == before_resume:
        return "STALE_INSERT_ACCEPTED_BUT_ROW_INVISIBLE_AFTER_PURGE"
    assert outbound == [(11, b"writer-a-11")] + before_resume, outbound
    return "PAUSED_WRITER_RACE_REPRODUCED: stale row visible in storage, missed by consumer"


def main(schema_path, evidence_dir):
    log(driver=cassandra.__version__, protocol_version=4, consistency="LOCAL_QUORUM",
        serial_consistency="SERIAL", timestamp_source="Cassandra", retries="disabled")
    schema = schema_path.read_text()
    with ExitStack() as stack:
        sessions = []
        for _ in range(3):
            cluster = Cluster(
                ["127.0.0.1"], protocol_version=4,
                default_retry_policy=FallthroughRetryPolicy(),
            )
            stack.callback(cluster.shutdown)
            session = cluster.connect()
            session.row_factory = dict_factory
            session.use_client_timestamp = False
            sessions.append(session)
        a, b, reader = sessions
        version, = query(reader, "setup", "SELECT release_version FROM system.local")
        assert version["release_version"] == "4.1.7", version
        control = replay(a, b, reader, "worker_purge_control", schema, purge=False)
        outcome = replay(a, b, reader, "worker_purge_replay", schema, purge=True)

    verdict = f"CQL control: {control}\nCQL purge outcome: {outcome}\n"
    (evidence_dir / "verdict.txt").write_text(verdict)
    print(verdict, end="")


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]))
