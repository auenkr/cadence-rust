"""Replay one pending History execution generation with SQLite's writer lock held."""

from contextlib import closing
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile
import time

SCHEMA = Path("go/schema/sqlite/cadence/schema.sql")
DOMAIN = bytes.fromhex("14" * 16)
RUN = bytes.fromhex("25" * 16)
OTHER_RUN = bytes.fromhex("36" * 16)
BRANCH = bytes.fromhex("47" * 16)
PAYLOAD = bytes(range(256)) * 4
KEY = "shard_id=? AND domain_id=? AND workflow_id=? AND run_id=?"
READ = f"SELECT next_event_id FROM executions WHERE {KEY}"
WRITE = f"UPDATE executions SET next_event_id=?, last_write_version=?, data=?, data_encoding=? WHERE {KEY}"
GUARDED = WRITE + " AND typeof(next_event_id)='integer' AND next_event_id=?"
STARTS = 128


def open_fixture(path):
    db = sqlite3.connect(path, isolation_level=None)
    assert db.execute("PRAGMA journal_mode=WAL").fetchone() == ("wal",)
    db.execute("PRAGMA synchronous=FULL")
    assert db.execute("PRAGMA synchronous").fetchone() == (2,)
    db.executescript(SCHEMA.read_text())
    db.execute("INSERT INTO shards VALUES (1, 7, X'01', 'thriftrw')")
    db.executemany(
        "INSERT INTO current_executions VALUES (1, ?, ?, ?, 'create', 1, 0, 0, 0)",
        [(DOMAIN, str(i), RUN) for i in range(STARTS)],
    )
    db.executemany(
        "INSERT INTO executions VALUES (1, ?, ?, ?, 1, 0, X'01', 'thriftrw')",
        [(DOMAIN, str(i), RUN) for i in range(STARTS)],
    )
    return db


def lock_condition(db, key, expected):
    row = db.execute(READ, key).fetchone()
    if row is None:
        raise ValueError("missing execution")
    found = row[0]
    if type(found) is not int:
        raise ValueError("invalid generation column")
    if found != expected:
        raise ValueError(f"stale generation {found}")


def mutation(db, guarded, ordinal, workflow, expected, *, shard_range=7, data=PAYLOAD, run=RUN):
    # The caller owns the event append outcome independently of this mutation.
    db.execute(
        "INSERT INTO history_node VALUES (1, ?, ?, ?, ?, ?, 'thriftrw')",
        (RUN, BRANCH, ordinal, -ordinal, PAYLOAD),
    )
    key = (1, DOMAIN, str(workflow), run)
    db.execute("BEGIN IMMEDIATE")
    try:
        if db.execute("SELECT range_id FROM shards WHERE shard_id=1").fetchone() != (shard_range,):
            raise ValueError("stale shard range")
        current = db.execute(
            "SELECT run_id FROM current_executions WHERE shard_id=? AND domain_id=? AND workflow_id=?", key[:3]
        ).fetchone()
        if current != (run,):
            raise ValueError("stale current run")
        db.execute(
            "UPDATE current_executions SET last_write_version=1 WHERE shard_id=? AND domain_id=? AND workflow_id=?",
            key[:3],
        )
        # Keep condition error precedence if mutation preparation failed.
        if not guarded or data is None:
            lock_condition(db, key, expected)
        if data is None:
            raise ValueError("encoding failed")
        values = (expected + 1, 1, data, "thriftrw", *key)
        affected = db.execute(GUARDED, (*values, expected)).rowcount if guarded else db.execute(WRITE, values).rowcount
        if affected != 1:
            if guarded and affected == 0:
                lock_condition(db, key, expected)
            raise ValueError(f"execution write affected {affected}")
        db.execute("INSERT INTO transfer_tasks VALUES (1, ?, ?, 'thriftrw')", (ordinal, data))
        db.execute("COMMIT")
    except BaseException:
        db.execute("ROLLBACK")
        raise


def digest(path):
    digest = hashlib.sha256()
    with closing(sqlite3.connect(path)) as db:
        for table in ("history_node", "executions", "current_executions", "transfer_tasks"):
            for row in db.execute(f"SELECT * FROM {table} ORDER BY rowid"):
                digest.update(repr(row).encode())
    return digest.hexdigest()


def qualify(path, guarded):
    with closing(open_fixture(path)) as db:
        failures = (
            (99, 1, {"shard_range": 6}, "stale shard range"),
            (99, 1, {"run": OTHER_RUN}, "stale current run"),
            (99, 1, {"data": None}, "stale generation 1"),
            (1, 1, {"data": None}, "encoding failed"),
        )
        for ordinal, (expected, workflow, kwargs, reason) in enumerate(failures, 1):
            try:
                mutation(db, guarded, ordinal, workflow, expected, **kwargs)
            except ValueError as err:
                assert str(err) == reason, (ordinal, str(err), reason)
            else:
                raise AssertionError(f"{reason}: update succeeded")
        assert db.execute("SELECT last_write_version FROM current_executions WHERE workflow_id='1'").fetchone() == (0,)
        db.execute("DELETE FROM executions WHERE workflow_id='0'")
        try:
            mutation(db, guarded, 5, 0, 1)
        except ValueError as err:
            assert str(err) == "missing execution", err
        else:
            raise AssertionError("missing execution: update succeeded")
        mutation(db, guarded, 6, 1, 1)
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("SELECT COUNT(*) FROM history_node").fetchone() == (6,)
        assert db.execute("SELECT task_id FROM transfer_tasks").fetchall() == [(6,)]
        assert db.execute("SELECT next_event_id,data FROM executions WHERE workflow_id='1'").fetchone() == (2, PAYLOAD)
    return digest(path)


def measure(path, guarded, count=5000):
    with closing(open_fixture(path)) as db:
        for i in range(STARTS):
            mutation(db, guarded, i + 1, i, 1)
        start = time.monotonic_ns()
        cpu = time.process_time_ns()
        for i in range(count):
            mutation(db, guarded, i + STARTS + 1, i % STARTS, 2 + i // STARTS)
        cpu_ms = (time.process_time_ns() - cpu) / count / 1e6
        elapsed = (time.monotonic_ns() - start) / 1e9
    return {"mutations": count, "cpu_ms_per_mutation": cpu_ms, "mutations_per_second": count / elapsed,
            "reopened_rows_sha256": digest(path)}


def main():
    with tempfile.TemporaryDirectory(prefix="history-condition-") as tmp:
        root = Path(tmp)
        control = qualify(root / "fault-control.db", False)
        guarded = qualify(root / "fault-guarded.db", True)
        assert control == guarded
        cells = []
        for pair in range(2):
            for arm in (("control", "guarded") if pair == 0 else ("guarded", "control")):
                rows = measure(root / f"{pair}-{arm}.db", arm == "guarded")
                cells.append({"pair": pair + 1, "arm": arm, **rows})
        assert len({row["reopened_rows_sha256"] for row in cells}) == 1
        print(json.dumps({"sqlite": sqlite3.sqlite_version, "fault_rows_sha256": control, "cells": cells}, indent=2))


if __name__ == "__main__":
    main()
