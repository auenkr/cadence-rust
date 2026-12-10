"""Hosted replay of the SQLite transaction boundaries, using the Go schema."""
import concurrent.futures
import ctypes
import json
import os
from pathlib import Path
import queue
import signal
import sqlite3
import subprocess
import sys
import threading
import time

SCHEMA = Path(sys.argv[1]).read_text()
ROOT = Path(sys.argv[2])
OBSERVER = ctypes.CDLL(None)
for name in ("replay_wal_syncs", "replay_faults"):
    getattr(OBSERVER, name).restype = ctypes.c_uint64
MARKER = b"sqlite-replay-fail-this-distinct-workflow-only"
DOMAIN = bytes(16)
HISTORY = b"h" * 640
STATE = b"s" * 1200
TASK = b"t" * 256


def emit(**row):
    print(json.dumps(row), flush=True)


def connect(path):
    db = sqlite3.connect(path, timeout=60, isolation_level=None, cached_statements=256)
    assert db.execute("PRAGMA journal_mode=WAL").fetchone() == ("wal",)
    assert db.execute("PRAGMA synchronous").fetchone() == (2,)
    assert db.execute("PRAGMA wal_autocheckpoint").fetchone() == (1000,)
    assert db.execute("PRAGMA foreign_keys").fetchone() == (1,)
    return db


def create(path):
    db = connect(path)
    db.executescript(SCHEMA)
    db.executemany("INSERT INTO shards VALUES (?,7,X'01','thriftrw')", [(i,) for i in range(4)])
    return db


def rollback(db):
    if db.in_transaction:
        db.execute("ROLLBACK")


def append(db, workflow, step, payload=HISTORY):
    key = workflow % 4, workflow.to_bytes(16, "little"), workflow.to_bytes(16, "little")
    db.execute("INSERT INTO history_node VALUES (?,?,?,?,?,?,'thriftrw')",
               (*key, step, -step, payload))
    if step == 1:
        db.execute("INSERT INTO history_tree VALUES (?,?,?,?,'thriftrw')", (*key, STATE[:160]))


class Condition(Exception):
    pass


def mutate(db, workflow, step, expected_range=7):
    shard = workflow % 4
    run = workflow.to_bytes(16, "little")
    current = (shard, DOMAIN, str(workflow))
    found, = db.execute("SELECT range_id FROM shards WHERE shard_id=?", (shard,)).fetchone()
    if found != expected_range:
        raise Condition("fence")
    if step == 1:
        db.execute("INSERT INTO current_executions VALUES (?,?,?,?,?,1,0,1,1)",
                   (*current, run, str(workflow)))
        db.execute("INSERT INTO executions VALUES (?,?,?,?,?,1,?,'thriftrw')",
                   (*current, run, step + 1, STATE))
    else:
        assert db.execute(
            "SELECT run_id FROM current_executions WHERE shard_id=? AND domain_id=? AND workflow_id=?",
            current,
        ).fetchone() == (run,)
        db.execute("UPDATE current_executions SET last_write_version=1 "
                   "WHERE shard_id=? AND domain_id=? AND workflow_id=?", current)
        condition = db.execute(
            "SELECT next_event_id FROM executions WHERE shard_id=? AND domain_id=? "
            "AND workflow_id=? AND run_id=?", (*current, run),
        ).fetchone()
        if condition != (step,):
            raise Condition("next event")
        db.execute("UPDATE executions SET next_event_id=?,data=? WHERE shard_id=? AND domain_id=? "
                   "AND workflow_id=? AND run_id=?", (step + 1, STATE, *current, run))
    db.execute("INSERT INTO transfer_tasks VALUES (?,?,?,'thriftrw')", (shard, workflow * 8 + step, TASK))
    if step in (1, 3):
        db.execute("INSERT INTO timer_tasks VALUES (?,'2026-12-10 00:00:00',?,?,'thriftrw')",
                   (shard, workflow * 8 + step, TASK))


def outcome(error):
    return getattr(error, "sqlite_errorname", str(error))


def transact(db, requests, grouped, before_commit=lambda: None, after_commit=lambda: None):
    """Each entry is (can_use_stock_autocommit, body). Caller receives the returned outcomes."""
    if not grouped and requests[0][0]:
        assert len(requests) == 1
        try:
            requests[0][1](db)
        except sqlite3.Error as exc:
            rollback(db)
            return [outcome(exc)]
        return ["ok"]

    db.execute("BEGIN IMMEDIATE")
    outcomes = []
    for _, body in requests:
        if grouped:
            db.execute("SAVEPOINT operation")
        try:
            body(db)
        except (sqlite3.Error, Condition) as exc:
            if not grouped:
                rollback(db)
                return [outcome(exc)]
            if not db.in_transaction:
                # SQLite can abandon the outer transaction on an I/O/storage error.
                return [outcome(exc) if item == "ok" else item for item in outcomes] + [
                    outcome(exc)
                ] + ["unattempted"] * (len(requests) - len(outcomes) - 1)
            db.execute("ROLLBACK TO operation")
            outcomes.append(outcome(exc))
        else:
            outcomes.append("ok")
        if grouped:
            db.execute("RELEASE operation")
    try:
        before_commit()
        db.execute("COMMIT")
    except sqlite3.Error as exc:
        rollback(db)
        return [outcome(exc) if item == "ok" else item for item in outcomes]
    after_commit()
    return outcomes


def verify(path):
    db = connect(path)
    assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",)
    nodes = {int.from_bytes(tree, "little") for tree, in db.execute("SELECT tree_id FROM history_node")}
    executions = {int(workflow) for workflow, in db.execute("SELECT workflow_id FROM executions")}
    db.close()
    return nodes, executions


def faults():
    for grouped in (False, True):
        path = ROOT / f"conflict-{grouped}.db"
        db = create(path)
        assert transact(db, [(False, lambda conn: append(conn, 1, 1))], grouped) == ["ok"]
        # Second new branch inserts a node, then fails the metadata INSERT on the existing branch.
        requests = [(False, lambda conn: append(conn, 2, 1)),
                    (False, lambda conn: (
                        conn.execute("INSERT INTO history_node VALUES (1,?,?,2,-2,?,'thriftrw')",
                                     ((1).to_bytes(16, "little"), (1).to_bytes(16, "little"), HISTORY)),
                        conn.execute("INSERT INTO history_tree SELECT * FROM history_tree WHERE shard_id=1"),
                    )),
                    (False, lambda conn: append(conn, 3, 1))]
        if grouped:
            statuses = transact(db, requests, True)
        else:
            statuses = [transact(db, [req], False)[0] for req in requests]
        assert statuses == ["ok", "SQLITE_CONSTRAINT_PRIMARYKEY", "ok"], statuses
        assert db.execute("SELECT count(*) FROM history_node WHERE node_id=2").fetchone() == (0,)
        db.execute("UPDATE shards SET range_id=8 WHERE shard_id=2")
        requests = [(False, lambda conn: mutate(conn, 2, 1)), (False, lambda conn: mutate(conn, 3, 1))]
        statuses = transact(db, requests, True) if grouped else [
            transact(db, [req], False)[0] for req in requests]
        assert statuses == ["fence", "ok"], statuses
        db.close()
        nodes, executions = verify(path)
        assert (nodes, executions) == ({1, 2, 3}, {3})
        emit(case="conflict_and_fence", grouped=grouped, nodes=sorted(nodes), executions=sorted(executions))

        for kind, expected in (("write", "SQLITE_IOERR_WRITE"), ("sync", "SQLITE_IOERR_FSYNC")):
            path = ROOT / f"{kind}-fault-{grouped}.db"
            db = create(path)
            for workflow in (1, 2, 3):
                assert transact(db, [(False, lambda conn: append(conn, workflow, 1))], False) == ["ok"]
            a = (True, lambda conn: append(conn, 2, 2))
            b = (True, lambda conn: append(conn, 3, 2, MARKER if kind == "write" else HISTORY))
            if not grouped:
                first = transact(db, [a], False)
            OBSERVER.replay_configure(0, int(kind == "write"), int(kind == "sync"))
            statuses = transact(db, [a, b], True) if grouped else first + transact(db, [b], False)
            count = OBSERVER.replay_faults()
            OBSERVER.replay_configure(0, 0, 0)
            assert count == 1 and statuses == [expected if grouped else "ok", expected], (count, statuses)
            db.close()
            db = connect(path)
            assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",)
            assert db.execute("SELECT count(*) FROM history_node WHERE node_id=1").fetchone() == (3,)
            nodes = {int.from_bytes(tree, "little") for tree, in db.execute(
                "SELECT tree_id FROM history_node WHERE node_id=2")}
            db.close()
            if kind == "write":
                assert nodes == (set() if grouped else {2}), nodes
            elif grouped:
                assert nodes in (set(), {2, 3}), nodes
            else:
                assert nodes in ({2}, {2, 3}), nodes
            emit(case=kind + "_fault", grouped=grouped, statuses=statuses, retained=sorted(nodes))


def crash_child(path, checkpoint):
    db = create(path)
    assert transact(db, [(False, lambda conn: append(conn, 1, 1))], False) == ["ok"]
    emit(point="acknowledged", workflow=1)
    assert (Path(str(path) + "-wal")).stat().st_size > 0

    def stop():
        emit(point=checkpoint)
        os.kill(os.getpid(), signal.SIGSTOP)

    requests = [(False, lambda conn: append(conn, 2, 1)), (False, lambda conn: append(conn, 3, 1))]
    transact(db, requests, True, **{checkpoint: stop})
    raise AssertionError("process must be killed before delivering replies")


def crashes():
    for checkpoint, want in (("before_commit", {1}), ("after_commit", {1, 2, 3})):
        path = ROOT / f"{checkpoint}.db"
        with subprocess.Popen([sys.executable, __file__, *sys.argv[1:3], "child", str(path), checkpoint],
                              stdout=subprocess.PIPE, text=True) as process:
            try:
                ack = json.loads(process.stdout.readline())
                stopped = json.loads(process.stdout.readline())
                assert ack == {"point": "acknowledged", "workflow": 1} and stopped == {"point": checkpoint}
                assert os.waitid(os.P_PID, process.pid, os.WSTOPPED).si_status == signal.SIGSTOP
                wal = Path(str(path) + "-wal")
                assert wal.stat().st_size > 0
            finally:
                process.kill()
            assert process.wait(timeout=10) == -signal.SIGKILL
        assert verify(path) == (want, set())
        emit(case="sigkill", point=checkpoint, acknowledged=[1], retained=sorted(want))


def replay(tag, limit, clients, count_syncs):
    total = 384
    path = ROOT / f"{tag}.db"
    create(path).close()
    inbox = queue.Queue(maxsize=32)
    latency = []
    batch_sizes = []
    shard_gates = [threading.Lock() for _ in range(4)]
    started = threading.Event()

    def writer():
        db = connect(path)
        OBSERVER.replay_configure(count_syncs, 0, 0)
        started.set()
        while True:
            first = inbox.get()
            if first is None:
                break
            batch = [first]
            while len(batch) < limit:
                try:
                    batch.append(inbox.get_nowait())
                except queue.Empty:
                    break
            batch_sizes.append(len(batch))
            try:
                statuses = transact(db, [entry[0] for entry in batch], limit > 1)
                for entry, status in zip(batch, statuses, strict=True):
                    entry[1].set_result(status)
            except Exception as exc:
                for _, reply in batch:
                    if not reply.done():
                        reply.set_exception(exc)
        syncs = OBSERVER.replay_wal_syncs()
        OBSERVER.replay_configure(0, 0, 0)
        db.close()
        return syncs

    def request(auto, func):
        reply = concurrent.futures.Future()
        inbox.put(((auto, func), reply))
        result = reply.result(timeout=30)
        assert result == "ok", result

    def producer(id_):
        for workflow in range(id_, total, clients):
            start = time.perf_counter()
            for step in range(1, 7):
                request(step != 1, lambda conn: append(conn, workflow, step))
                with shard_gates[workflow % 4]:
                    request(False, lambda conn: mutate(conn, workflow, step))
            latency.append(time.perf_counter() - start)

    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as writer_pool:
        completed_writer = writer_pool.submit(writer)
        try:
            assert started.wait(timeout=10), completed_writer.exception(timeout=10)
            start, cpu = time.perf_counter(), time.process_time()
            with concurrent.futures.ThreadPoolExecutor(max_workers=clients) as producers:
                list(producers.map(producer, range(clients)))
            elapsed, cpu = time.perf_counter() - start, time.process_time() - cpu
        finally:
            inbox.put(None)
        syncs = completed_writer.result(timeout=10)
    nodes, executions = verify(path)
    assert nodes == executions == set(range(total))
    assert len(latency) == total and sum(batch_sizes) == total * 12
    db = connect(path)
    for table, expected in (("history_node", total * 6), ("history_tree", total),
                            ("transfer_tasks", total * 6), ("timer_tasks", total * 2)):
        assert db.execute("SELECT count(*) FROM " + table).fetchone() == (expected,)
    db.close()
    emit(case="replay", tag=tag, clients=clients, batch_limit=limit, batches=len(batch_sizes),
         max_batch=max(batch_sizes), completions=total, workflow_per_s=total / elapsed,
         cpu_ms_per_workflow=1000 * cpu / total, p99_ms=1000 * sorted(latency)[int(total * .99)],
         history_wal_sync_per_workflow=syncs / total if count_syncs else None)


if len(sys.argv) > 3:
    crash_child(Path(sys.argv[4]), sys.argv[5])
else:
    db = connect(ROOT / "metadata.db")
    emit(case="environment", sqlite=db.execute("SELECT sqlite_source_id()").fetchone()[0],
         cpus=sorted(os.sched_getaffinity(0)), options=[row[0] for row in db.execute("PRAGMA compile_options")])
    db.close()
    faults()
    crashes()
    for index, limit in enumerate((1, 8, 32, 32, 8, 1)):
        replay(f"c32-{index}", limit, 32, False)
    for clients in (1, 32):
        for limit in (1, 8, 32):
            replay(f"count-c{clients}-b{limit}", limit, clients, True)
