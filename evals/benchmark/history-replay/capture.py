#!/usr/bin/env python3
"""Collect physical history batches and closed execution state for two fixed SDK echoes."""
from base64 import b64encode
from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
from uuid import UUID

PIN = "b1a99c65a7d29914e82874ee1e85133b7677628b"
ROOT = Path(__file__).resolve().parents[3]


def collect(cell):
    samples = json.loads((cell.out / "sdk-samples.json").read_text())
    assert len(samples) == 256
    cases = {}
    with closing(sqlite3.connect((cell.data / "cadence.db").as_uri() + "?mode=ro", uri=True)) as db:
        for sample in samples:
            workflow = sample["workflow_id"]
            run = UUID(sample["run_id"]).bytes
            nodes = db.execute(
                "SELECT node_id, data_encoding, data FROM history_node WHERE tree_id = ? ORDER BY node_id",
                (run,),
            ).fetchall()
            route = {6: "local", 7: "matching"}.get(len(nodes))
            if route is None or route in cases:
                continue
            shard, domain, next_id, version, encoding, data = db.execute(
                "SELECT shard_id, domain_id, next_event_id, last_write_version, data_encoding, data "
                "FROM executions WHERE workflow_id = ? AND run_id = ?", (workflow, run),
            ).fetchone()
            state, close = db.execute(
                "SELECT state, close_status FROM current_executions WHERE shard_id = ? AND "
                "domain_id = ? AND workflow_id = ? AND run_id = ?", (shard, domain, workflow, run),
            ).fetchone()
            activities, = db.execute(
                "SELECT count(*) FROM activity_info_maps WHERE shard_id = ? AND "
                "domain_id = ? AND workflow_id = ? AND run_id = ?", (shard, domain, workflow, run),
            ).fetchone()
            path = cell.out / f"{route}-sdk-history.json"
            cell.run(cell.cli_args("workflow", "show", "--wid", workflow, "--rid", sample["run_id"],
                                   "--output_filename", str(path)), route, timeout=30)
            history = json.loads(path.read_text())
            cases[route] = {
                "workflow_id": workflow, "run_id": sample["run_id"],
                "next_event_id": next_id, "last_write_version": version, "state": state,
                "close_status": close, "pending_activities": activities,
                "execution_blob": {"encoding": encoding, "data": b64encode(data).decode("ascii")},
                "nodes": [{"id": node, "encoding": enc, "data": b64encode(blob).decode("ascii")}
                          for node, enc, blob in nodes],
                "sdk_history": history["events"] if isinstance(history, dict) else history,
            }
            if len(cases) == 2:
                break
    if set(cases) != {"local", "matching"}:
        raise RuntimeError(f"SDK histories did not cover both activity routes: {list(cases)}")
    return cases


def main(bundle, out):
    source = subprocess.check_output(
        ["git", "show", f"{PIN}:evals/benchmark/sqlite-media/run.py"], cwd=ROOT, text=True)
    media = {"__file__": str(__file__), "__name__": "sqlite_media"}
    exec(compile(source, f"{PIN}:sqlite-media/run.py", "exec"), media)
    cpus = sorted(os.sched_getaffinity(0))
    if len(cpus) < 4:
        raise RuntimeError(f"need two server and two SDK CPUs: {cpus}")
    os.sched_setaffinity(0, cpus[2:4])
    capture = out / "capture"
    capture.mkdir()
    with tempfile.TemporaryDirectory(dir=os.environ["RUNNER_TEMP"]) as work:
        cell = media["Cell"](capture, Path(work), bundle, cpus[:2], cpus[2:4], None)
        try:
            cell.setup()
            identities, groups = cell.launch("initial")
            cell.register()
            databases = cell.databases("initial")
            media["benchmark"](cell, "echo", identities, groups, False, 256, 128)
            cases = collect(cell)
            cell.recovery(identities, databases, 1)
            if collect(cell) != cases:
                raise RuntimeError("captured rows changed across process restart")
            (out / "captured.json").write_text(json.dumps(cases, indent=2) + "\n")
        finally:
            cell.close()


if __name__ == "__main__":
    main(*map(Path, sys.argv[1:]))
