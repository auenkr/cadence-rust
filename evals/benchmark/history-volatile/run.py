"""Paired live SDK diagnostic for History execution storage on one shard."""

from contextlib import ExitStack, contextmanager
import hashlib
import itertools
import json
import os
from pathlib import Path
import shutil
import socket
import sqlite3
import subprocess
import sys
import time


ROLE_PORTS = {"history": 7934, "matching": 7935, "frontend": 7933, "worker": 7939}
FLAG = "CADENCE_HISTORY_VOLATILE_EXECUTION_EVAL"
DOMAIN = "history-storage-evaluation"


def cpu_time(pid):
    stat = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return (int(stat[11]) + int(stat[12])) / os.sysconf("SC_CLK_TCK")


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def wait_for_marker(marker, process, timeout, phase, log):
    deadline = time.monotonic() + timeout
    while not marker.exists():
        if process.poll() is not None:
            raise RuntimeError(f"SDK exited before {phase}; see {log}")
        if time.monotonic() >= deadline:
            raise TimeoutError(f"SDK timed out before {phase}; see {log}")
        time.sleep(0.02)


@contextmanager
def launch(role, binary, work, cpus, mode):
    env = os.environ.copy()
    env.pop(FLAG, None)
    if mode == "memory" and role == "history":
        env[FLAG] = "1"
    log_path = work / f"{role}.log"
    with log_path.open("wb") as log:
        process = subprocess.Popen(
            ["taskset", "-c", cpus, str(binary), "--root", str(work), "--env",
             "development", "--zone", "sqlite", "start", "--services", role],
            cwd=work, env=env, stdout=log, stderr=subprocess.STDOUT,
        )
        try:
            for _ in range(160):
                if process.poll() is not None:
                    raise RuntimeError(f"{role} exited; see {log_path}")
                try:
                    with socket.create_connection(("127.0.0.1", ROLE_PORTS[role]), timeout=0.2):
                        break
                except OSError:
                    time.sleep(0.25)
            else:
                raise TimeoutError(f"{role} did not listen; see {log_path}")
            assert digest(Path(f"/proc/{process.pid}/exe")) == digest(binary)
            yield process.pid
        finally:
            if process.poll() is None:
                process.kill()
            process.wait(timeout=10)


def seed(root, work, tools):
    shutil.copytree(root / "go/config", work / "config")
    base = work / "config/development.yaml"
    config = base.read_text()
    assert config.count("numHistoryShards: 4") == 1
    base.write_text(config.replace("numHistoryShards: 4", "numHistoryShards: 1"))
    with (work / "schema.log").open("wb") as log:
        for name, schema in (("cadence.db", "cadence"), ("cadence_visibility.db", "visibility")):
            cli = [str(tools / "cadence-sql-tool"), "-pl", "sqlite", "--db", name]
            target = root / "go/schema/sqlite" / schema / "versioned"
            for args in (["setup", "-v", "0.0"], ["update-schema", "-d", str(target)]):
                subprocess.run(cli + args, cwd=work, stdout=log, stderr=log, check=True, timeout=30)


def run_cell(root, work, tools, binaries, mode, shape, server_cpus, sdk_cpus):
    work.mkdir()
    seed(root, work, tools)
    with ExitStack() as processes:
        pids = {
            role: processes.enter_context(launch(role, binary, work, server_cpus, mode))
            for role, binary in binaries.items()
        }
        with (work / "domain.log").open("wb") as log:
            cli = [str(tools / "cadence-cli"), "--address", "127.0.0.1:7833", "--transport", "grpc",
                   "--domain", DOMAIN, "domain"]
            for _ in range(15):
                for command in (["register", "--rd", "1"], ["describe"]):
                    registration = subprocess.run(cli + command, cwd=work, stdout=log,
                                                  stderr=log, timeout=10)
                    if registration.returncode == 0:
                        break
                if registration.returncode == 0:
                    break
                time.sleep(1)
            else:
                raise RuntimeError(f"domain registration failed; see {work}/domain.log")
        start = work / "measure-start"
        end = work / "measure-end"
        ready = work / "measure-ready"
        result = work / "sdk.json"
        sdk_log = work / "sdk.log"
        count = "1200" if shape == "echo" else "200"
        with sdk_log.open("wb") as log:
            client = subprocess.Popen(
                ["taskset", "-c", sdk_cpus, str(tools / "cadence-benchmark"),
                 "-endpoint", "127.0.0.1:7933", "-domain", DOMAIN, "-label", work.name,
                 "-shape", shape, "-concurrency", "128", "-requests", count, "-warmup", "80",
                 "-measurement-start-file", str(start), "-measurement-end-file", str(end),
                 "-collector-ready-file", str(ready),
                 "-output", str(result)],
                cwd=work, stdout=log, stderr=subprocess.STDOUT,
            )
            try:
                wait_for_marker(start, client, 90, "measurement start", sdk_log)
                before = {role: cpu_time(pid) for role, pid in pids.items()}
                ready.touch()
                wait_for_marker(end, client, 180, "measurement end", sdk_log)
                cpu = {role: cpu_time(pid) - before[role] for role, pid in pids.items()}
                if client.wait(timeout=120) != 0:
                    raise RuntimeError(f"SDK failed; see {sdk_log}")
            finally:
                if client.poll() is None:
                    client.kill()
                client.wait(timeout=10)
        output = json.loads(result.read_text())
        assert output["successful"] == int(count) and output["failed"] == 0 and not output["errors"]
        with sqlite3.connect(work / "cadence.db") as db:
            execution_rows = db.execute("SELECT count(*) FROM executions").fetchone()[0]
            history_nodes = db.execute("SELECT count(*) FROM history_node").fetchone()[0]
            assert db.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
        assert (execution_rows == 0) == (mode == "memory") and history_nodes >= int(count)
        history_log = (work / "history.log").read_text()
        assert ("History evaluation: volatile shard" in history_log) == (mode == "memory")
        return {
            "cell": work.name, "shape": shape, "mode": mode, "successful": output["successful"],
            "workflows_per_second": output["successful_workflows_per_second"],
            "latency_ms": output["latency_ms"],
            "server_cpu_ms_per_workflow": {role: seconds * 1000 / int(count) for role, seconds in cpu.items()},
            "execution_rows": execution_rows, "history_nodes": history_nodes,
            "live_binaries": {role: digest(Path(f"/proc/{pid}/exe")) for role, pid in pids.items()},
        }


def main():
    evidence, tools, peers, history = [Path(arg).resolve() for arg in sys.argv[1:]]
    root = Path.cwd()
    evidence.mkdir(exist_ok=True)
    cpus = sorted(os.sched_getaffinity(0))
    assert len(cpus) >= 4, "two stack CPUs and two separate SDK CPUs required"
    server_cpus = ",".join(map(str, cpus[:2]))
    sdk_cpus = ",".join(map(str, cpus[2:4]))
    binaries = {
        "history": history, "matching": peers / "cadence-server-real",
        "frontend": peers / "cadence-server-real", "worker": peers / "cadence-worker",
    }
    cells = []
    for shape, reverse in itertools.product(("echo", "activities"), (False, True)):
        order = ("memory", "sqlite") if reverse else ("sqlite", "memory")
        for mode in order:
            cell = run_cell(root, evidence / f"{shape}-{int(reverse)}-{mode}", tools,
                            binaries, mode, shape, server_cpus, sdk_cpus)
            cells.append(cell)
            print(json.dumps(cell), flush=True)
            (evidence / "summary.json").write_text(json.dumps({
                "server_cpus": server_cpus, "sdk_cpus": sdk_cpus, "cells": cells,
            }, indent=2) + "\n")


if __name__ == "__main__":
    main()
