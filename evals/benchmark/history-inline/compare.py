"""Pair the same durable Rust stack and Go SDK with just the History RPC mode changed."""

from collections import Counter
from contextlib import ExitStack, closing
import hashlib
import json
import os
from pathlib import Path
import shutil
import socket
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[3]
ROLES = {"history": "cadence-history", "matching": "cadence-server",
         "frontend": "cadence-server", "worker": "cadence-worker"}
DATABASES = {"cadence.db": "cadence", "cadence_visibility.db": "visibility"}
TICKS = os.sysconf("SC_CLK_TCK")
HANDOFF_MESSAGES = ("spawn on entry", "inline completed", "spawn on drop")


def digest(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")


def run(command, cwd=None):
    subprocess.run(command, cwd=cwd, check=True, timeout=60)


def wait_for(predicate, process, label, timeout=90):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"{label}: process exited {process.returncode}")
        if predicate():
            return
        time.sleep(.02)
    raise RuntimeError(f"{label}: timed out")


def listening(port):
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=.2):
            return True
    except OSError:
        return False


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=15)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def database_state(directory):
    stores = {}
    for name in DATABASES:
        path = directory / name
        with closing(sqlite3.connect(f"file:{path}?mode=ro", uri=True)) as db:
            journal = db.execute("PRAGMA journal_mode").fetchone()[0]
            schema = db.execute("SELECT curr_version FROM schema_version").fetchone()[0]
        if journal != "wal" or schema == "0.0":
            raise RuntimeError(f"{name}: {journal=} {schema=}")
        stores[name] = {"journal": journal, "schema": schema, "inode": path.stat().st_ino}
    return stores


def cpu_ticks(process):
    # The command name can include spaces and parentheses.
    fields = Path(f"/proc/{process.pid}/stat").read_text().rsplit(")", 1)[1].split()
    return int(fields[11]) + int(fields[12])


def verify_processes(processes, cpus, binaries, hashes):
    observations = {}
    for role, process in processes.items():
        executable = Path(f"/proc/{process.pid}/exe")
        observed = digest(executable)
        if observed != hashes[binaries / ROLES[role]] or os.sched_getaffinity(process.pid) != cpus:
            raise RuntimeError(f"{role}: unexpected executable or affinity")
        observations[role] = {"pid": process.pid, "sha256": observed, "cpus": sorted(cpus)}
    return observations


def sdk_cell(directory, logs, processes, tools, cpus, label, shape, diagnostic):
    start, end, ready = (directory / name for name in ("measurement-start", "measurement-end", "collector-ready"))
    result = directory / "result.json"
    requests, warmup, concurrency = (30, 5, 8) if diagnostic else (
        (2400, 150, 128) if shape == "echo" else (500, 40, 64))
    command = ["taskset", "-c", ",".join(map(str, sorted(cpus))), tools / "sdk-benchmark",
               "-label", label, "-shape", shape, "-requests", str(requests), "-warmup", str(warmup),
               "-concurrency", str(concurrency), "-output", result, "-measurement-start-file", start,
               "-measurement-end-file", end, "-collector-ready-file", ready]
    with (logs / "sdk.log").open("w") as log, ExitStack() as cleanup:
        sdk = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT,
                               env={**os.environ, "GOMAXPROCS": str(len(cpus))})
        cleanup.callback(stop, sdk)
        wait_for(start.exists, sdk, "SDK warmup", 120)
        before = {role: cpu_ticks(p) for role, p in {**processes, "sdk": sdk}.items()}
        ready.touch()
        wait_for(end.exists, sdk, "SDK measurement", 240)
        after = {role: cpu_ticks(p) for role, p in {**processes, "sdk": sdk}.items()}
        if sdk.wait(timeout=90):
            raise RuntimeError(f"{label}: SDK benchmark failed")
    measured = json.loads(result.read_text())
    if measured["successful"] != requests or measured["failed"] != 0:
        raise RuntimeError(f"{label}: SDK result mismatch")
    cpu = {role: (after[role] - before[role]) * 1000 / TICKS / requests for role in before}
    return {"successful": requests, "warmup": warmup,
            "concurrency": concurrency, "latency_ms": measured["latency_ms"],
            "workflows_per_s": measured["successful_workflows_per_second"],
            "cpu_ms_per_success": cpu, "stack_cpu_ms_per_success": sum(cpu[role] for role in ROLES),
            "stack_plus_sdk_cpu_ms_per_success": sum(cpu.values())}


def fixed_echo(directory, logs, processes, tools, cpus):
    output = directory / "fixed"
    seconds = 20
    command = [sys.executable, ROOT / "evals/benchmark/sdk-capacity/launch.py",
               "--driver", tools / "sdk-capacity", "--out", output, "--cpus",
               ",".join(map(str, sorted(cpus))), "--seconds", str(seconds), "--rate", "60",
               "--warmup", "100", "--concurrency", "256"]
    with (logs / "sdk.log").open("w") as log, ExitStack() as cleanup:
        driver = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT)
        cleanup.callback(stop, driver)
        epoch_file = output / "arrival-epoch"
        wait_for(epoch_file.exists, driver, "fixed SDK warmup", 150)
        epoch = int(epoch_file.read_text())

        def snapshot(when):
            time.sleep(max(0, (when - time.time_ns()) / 1e9))
            return {role: cpu_ticks(process) for role, process in processes.items()}, time.time_ns() - when

        before, start_lag = snapshot(epoch)
        after, end_lag = snapshot(epoch + seconds * 1_000_000_000)
        if driver.wait(timeout=120):
            raise RuntimeError("fixed SDK or history audit failed")
    summary = json.loads((output / "summary.json").read_text())
    if not summary["completed_in_window"]:
        raise RuntimeError("no fixed SDK completions in the measurement window")
    cpu = {role: (after[role] - before[role]) * 1000 / TICKS / summary["completed_in_window"]
           for role in before}
    return {**summary, "stack_in_window_cpu_ms_per_completion": sum(cpu.values()),
            "stack_in_window_cpu_ms_by_role": cpu, "snapshot_lag_ns": [start_lag, end_lag]}


def cell(schema, out, binaries, tools, affinities, hashes, pair, mode, shape, diagnostic=False):
    stack_cpus, sdk_cpus = affinities
    label = f"{shape}-{pair}-{mode}"
    logs = out / label
    logs.mkdir()
    with tempfile.TemporaryDirectory(prefix=label, dir=tools) as work, ExitStack() as cleanup:
        directory = Path(work)
        shutil.copytree(ROOT / "go/config", directory / "config")
        dynamic = directory / "config/dynamicconfig/development.yaml"
        dynamic.write_text(dynamic.read_text() + "\nsystem.enableGRPCOutbound:\n  - value: true\n")
        for file in DATABASES:
            shutil.copyfile(schema / file, directory / file)
        processes = {}
        def launch_role(role):
            name = ROLES[role]
            env = {**os.environ, "RUST_LOG": "warn",
                   "CADENCE_HISTORY_GRPC_INLINE_MUTATIONS": "1" if mode == "inline" else "0"}
            if role == "history" and diagnostic:
                env["RUST_LOG"] += ",history_grpc_mutation_handoff=trace"
            with (directory / f"{role}.log").open("w") as log:
                process = subprocess.Popen(
                    ["taskset", "-c", ",".join(map(str, sorted(stack_cpus))), binaries / name,
                     "--root", directory, "--env", "development", "--zone", "sqlite",
                     "start", "--services", role], cwd=directory, env=env,
                    stdout=log, stderr=subprocess.STDOUT)
            processes[role] = process
            cleanup.callback(stop, process)
            return process

        try:
            for role, port in (("history", 7834), ("matching", 7835), ("frontend", 7833)):
                process = launch_role(role)
                wait_for(lambda: listening(port), process, f"{role} listener")
            # Worker registers the system domain at bootstrap. Serialize both writers on the
            # fresh SQLite database to avoid a domain metadata compare-and-set race.
            run([tools / "cadence-cli", "--address", "127.0.0.1:7833", "--transport", "grpc",
                 "--domain", "benchmark", "domain", "register", "--rd", "1"])
            worker = launch_role("worker")
            wait_for(lambda: Path(f"/proc/{worker.pid}/exe").resolve() == binaries / ROLES["worker"],
                     worker, "Worker executable")
            before = verify_processes(processes, stack_cpus, binaries, hashes)
            stores = database_state(directory)
            if shape == "fixed-echo":
                result = fixed_echo(directory, logs, processes, tools, sdk_cpus)
            else:
                result = sdk_cell(directory, logs, processes, tools, sdk_cpus, label, shape, diagnostic)
            if verify_processes(processes, stack_cpus, binaries, hashes) != before or database_state(directory) != stores:
                raise RuntimeError(f"{label}: live service or database identity changed")
            result.update(pair=pair, mode=mode, shape=shape, services=before, persistence=stores)
        finally:
            for process in processes.values():
                if process.poll() is None:
                    process.terminate()
            for process in processes.values():
                stop(process)
            for role in ROLES:
                log = directory / f"{role}.log"
                if log.exists():
                    output = subprocess.check_output(["tail", "-n", "100", log])
                    (logs / f"{role}.log").write_bytes(output)
        if diagnostic:
            counts = Counter({name: 0 for name in HANDOFF_MESSAGES})
            with (directory / "history.log").open() as log:
                for line in log:
                    if "history_grpc_mutation_handoff" in line:
                        counts.update(name for name in counts if name in line)
            expected = "inline completed" if mode == "inline" else "spawn on entry"
            unexpected = "spawn on entry" if mode == "inline" else "inline completed"
            if counts[expected] == 0 or counts[unexpected]:
                raise RuntimeError(f"{label}: did not exercise the intended History gRPC path: {counts}")
            result["handoff_counts"] = dict(counts)
        write_json(logs / "result.json", result)
        print(label, json.dumps(result), flush=True)
        return result


def main():
    binaries, tools, out = (Path(arg).resolve() for arg in sys.argv[1:])
    allowed = sorted(os.sched_getaffinity(0))
    if len(allowed) < 4:
        raise RuntimeError("the benchmark needs two stack and at least two SDK CPUs")
    affinities = set(allowed[:2]), set(allowed[2:])
    hashes = {binaries / name: digest(binaries / name) for name in set(ROLES.values())}
    # The Rust stores leave SQLite synchronous at the bundled engine default.
    for path in hashes:
        run(["grep", "-aq", "DEFAULT_WAL_SYNCHRONOUS=2", path])
    os.sched_setaffinity(0, affinities[1])
    with tempfile.TemporaryDirectory(prefix="inline-schema-", dir=tools) as temp:
        schema = Path(temp)
        for file, name in DATABASES.items():
            command = [tools / "cadence-sql-tool", "-pl", "sqlite", "--db", file]
            run([*command, "setup", "-v", "0.0"], cwd=schema)
            run([*command, "update-schema", "-d", ROOT / f"go/schema/sqlite/{name}/versioned"], cwd=schema)
        for mode in ("spawn", "inline"):
            cell(schema, out, binaries, tools, affinities, hashes, 0, mode, "echo", diagnostic=True)
        comparisons = {}
        for shape in ("echo", "activities"):
            pairs = []
            for pair in range(1, 5):
                order = ("spawn", "inline") if pair % 2 else ("inline", "spawn")
                arms = {mode: cell(schema, out, binaries, tools, affinities, hashes, pair, mode, shape)
                        for mode in order}
                control, candidate = arms["spawn"], arms["inline"]
                pairs.append({
                    "pair": pair, "order": order,
                    "stack_cpu_change_pct": 100 * (candidate["stack_cpu_ms_per_success"] / control["stack_cpu_ms_per_success"] - 1),
                    "throughput_change_pct": 100 * (candidate["workflows_per_s"] / control["workflows_per_s"] - 1),
                    "p99_change_pct": 100 * (candidate["latency_ms"]["p99"] / control["latency_ms"]["p99"] - 1),
                })
            comparisons[shape] = {
                "pairs": pairs,
                "median": {key: statistics.median(row[key] for row in pairs)
                           for key in ("stack_cpu_change_pct", "throughput_change_pct", "p99_change_pct")},
            }
            write_json(out / "summary.json", comparisons)
        for pair, order in enumerate((("spawn", "inline"), ("inline", "spawn")), 1):
            for mode in order:
                cell(schema, out, binaries, tools, affinities, hashes, pair, mode, "fixed-echo")


if __name__ == "__main__":
    main()
