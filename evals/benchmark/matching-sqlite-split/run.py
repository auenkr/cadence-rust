#!/usr/bin/env python3
"""Alternate fresh SQLite layouts using the same executable image and SDK."""
import argparse
from contextlib import closing, nullcontext
import json
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import time

import fixture

ROOT = Path(__file__).resolve().parents[3]
OUT = ROOT / "out" / "matching-sqlite-split"
PROJECT = "matching-sqlite-split"
DB = "cadence.db"
MATCHING_DB = "cadence_matching.db"
VISIBILITY = "cadence_visibility.db"


def save(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")


def capture(command):
    return subprocess.check_output([str(arg) for arg in command], cwd=ROOT, text=True).strip()


def wait_for(check, description, seconds=120):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            result = check()
            if result:
                return result
        except (subprocess.CalledProcessError, FileNotFoundError, sqlite3.OperationalError):
            pass
        time.sleep(1)
    raise RuntimeError(f"timeout waiting for {description}")


class Cell:
    def __init__(self, out, data, cpus, arm):
        self.out = out
        self.out.mkdir(parents=True)
        self.data = data
        self.cpus = cpus
        self.split = arm == "split"
        self.queue_db = MATCHING_DB if self.split else DB
        self.env = None
        self.env = fixture.sqlite_environment(ROOT, out, dict(os.environ), cpus, data, arm,
                                              self.run, split=self.split)
        prefix = ",".join(map(str, cpus[1]))
        self.sdk = ["taskset", "-c", prefix, ROOT / "out/cadence-benchmark",
                    "-endpoint", "127.0.0.1:7933", "-domain", "benchmark", "-label", arm]

    def run(self, command, label, timeout=120, check=True):
        with (self.out / f"{label}.log").open("w") as log:
            result = subprocess.run([str(arg) for arg in command], cwd=ROOT, env=self.env,
                                    stdout=log, stderr=subprocess.STDOUT, timeout=timeout, check=False)
        (self.out / f"{label}.exit").write_text(f"{result.returncode}\n")
        if check and result.returncode:
            raise RuntimeError(f"{label} failed: {self.out / (label + '.log')}")
        return result.returncode

    def compose(self, *arguments):
        return ["docker", "compose", "-p", PROJECT, *arguments]

    def start(self):
        self.run(self.compose("config"), "compose")
        self.run(self.compose("up", "-d"), "up", timeout=300)
        cli = [ROOT / "out/cadence-cli", "--address", "127.0.0.1:7833", "--transport", "grpc",
               "--domain", "benchmark", "domain", "register", "--rd", "1"]
        wait_for(lambda: self.run(cli, "domain-ready", timeout=20, check=False) == 0,
                 "SDK domain registration")
        self.runtime("before")

    def runtime(self, tag):
        expected_image = (ROOT / "out/rust-image.txt").read_text().split()[0]
        images = dict((Path(path).name, digest) for digest, path in
                      (line.split(maxsplit=1) for line in
                       (ROOT / "out/rust-binary.sha256").read_text().splitlines()))
        self.identities = {}
        for service in fixture.SERVICES:
            container = subprocess.check_output(self.compose("ps", "-q", service), cwd=ROOT,
                                                env=self.env, text=True).strip()
            state = fixture.inspect(container)
            if state["Image"] != expected_image:
                raise RuntimeError(f"{service} running unexpected image")
            self.identities[service] = {"container_id": container,
                                         "container_name": state["Name"].lstrip("/"),
                                         "resources": fixture.check_low_end_cgroup(state, service, "sqlite", self.cpus)}
        for service, identity in self.identities.items():
            if service == "history":
                for name in (DB, VISIBILITY):
                    self.require_durability(identity["container_id"], "sql-pool", name)
            if service == "matching":
                self.require_durability(identity["container_id"], "task-store", self.queue_db)
        pids = wait_for(self.processes, "four Cadence service processes")
        for service, pid in pids.items():
            binary = fixture.BINARIES[service]
            digest = capture(["sudo", "-n", "sha256sum", f"/proc/{pid}/exe"]).split()[0]
            def open_files():
                fds = capture(["sudo", "-n", "ls", "-l", f"/proc/{pid}/fd"])
                paths = sorted(set(re.findall(r" -> /cadence-data/([^\s]+)", fds)))
                return paths if DB in paths else None

            paths = wait_for(open_files, f"{service} workflow file descriptor")
            if digest != images[binary]:
                raise RuntimeError(f"{service} running unexpected binary {digest}")
            if (MATCHING_DB in paths) != (service == "matching" and self.split):
                raise RuntimeError(f"{service} unexpected queue file routing: {paths}")
            self.identities[service].update(pid=pid, sha256=digest, database_fds=paths)
        save(self.out / f"runtime-{tag}.json", self.identities)
        return pids

    def processes(self):
        try:
            return fixture.service_process_ids(self.identities)
        except RuntimeError:
            return None

    def require_durability(self, container, kind, database):
        expected = f"SQLite fixture {kind} /cadence-data/{database} journal=wal synchronous=2"
        wait_for(lambda: expected in subprocess.check_output(
            ["docker", "logs", container], text=True, stderr=subprocess.STDOUT),
                 f"live FULL WAL evidence {expected}")
        with (self.out / "durability.txt").open("a") as evidence:
            evidence.write(expected + "\n")

    def task_snapshot(self, tag, task_list=None):
        result = {}
        for name in (DB, MATCHING_DB) if self.split else (DB,):
            db = self.data / name
            with closing(sqlite3.connect(f"file:{db}?mode=ro", uri=True)) as connection:
                using = (task_list,) if task_list else ()
                lists_filter = " WHERE name=?" if task_list else ""
                tasks_filter = " WHERE task_list_name=?" if task_list else ""
                tasks = connection.execute(f"SELECT task_type, COUNT(*) FROM tasks{tasks_filter} GROUP BY task_type", using)
                ranged = connection.execute(f"SELECT task_type, range_id, COUNT(*) FROM task_lists{lists_filter} GROUP BY task_type, range_id", using)
                journal = connection.execute("PRAGMA journal_mode").fetchone()[0]
                result[name] = {"tasks_by_type": dict(tasks), "lease_ranges": ranged.fetchall(), "journal": journal,
                                "inode": db.stat().st_ino}
                if journal != "wal":
                    raise RuntimeError(f"{name} does not use WAL")
        if self.split and (result[DB]["tasks_by_type"] or result[DB]["lease_ranges"]):
            raise RuntimeError("combined file received Matching state in split fixture")
        save(self.out / f"task-state-{tag}.json", result)
        return result[self.queue_db]

    def seed(self, count, shape):
        backlog = self.out / "backlog.json"
        self.run(self.sdk + ["-seed-backlog", "-backlog-file", backlog, "-requests", count,
                             "-warmup", 0, "-shape", shape, "-payload-bytes", 64],
                 "seed", timeout=360)
        task_list = json.loads(backlog.read_text())["task_list"]
        before = wait_for(lambda: self.seeded(count, task_list), "all durable decision tasks")
        return backlog, task_list, before

    def seeded(self, count, task_list):
        snapshot = self.task_snapshot("seeded", task_list)
        return snapshot if sum(snapshot["tasks_by_type"].values()) == count else None

    def crash(self, task_list, before):
        old = self.identities["matching"]
        wal = self.data / f"{self.queue_db}-wal"
        sizes = {}
        for point in ("before-kill", "after-kill"):
            if point == "after-kill":
                self.run(["docker", "kill", "--signal", "KILL", old["container_id"]], "sigkill")
                state = fixture.inspect(old["container_id"])["State"]
                if state["ExitCode"] != 137 or state["OOMKilled"]:
                    raise RuntimeError(f"Matching did not exit via SIGKILL: {state}")
            sizes[point] = wal.stat().st_size
            if sizes[point] <= 32:
                raise RuntimeError("SIGKILL fixture requires a nonempty queue WAL")
        save(self.out / "sigkill-wal-bytes.json", sizes)
        self.run(self.compose("up", "-d", "matching"), "restart-matching")
        pids = self.runtime("restarted")
        if old["pid"] == pids["matching"]:
            raise RuntimeError("Matching was not replaced")
        after = self.task_snapshot("restarted", task_list)
        if before != after:
            raise RuntimeError("durable queue state changed without an SDK poller")

    def measure(self, count, shape, warmup, rate=None, backlog=None, trace=False):
        markers = [self.out / f"measurement.{suffix}" for suffix in ("start", "end", "ready")]
        containers = [identity["container_name"] for identity in self.identities.values()]
        cmd = ["taskset", "-c", ",".join(map(str, self.cpus[1])), sys.executable,
               ROOT / "evals/benchmark/paired/collect_resources.py",
               "--start-event", markers[0], "--end-event", markers[1], "--ready-event", markers[2],
               "--event-timeout", "900", "--interval", "0.05", "--output", self.out / "resources.json",
               "--extra-output", self.out / "cgroup-extra.json", "--containers", *containers]
        collector = subprocess.Popen([str(arg) for arg in cmd], stdout=subprocess.DEVNULL)
        result_file = self.out / "result.json"
        driver = self.sdk + ["-shape", shape, "-requests", count, "-warmup", warmup,
                             "-concurrency", 128, "-output", result_file,
                             "-measurement-start-file", markers[0], "-measurement-end-file", markers[1],
                             "-collector-ready-file", markers[2]]
        if backlog:
            driver.extend(["-backlog-file", backlog, "-payload-bytes", 64])
        if rate:
            driver.extend(["-target-rate", rate])
        try:
            observer = (fixture.trace_kernel(ROOT, self.out, "lock-observer", self.identities)
                        if trace else nullcontext())
            with observer:
                status = self.run(driver, "sdk", timeout=900, check=False)
            if collector.wait(timeout=20):
                raise RuntimeError("resource collector failed")
        finally:
            if collector.poll() is None:
                collector.kill()
                collector.wait()
        self.runtime("after")
        self.task_snapshot("after")
        result = json.loads(result_file.read_text())
        samples = json.loads((self.out / "result-samples.json").read_text()) or []
        resources = json.loads((self.out / "resources.json").read_text())
        cpu = sum(v["cpu_seconds"] for v in resources["containers"].values())
        success = result["successful"]
        origin = min((s["start_unix_nano"] for s in samples), default=0)
        completions = sorted((s["start_unix_nano"] - origin) / 1e9 + s["latency_ms"] / 1000 for s in samples)
        lo, hi = success // 4, 3 * success // 4
        summary = {key: result[key] for key in ("successful", "failed", "errors", "elapsed_seconds",
                                                "latency_ms", "successful_workflows_per_second", "target_rate")}
        summary.update(
            middle_half_workflows_per_second=(hi-lo) / (completions[hi] - completions[lo]) if success >= 8 else None,
            stack_cpu_ms_per_success=cpu * 1000 / success if success else None,
            sdk_cpu_ms_per_success=result["sdk_cpu_seconds"] * 1000 / success if success else None,
            peak_cgroup_mib=resources["peak_total_sampled_cgroup_memory_bytes"] / 1024**2,
            peak_rss_bytes=fixture.process_rss_high_water(self.identities),
            backlog_activity_verification=result.get("backlog_activity_verification"),
        )
        save(self.out / "summary.json", summary)
        if status or success != count or result["failed"]:
            raise RuntimeError(f"incomplete SDK workload in {self.out}")
        if trace:
            log = (self.out / "kernel-lock-observer.log").read_text()
            locks = {}
            for service, identity in self.identities.items():
                observed = re.findall(rf"@wal_write_lock_calls\[{identity['pid']},\s*(-?\d+)\]:\s*(\d+)", log)
                locks[service] = {str(code): int(number) for code, number in observed}
            if not locks["matching"].get("0"):
                raise RuntimeError("kernel trace missed Matching WAL write locks")
            save(self.out / "wal-write-lock-attempts.json", locks)
        print(f"{self.out.name}: {json.dumps(summary)}", flush=True)

    def close(self):
        try:
            self.run(self.compose("logs", "--no-color", "--tail", "200"), "services", check=False)
        finally:
            self.run(self.compose("down", "-v", "--remove-orphans"), "down")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--smoke", action="store_true", help="short paired wiring and restart check")
    args = parser.parse_args()
    cpus = fixture.low_end_cpus()
    (ROOT / "out").mkdir(exist_ok=True)
    OUT.mkdir(exist_ok=True)
    lanes = [
        # name, SDK shape, requests, warmup, starts/s, backlog, trace, SIGKILL
        ("recovery", "echo", 24, 0, None, True, False, True),
        ("echo", "echo", 6000, 160, None, False, False, False),
        ("activities", "activities", 1000, 40, None, False, False, False),
        ("backlog", "activities", 384, 0, None, True, False, False),
        ("fixed-echo", "echo", 1600, 100, 45, False, False, False),
        ("fixed-activities", "activities", 400, 15, 8, False, False, False),
        ("lock-observer", "echo", 1500, 0, None, False, True, False),
    ]
    if args.smoke:
        lanes = [lanes[0], ("echo", "echo", 64, 0, None, False, False, False)]
    save(OUT / "plan.json", {"lanes": lanes, "stack_cpus": cpus[0], "sdk_cpus": cpus[1]})
    for lane_index, (lane, shape, count, warmup, rate, preload, trace, crash) in enumerate(lanes):
        repetitions = 1 if args.smoke or crash or trace else 2
        for rep in range(repetitions):
            arms = ("combined", "split") if (rep + lane_index) % 2 == 0 else ("split", "combined")
            for arm in arms:
                tag = f"{lane}-{rep+1}-{arm}"
                with TemporaryDirectory(prefix=f"cadence-{tag}-") as temp:
                    cell = Cell(OUT / tag, Path(temp), cpus, arm)
                    try:
                        cell.start()
                        backlog, task_list, seeded = cell.seed(count, shape) if preload else (None, None, None)
                        if crash:
                            cell.crash(task_list, seeded)
                        cell.measure(count, shape, warmup, rate, backlog, trace)
                        if crash:
                            drained = cell.task_snapshot("recovered", task_list)
                            old_ranges = {kind: value for kind, value, _ in seeded["lease_ranges"]}
                            new_ranges = {kind: value for kind, value, _ in drained["lease_ranges"]}
                            if not old_ranges or any(new_ranges.get(kind, 0) <= value
                                                     for kind, value in old_ranges.items()):
                                raise RuntimeError("recovered task list did not advance its range fence")
                    finally:
                        cell.close()


if __name__ == "__main__":
    main()
