#!/usr/bin/env python3
"""Sample the benchmark cgroup and its service processes over the SDK window."""
import collections
import json
import os
import subprocess
import sys
import time
from pathlib import Path

from collect_resources import _container_cgroups, extra_snapshot


def numeric_fields(text, separator):
    fields = (line.split(separator, 1) for line in text.splitlines() if separator in line)
    return {key.strip(): value.strip() for key, value in fields}


def affinity(mask):
    result = set()
    for item in mask.strip().split(","):
        first, _, last = item.partition("-")
        result.update(range(int(first), int(last or first) + 1))
    return result


def process_roles(container):
    top = subprocess.check_output(["docker", "top", container, "-eo", "pid,args"], text=True)
    roles = {}
    for line in top.splitlines()[1:]:
        pid, executable, *args = line.split()
        if not executable.startswith("/binaries/cadence-"):
            continue
        role = args[-1] if args[-1] != "frontend,matching,history" else "server"
        assert role not in roles, top
        roles[role] = Path("/proc") / pid
    assert set(roles) in ({"frontend", "matching", "history", "worker"}, {"server", "worker"}), top
    return roles


def sample_process(proc, cpus, counters=False):
    stat = (proc / "stat").read_text().rsplit(")", 1)[1].split()
    ticks = tuple(int(stat[i]) for i in (11, 12))
    threads = {}
    for thread in (proc / "task").iterdir():
        try:
            status = numeric_fields((thread / "status").read_text(), ":")
            allowed = affinity(status["Cpus_allowed_list"])
            assert allowed == cpus, (thread, allowed, cpus)
            if not counters:
                continue
            sched = numeric_fields((thread / "sched").read_text(), ":")
        except FileNotFoundError:
            continue
        tid = int(thread.name)
        switches = int(status["voluntary_ctxt_switches"]) + int(status["nonvoluntary_ctxt_switches"])
        migrations = sched.get("se.nr_migrations")
        migrations = int(migrations) if migrations is not None else None
        runnable = int(status["State"].strip().startswith("R"))
        tokio = int(status["Name"] == "tokio-rt-worker")
        threads[tid] = (switches, migrations, runnable, tokio)
    return ticks, threads


class ProcessSamples:
    def __init__(self, proc, cpus):
        self.proc = proc
        self.cpus = cpus
        self.previous_cpu, self.previous_threads = sample_process(proc, cpus, counters=True)
        self.initial_cpu = self.previous_cpu
        self.counters = collections.Counter()
        self.peaks = collections.Counter()
        self.has_migrations = all(row[1] is not None for row in self.previous_threads.values())
        self.runnable = 0
        self.samples = 0

    def sample(self):
        self.previous_cpu, threads = sample_process(self.proc, self.cpus, counters=True)
        for tid, (switches, migrations, _, _) in threads.items():
            before = self.previous_threads.get(tid)
            self.counters["context_switches_observed"] += switches - (before[0] if before else 0)
            if self.has_migrations and migrations is not None:
                self.counters["migrations_observed"] += migrations - (before[1] if before else 0)
            else:
                self.has_migrations = False
        self.runnable += sum(row[2] for row in threads.values())
        self.peaks["threads"] = max(self.peaks["threads"], len(threads))
        self.peaks["tokio_threads"] = max(self.peaks["tokio_threads"], sum(row[3] for row in threads.values()))
        self.samples += 1
        self.previous_threads = threads

    def report(self):
        hz = os.sysconf("SC_CLK_TCK")
        cpu = [(after - before) / hz for after, before in zip(self.previous_cpu, self.initial_cpu)]
        return {
            **self.counters,
            **self.peaks,
            "migrations_observed": self.counters["migrations_observed"] if self.has_migrations else None,
            "user_cpu_seconds": cpu[0],
            "system_cpu_seconds": cpu[1],
            "runnable_average": self.runnable / self.samples,
            "samples": self.samples,
        }


def wait_for(path, deadline):
    while not path.exists():
        if time.monotonic() >= deadline:
            raise TimeoutError(path)
        time.sleep(0.02)


def start_perf(cgroup, mask, cell):
    events = ["task-clock", "context-switches", "cpu-migrations"]
    group = str(cgroup.relative_to("/sys/fs/cgroup"))
    output = cell / "perf-stat.csv"
    ready = cell / "perf.ready"
    end = cell / "measurement.end"
    # The perf command and its child inherit the sampler's SDK CPU affinity.
    # -C and -G select the stack CPUs and cgroup for the counted events.
    wait = (
        "import pathlib, sys, time\n"
        "pathlib.Path(sys.argv[1]).touch()\n"
        "while not pathlib.Path(sys.argv[2]).exists(): time.sleep(0.01)\n"
    )
    process = subprocess.Popen([
        "sudo", "-n", "perf", "stat", "--no-big-num", "-x,", "-o", str(output),
        "-a", "-C", mask, "-e", ",".join(events), "-G", ",".join([group] * len(events)),
        "--", "timeout", "900", sys.executable, "-c", wait, str(ready), str(end),
    ])
    wait_for(ready, time.monotonic() + 10)
    return process


def finish_perf(process, cell):
    assert process.wait(timeout=15) == 0
    result = {}
    for line in (cell / "perf-stat.csv").read_text().splitlines():
        columns = line.split(",")
        if len(columns) >= 3 and columns[2] in ("context-switches", "cpu-migrations"):
            result[columns[2]] = int(columns[0])
    assert len(result) == 2, result
    return result


def read_wait_counters(cgroup, cpus):
    data = {}
    for resource in ("cpu", "io", "memory"):
        pressure = cgroup / f"{resource}.pressure"
        if pressure.exists():
            for line in pressure.read_text().splitlines():
                label, *fields = line.split()
                values = dict(field.split("=", 1) for field in fields)
                data[f"{resource}_pressure_{label}_usec"] = int(values["total"])
    for line in Path("/proc/stat").read_text().splitlines():
        label, *fields = line.split()
        if label.startswith("cpu") and label[3:].isdigit() and int(label[3:]) in cpus:
            for key, field in (("idle", 3), ("iowait", 4), ("steal", 7)):
                name = f"stack_mask_host_{key}_ticks"
                data[name] = data.get(name, 0) + int(fields[field])
    # Retain the per-device counters for completeness without summing devices
    # that can be stacked by the filesystem or volume manager.
    data["io_stat"] = (cgroup / "io.stat").read_text().splitlines()
    return data


def collect(container, server_mask, driver_mask, sdk_pid, cell):
    roles = process_roles(container)
    cgroups = _container_cgroups()
    cgroup, version = cgroups[container]
    assert version == "v2"
    server_cpus, driver_cpus = affinity(server_mask), affinity(driver_mask)
    assert len(server_cpus) == 2 and not server_cpus & driver_cpus
    assert os.sched_getaffinity(0) == driver_cpus
    effective = (cgroup / "cpuset.cpus.effective").read_text().strip()
    memory_limit = int((cgroup / "memory.max").read_text())
    assert affinity(effective) == server_cpus
    assert memory_limit == 896 * 2**20
    assert (cgroup / "memory.swap.max").read_text().strip() == "0"
    assert (cgroup / "cpu.max").read_text().split()[0] == "max"
    deadline = time.monotonic() + 900
    start = cell / "measurement.start"
    end = cell / "measurement.end"
    wait_for(start, deadline)
    perf = start_perf(cgroup, server_mask, cell) if os.getenv("RUNTIME_SCHEDULING_PERF") == "1" else None
    sdk_proc = Path("/proc") / sdk_pid
    sample_process(sdk_proc, driver_cpus)
    samples = {role: ProcessSamples(proc, server_cpus) for role, proc in roles.items()}
    selected = {container: (cgroup, version)}
    before = extra_snapshot(selected)[container]
    wait_before = read_wait_counters(cgroup, server_cpus)
    memory_peak = before["memory_bytes"]
    (cell / "measurement.ready").touch()
    while not end.exists():
        assert time.monotonic() < deadline, "SDK did not close the measurement window"
        for process in samples.values():
            process.sample()
        memory_peak = max(memory_peak, int((cgroup / "memory.current").read_text()))
        time.sleep(0.1)
    after = extra_snapshot(selected)[container]
    wait_after = read_wait_counters(cgroup, server_cpus)
    for process in samples.values():
        process.sample()
    delta = {k: after[k] - before[k] for k in ("usage_usec", "user_usec", "system_usec", "nr_throttled")}
    assert delta["nr_throttled"] == 0, delta
    data = {
        "cpuset_effective": effective,
        "sdk_mask": driver_mask,
        "memory_limit_bytes": memory_limit,
        "memory_peak_sample_bytes": max(memory_peak, after["memory_bytes"]),
        "stack_cpu": delta,
        "wait_counters": {
            "before": wait_before,
            "after": wait_after,
            "delta": {key: value - wait_before[key] for key, value in wait_after.items()
                      if isinstance(value, int)},
            "host_ticks_per_second": os.sysconf("SC_CLK_TCK"),
        },
        "measurement_markers_ns": {
            "warmup_finished": start.stat().st_mtime_ns,
            "sampler_ready": (cell / "measurement.ready").stat().st_mtime_ns,
            "load_finished": end.stat().st_mtime_ns,
        },
        "processes": {role: process.report() for role, process in samples.items()},
    }
    if perf is not None:
        data["stack_perf"] = finish_perf(perf, cell)
    for role, process in data["processes"].items():
        if role == "server":
            configured_workers = 6
        else:
            configured_workers = 2
        assert process["tokio_threads"] >= configured_workers, (role, process, configured_workers)
        process["configured_async_workers"] = configured_workers
    (cell / "resources.json").write_text(json.dumps(data, indent=2, sort_keys=True) + "\n")


def report(out):
    print("| Cell | Full/s | Middle half/s | p95 ms | p99 ms | Stack CPU ms/success | Switches/success‡ | Migrations/success‡ | Mean runnable | Peak Tokio threads† | Peak MiB |")
    print("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
    rows = {}
    for cell in sorted(out.glob("[1-6]-*")):
        def read(filename):
            return json.loads((cell / filename).read_text())

        sdk = read("sdk.json")
        resources = read("resources.json")
        completions = sorted(
            row["start_unix_nano"] + row["latency_ms"] * 1e6 for row in read("sdk-samples.json")
        )
        lo, hi = len(completions) // 4, len(completions) * 3 // 4
        middle = (hi - lo) * 1e9 / (completions[hi] - completions[lo])
        cpu = resources["stack_cpu"]["usage_usec"] / 1000 / sdk["successful"]
        processes = list(resources["processes"].values())
        perf = resources.get("stack_perf")
        if perf is None:
            perf = {
                "context-switches": sum(p["context_switches_observed"] for p in processes),
                "cpu-migrations": (
                    sum(p["migrations_observed"] for p in processes)
                    if all(p["migrations_observed"] is not None for p in processes)
                    else None
                ),
            }
        switches = perf["context-switches"] / sdk["successful"]
        migration_count = perf["cpu-migrations"]
        migrations = migration_count / sdk["successful"] if migration_count is not None else None
        migrations_display = f"{migrations:.3f}" if migrations is not None else "—"
        runnable = sum(p["runnable_average"] for p in processes)
        tokio = sum(p["tokio_threads"] for p in processes)
        memory = resources["memory_peak_sample_bytes"] / 2**20
        latencies = sdk["latency_ms"]
        starts = sorted(row["start_unix_nano"] for row in read("sdk-samples.json"))
        assert len(starts) == sdk["successful"] and len(starts) > 1
        start_rate = (len(starts) - 1) * 1e9 / (starts[-1] - starts[0])
        if sdk["target_rate"]:
            assert abs(start_rate / sdk["target_rate"] - 1) < 0.02, (cell, start_rate)
        rows[cell.name] = {
            "successful": sdk["successful"],
            "errors": sdk["failed"],
            "target_workflows_per_second": sdk["target_rate"],
            "actual_start_rate": start_rate,
            "p50_ms": latencies["p50"],
            "stack_cpu_seconds": resources["stack_cpu"]["usage_usec"] / 1e6,
            "full_workflows_per_second": sdk["successful_workflows_per_second"],
            "middle_half_workflows_per_second": middle,
            "middle_half_completed": hi - lo,
            "middle_half_elapsed_ns": completions[hi] - completions[lo],
            "p95_ms": latencies["p95"],
            "p99_ms": latencies["p99"],
            "stack_cpu_ms_per_success": cpu,
            "context_switches_per_success": switches,
            "migrations_per_success": migrations,
            "perf_cgroup_counts": "stack_perf" in resources,
            "runnable_average": runnable,
            "peak_tokio_threads": tokio,
            "peak_memory_mib": memory,
        }
        print(f"| {cell.name} | {sdk['successful_workflows_per_second']:.2f} | {middle:.2f} | "
              f"{latencies['p95']:.1f} | {latencies['p99']:.1f} | {cpu:.3f} | {switches:.3f} | "
              f"{migrations_display} | {runnable:.2f} | {tokio} | {memory:.2f} |")
    (out / "report.json").write_text(json.dumps(rows, indent=2, sort_keys=True) + "\n")
    print("\n‡ Counts use cgroup perf when available. Sampled thread counters are lower bounds when threads exit between samples. "
          "Runnable counts are sample averages. † Sum of per-process peaks includes Tokio blocking threads.")


if __name__ == "__main__":
    if len(sys.argv) == 2:
        report(Path(sys.argv[1]))
    else:
        collect(*sys.argv[1:5], Path(sys.argv[5]))
