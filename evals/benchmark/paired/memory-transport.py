#!/usr/bin/env python3
"""Sample the benchmark cgroup and its service processes over the SDK window."""
import collections
import hashlib
import json
import os
import re
import signal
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
    assert set(roles) == {"server", "worker"}, top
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


LINKS = {
    ("frontend", "history"),
    ("frontend", "matching"),
    ("matching", "history"),
    ("history", "matching"),
}


def transport_snapshot(server, cell, phase):
    counter_file = cell / "transport-live.tsv"
    counter_file.unlink(missing_ok=True)
    os.kill(int(server.name), signal.SIGUSR1)
    wait_for(counter_file, time.monotonic() + 10)
    counters = {}
    counter_file.rename(cell / f"transport-{phase}.tsv")
    for line in (cell / f"transport-{phase}.tsv").read_text().splitlines():
        source, target, connections, requests = line.split("\t")
        counters[(source, target)] = (int(connections), int(requests))

    # On the single server PID, attribute TCP by destination and source
    # ephemeral port. This counts the client halves of the loopback sockets.
    tcp = subprocess.check_output([
        "ss", "-tinpH", "state", "established", "( dport = :7834 or dport = :7835 )",
    ], text=True)
    (cell / f"tcp-{phase}.txt").write_text(tcp)
    sockets = {}
    endpoint = None
    for line in tcp.splitlines():
        if line[:1].isspace():
            if endpoint is not None:
                sent = re.search(r"\bdata_segs_out:(\d+)", line)
                sockets[endpoint] = int(sent[1]) if sent else 0
            continue
        endpoint = None
        if f"pid={server.name}," in line:
            endpoint = tuple(line.split()[2:4])
            sockets[endpoint] = 0
    return counters, sockets


def verify_transport(cell, start, end):
    counters_before, sockets_before = start
    counters_after, sockets_after = end
    if cell.name.endswith("-memory"):
        assert not sockets_before and not sockets_after, (sockets_before, sockets_after)
        assert LINKS <= counters_before.keys() and LINKS <= counters_after.keys(), (start, end)
        for link in LINKS:
            assert counters_after[link][0] > 0 and counters_after[link][1] > counters_before[link][1], (
                link, counters_before[link], counters_after[link]
            )
        return {
            "memory": {
                f"{src}->{dst}": {
                    "connections_before": counters_before[(src, dst)][0],
                    "connections_after": counters_after[(src, dst)][0],
                    "requests": counters_after[(src, dst)][1] - counters_before[(src, dst)][1],
                }
                for src, dst in sorted(LINKS)
            }
        }
    assert not counters_before and not counters_after, (start, end)
    per_port = {}
    for port in ("7834", "7835"):
        progress = {
            f"{source}->{target}": sent - sockets_before[(source, target)]
            for (source, target), sent in sockets_after.items()
            if (source, target) in sockets_before and target.endswith(f":{port}")
        }
        assert any(sent > 0 for sent in progress.values()), (port, start, end)
        per_port[port] = progress
    return {"tcp_data_segments": per_port}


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
    with (sdk_proc / "exe").open("rb") as sdk:
        sha = hashlib.file_digest(sdk, "sha256").hexdigest()
    manifest = dict(line.split()[::-1] for line in (cell.parent / "go-binaries.sha256").read_text().splitlines())
    assert sha == manifest["sdk"], (sha, manifest)
    (cell / "live-sdk.sha256").write_text(f"{sha}  sdk\n")
    transport_before = transport_snapshot(roles["server"], cell, "before")
    samples = {role: ProcessSamples(proc, server_cpus) for role, proc in roles.items()}
    selected = {container: (cgroup, version)}
    before = extra_snapshot(selected)[container]
    memory_peak = before["memory_bytes"]
    (cell / "measurement.ready").touch()
    while not end.exists():
        assert time.monotonic() < deadline, "SDK did not close the measurement window"
        for process in samples.values():
            process.sample()
        memory_peak = max(memory_peak, int((cgroup / "memory.current").read_text()))
        time.sleep(0.1)
    after = extra_snapshot(selected)[container]
    for process in samples.values():
        process.sample()
    transport_after = transport_snapshot(roles["server"], cell, "after")
    transport = verify_transport(cell, transport_before, transport_after)
    delta = {k: after[k] - before[k] for k in ("usage_usec", "user_usec", "system_usec", "nr_throttled")}
    assert delta["nr_throttled"] == 0, delta
    data = {
        "cpuset_effective": effective,
        "sdk_mask": driver_mask,
        "memory_limit_bytes": memory_limit,
        "memory_peak_sample_bytes": max(memory_peak, after["memory_bytes"]),
        "stack_cpu": delta,
        "transport": transport,
        "measurement_markers_ns": {
            "warmup_finished": start.stat().st_mtime_ns,
            "sampler_ready": (cell / "measurement.ready").stat().st_mtime_ns,
            "load_finished": end.stat().st_mtime_ns,
        },
        "processes": {role: process.report() for role, process in samples.items()},
    }
    if perf is not None:
        data["stack_perf"] = finish_perf(perf, cell)
    for process in data["processes"].values():
        assert process["tokio_threads"] >= 2, process
        process["configured_async_workers"] = 2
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
        system_cpu = resources["stack_cpu"]["system_usec"] / 1000 / sdk["successful"]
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
        rows[cell.name] = {
            "successful": sdk["successful"],
            "transport": resources["transport"],
            "errors": sdk["failed"],
            "full_workflows_per_second": sdk["successful_workflows_per_second"],
            "middle_half_workflows_per_second": middle,
            "middle_half_completed": hi - lo,
            "middle_half_elapsed_ns": completions[hi] - completions[lo],
            "p95_ms": latencies["p95"],
            "p99_ms": latencies["p99"],
            "stack_cpu_ms_per_success": cpu,
            "stack_system_cpu_ms_per_success": system_cpu,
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

    if len(rows) == 4:
        metrics = {
            "full_workflows_per_second": "Full throughput",
            "middle_half_workflows_per_second": "Middle-half throughput",
            "stack_cpu_ms_per_success": "Stack CPU",
            "stack_system_cpu_ms_per_success": "System CPU",
            "p95_ms": "p95 latency",
            "p99_ms": "p99 latency",
        }
        print("\n| Order | " + " | ".join(metrics.values()) + " |")
        print("| --- | " + " | ".join(["---:"] * len(metrics)) + " |")
        pairs = []
        for first, second in zip(list(rows)[::2], list(rows)[1::2]):
            cells = {cell.split("-", 1)[1]: cell for cell in (first, second)}
            control, candidate = (rows[cells[arm]] for arm in ("tcp", "memory"))
            changes = {metric: 100 * (candidate[metric] / control[metric] - 1) for metric in metrics}
            pairs.append({"control": cells["tcp"], "candidate": cells["memory"], "percent_change": changes})
            order = " → ".join(cell.split("-", 1)[1] for cell in (first, second))
            print(f"| {order} | " + " | ".join(f"{change:+.2f}%" for change in changes.values()) + " |")
        (out / "pairs.json").write_text(json.dumps(pairs, indent=2, sort_keys=True) + "\n")


if __name__ == "__main__":
    if len(sys.argv) == 2:
        report(Path(sys.argv[1]))
    else:
        collect(*sys.argv[1:5], Path(sys.argv[5]))
