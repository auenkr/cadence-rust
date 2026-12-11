#!/usr/bin/env python3
"""Collect Frontend CPU stacks and resource counters within the SDK window."""
from collections import Counter
import gzip
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time

from collect_resources import _container_cgroups, extra_snapshot

def run(*command):
    return subprocess.check_output(command, text=True)


def integer_fields(path, delimiter=None):
    return {key: int(value) for key, value in (
        line.split(delimiter) for line in path.read_text().splitlines()
    )}


def cpus(mask):
    result = set()
    for item in mask.split(","):
        start, _, last = item.partition("-")
        result.update(range(int(start), int(last or start) + 1))
    return result


def role_pids(container):
    processes = run("docker", "top", container, "-eo", "pid,args").splitlines()[1:]
    roles = {}
    for line in processes:
        pid, executable, *args = line.split()
        if executable in {"/binaries/cadence-server", "/binaries/cadence-history", "/binaries/cadence-worker"}:
            role = args[-1]
            assert role not in roles, processes
            roles[role] = int(pid)
    assert set(roles) == {"frontend", "matching", "history", "worker"}, processes
    return roles


def process_sample(pid, expected_cpus):
    proc = Path(f"/proc/{pid}")
    stat = (proc / "stat").read_text().rsplit(")", 1)[1].split()
    status = dict(line.split(":", 1) for line in (proc / "status").read_text().splitlines())
    assert cpus(status["Cpus_allowed_list"].strip()) == expected_cpus, status
    return {
        "user_ticks": int(stat[11]),
        "system_ticks": int(stat[12]),
        "lifetime_rss_peak_bytes": int(status["VmHWM"].split()[0]) * 1024,
    }


def counters(cgroup, server_cpus):
    snapshot = extra_snapshot({"stack": (cgroup, "v2")})["stack"]
    for resource in ("io", "cpu", "memory"):
        for line in (cgroup / f"{resource}.pressure").read_text().splitlines():
            label, *fields = line.split()
            snapshot[f"{resource}_{label}_stall_usec"] = int(fields[-1].split("=")[1])
    snapshot["io_stat"] = (cgroup / "io.stat").read_text().splitlines()
    for line in Path("/proc/stat").read_text().splitlines():
        cpu, *fields = line.split()
        if cpu.startswith("cpu") and cpu[3:].isdigit() and int(cpu[3:]) in server_cpus:
            for key, idx in (("iowait", 4), ("irq", 5), ("softirq", 6), ("steal", 7)):
                name = f"host_stack_cpu_{key}_ticks"
                snapshot[name] = snapshot.get(name, 0) + int(fields[idx])
    tcp_fields, tcp_values = [line.split()[1:] for line in Path("/proc/net/snmp").read_text().splitlines()
                              if line.startswith("Tcp:")]
    for name, value in zip(tcp_fields, tcp_values):
        if name in {"InSegs", "OutSegs", "ActiveOpens", "PassiveOpens", "RetransSegs"}:
            snapshot[f"host_tcp_{name}"] = int(value)
    return snapshot


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


def collect(container, server_mask, driver_mask, sdk_pid, directory, mode):
    cell = Path(directory)
    roles = role_pids(container)
    cgroup, version = _container_cgroups()[container]
    server_cpus, driver_cpus = cpus(server_mask), cpus(driver_mask)
    assert version == "v2" and len(server_cpus) == 2 and not server_cpus & driver_cpus
    assert os.sched_getaffinity(0) == os.sched_getaffinity(int(sdk_pid)) == driver_cpus
    assert cpus((cgroup / "cpuset.cpus.effective").read_text().strip()) == server_cpus
    assert (cgroup / "cpu.max").read_text().split()[0] == "max"
    assert int((cgroup / "memory.max").read_text()) == 896 * 2**20
    assert (cgroup / "memory.swap.max").read_text().strip() == "0"
    start, end, ready = (cell / f"measurement.{name}" for name in ("start", "end", "ready"))
    deadline = time.monotonic() + 900
    while not start.exists():
        assert time.monotonic() < deadline, "warmup timed out"
        time.sleep(0.02)

    perf = None
    if mode == "profile":
        log = (cell / "perf.log").open("w")
        capture = tempfile.TemporaryDirectory(prefix="frontend-cpu-", dir="/dev/shm")
        data = Path(capture.name) / "perf.data"
        pidfile = cell / "perf.pid"
        perf = subprocess.Popen([
            "sudo", "-n", "bash", "-c",
            'echo "$$" > "$1"; exec perf record -e cpu-clock -c 2500000 --call-graph dwarf,8192 -p "$2" -o "$3"',
            "perf-wrapper", str(pidfile), str(roles["frontend"]), str(data),
        ], stdout=log, stderr=log)
        while not data.exists():
            assert perf.poll() is None and time.monotonic() < deadline, "perf attach failed"
            time.sleep(0.02)
        time.sleep(0.2)

    try:
        before_processes = {role: process_sample(pid, server_cpus) for role, pid in roles.items()}
        before = counters(cgroup, server_cpus)
        memory_peak = before["memory_bytes"]
        ready.touch()
        while not end.exists():
            assert time.monotonic() < deadline, "measurement timed out"
            memory_peak = max(memory_peak, int((cgroup / "memory.current").read_text()))
            time.sleep(0.02)
        after = counters(cgroup, server_cpus)
        after_processes = {role: process_sample(pid, server_cpus) for role, pid in roles.items()}
    finally:
        if perf is not None:
            subprocess.run(["sudo", "-n", "kill", "-INT", pidfile.read_text().strip()], check=True)
            perf_status = perf.wait(timeout=60)
            (cell / "perf.exit").write_text(f"{perf_status}\n")
            assert perf_status in (0, 130, -signal.SIGINT), perf_status
            log.close()

    delta = {name: after[name] - before[name] for name in before if isinstance(before[name], int)}
    memory_events = integer_fields(cgroup / "memory.events")
    assert delta["nr_throttled"] == memory_events["oom"] == memory_events["oom_kill"] == 0
    resources = {
        "before": before,
        "after": after,
        "delta": delta,
        "peak_sampled_memory_bytes": max(memory_peak, after["memory_bytes"]),
        "memory_events": memory_events,
        "processes_before": before_processes,
        "processes_after": after_processes,
        "pids": roles,
        "host_ticks_per_second": os.sysconf("SC_CLK_TCK"),
    }
    write_json(cell / "resources.json", resources)

    if perf is not None:
        fold_profile(cell, data)
        capture.cleanup()


def fold_profile(cell, data):
    # perf script prints each sample leaf first. Keep the DSO in the frame for VFS/kernel accounting.
    profile = run("sudo", "-n", "perf", "script", "--no-inline", "-i", str(data))
    stacks = Counter()
    for sample in profile.strip().split("\n\n"):
        lines = sample.splitlines()
        frames = tuple(line.strip().split(maxsplit=1)[1] for line in lines[1:]
                       if line.startswith("\t") and len(line.split(maxsplit=1)) == 2)
        if frames:
            stacks[frames] += 1
    assert sum(stacks.values()) >= 1000, "insufficient Frontend samples"
    with gzip.open(cell / "frontend-stacks.json.gz", "wt") as output:
        json.dump(stacks.most_common(), output)
    subprocess.run(["sudo", "-n", "rm", "-f", str(data), str(cell / "perf.pid")], check=True)


if __name__ == "__main__":
    collect(*sys.argv[2:])
