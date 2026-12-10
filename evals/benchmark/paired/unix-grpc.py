#!/usr/bin/env python3
"""Verify the four internal streams and collect SDK-window resource counters."""
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time

from collect_resources import _container_cgroups, extra_snapshot

PORTS = {"history": 7834, "matching": 7835}
LINKS = (
    ("frontend", "history"),
    ("frontend", "matching"),
    ("matching", "history"),
    ("history", "matching"),
)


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


def transport_snapshot(roles):
    tcp = run("sudo", "-n", "ss", "-Hntpi", "state", "established")
    unix = run("sudo", "-n", "ss", "-Hnxp", "state", "established")
    unix_rows = {}
    for row in unix.splitlines():
        kind, _, _, path, inode, _, peer_inode, *owner = row.split()
        if kind == "u_str":
            unix_rows[inode] = (path, peer_inode, " ".join(owner))

    links = {}
    for source, target in LINKS:
        source_owner = f"pid={roles[source]},"
        target_owner = f"pid={roles[target]},"
        target_path = f"/work/peers/{target}.sock"
        tcp_connections = {}
        for match in re.finditer(r"^([^\n\t].*)\n(?:\t(.*)\n)?", tcp, re.M):
            line, counters = match.groups()
            endpoint = re.search(r"\b127\.0\.0\.1:(\d+)\s+127\.0\.0\.1:(\d+)", line)
            if endpoint and int(endpoint[2]) == PORTS[target] and source_owner in line:
                fields = dict(re.findall(r"\b(segs_(?:in|out)):(\d+)", counters or ""))
                tcp_connections[endpoint[1]] = {key: int(value) for key, value in fields.items()}
        unix_connections = []
        for inode, (path, peer, owner) in unix_rows.items():
            if path == target_path and target_owner in owner and peer in unix_rows:
                _, adjacent_peer, adjacent_owner = unix_rows[peer]
                if adjacent_peer == inode and source_owner in adjacent_owner:
                    unix_connections.append([inode, peer])
        links[f"{source}->{target}"] = {"tcp": tcp_connections, "unix": unix_connections}
    return links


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

    before_sockets = transport_snapshot(roles)
    write_json(cell / "links-before.json", before_sockets)
    before_processes = {role: process_sample(pid, server_cpus) for role, pid in roles.items()}
    before = counters(cgroup, server_cpus)
    memory_peak = before["memory_bytes"]
    ready.touch()
    while not end.exists():
        assert time.monotonic() < deadline, "measurement timed out"
        memory_peak = max(memory_peak, int((cgroup / "memory.current").read_text()))
        time.sleep(0.1)
    after = counters(cgroup, server_cpus)
    after_processes = {role: process_sample(pid, server_cpus) for role, pid in roles.items()}
    after_sockets = transport_snapshot(roles)
    write_json(cell / "links-after.json", after_sockets)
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

    other = "unix" if mode == "tcp" else "tcp"
    for link, initial in before_sockets.items():
        final = after_sockets[link]
        assert initial[mode] and final[mode], (link, mode, initial, final)
        assert not initial[other] and not final[other], (link, mode, initial, final)
        if mode == "tcp":
            stable = initial["tcp"].keys() & final["tcp"].keys()
            assert any(final["tcp"][port].get("segs_out", 0) > initial["tcp"][port].get("segs_out", 0)
                       for port in stable), (link, initial, final)


def report(directory, count="4"):
    out = Path(directory)
    rows = []
    for cell in sorted(out.glob("[1-4]-*")):
        sdk = json.loads((cell / "sdk.json").read_text())
        resources = json.loads((cell / "resources.json").read_text())
        samples = json.loads((cell / "sdk-samples.json").read_text())
        completed = sorted(row["start_unix_nano"] + row["latency_ms"] * 1e6 for row in samples)
        n = sdk["successful"]
        assert len(completed) == n
        lo, hi = n // 4, 3 * n // 4
        delta = resources["delta"]
        rows.append({
            "cell": cell.name,
            "completed": n,
            "full_per_second": sdk["successful_workflows_per_second"],
            "middle_per_second": (hi - lo) * 1e9 / (completed[hi] - completed[lo]),
            "p95_ms": sdk["latency_ms"]["p95"],
            "p99_ms": sdk["latency_ms"]["p99"],
            "cpu_ms_per_completion": delta["usage_usec"] / n / 1000,
            "system_ms_per_completion": delta["system_usec"] / n / 1000,
            "host_tcp_out_segments_per_completion": delta["host_tcp_OutSegs"] / n,
            "peak_memory_mib": resources["peak_sampled_memory_bytes"] / 2**20,
            "io_full_seconds": delta["io_full_stall_usec"] / 1e6,
        })
    assert len(rows) == int(count)
    write_json(out / "summary.json", rows)
    print("| Cell | Completed | Full/s | Middle/s | p95 ms | p99 ms | Stack CPU-ms/flow | System CPU-ms/flow | Host TCP outbound segments/flow | Peak MiB | I/O full s |")
    print("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
    for row in rows:
        name, count, *values = row.values()
        print(f"| {name} | {count} | " + " | ".join(f"{value:.2f}" for value in values) + " |")


if __name__ == "__main__":
    {"collect": collect, "report": report}[sys.argv[1]](*sys.argv[2:])
