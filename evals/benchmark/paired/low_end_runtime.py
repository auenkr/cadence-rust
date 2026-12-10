"""Resource envelope and evidence for the stock MySQL runtime comparison."""

import json
import os
from pathlib import Path
import subprocess

from collect_resources import parse_cgroups, process_status


BINARIES = {
    "frontend": "cadence-server-real",
    "matching": "cadence-server-real",
    "history": "cadence-history",
    "worker": "cadence-worker",
}
SERVICES = tuple(BINARIES)
ARMS = ("baseline", "compact")


def arm_order(repetition):
    return ARMS if repetition % 2 == 0 else ARMS[::-1]
MEMORY_MIB = {"frontend": 192, "matching": 192, "history": 384, "worker": 128, "mysql": 1024}
CPU_QUOTA = {**dict.fromkeys(SERVICES, 2.0), "mysql": 1.5}
PROCESS_NAMES = ("cadence-server-", "cadence-server-real", "cadence-server", "cadence-history", "cadence-worker", "mysqld")


def cpu_list(spec):
    cpus = set()
    for item in spec.split(","):
        first, separator, last = item.partition("-")
        cpus.update(range(int(first), int(last if separator else first) + 1))
    return cpus


def envelope():
    allowed = sorted(os.sched_getaffinity(0))
    if len(allowed) < 3:
        raise RuntimeError("need two server CPUs and at least one other CPU for the SDK and sampler")
    server, driver = allowed[:2], allowed[2:]
    return {
        "server_cpus": ",".join(map(str, server)),
        "driver_cpus": ",".join(map(str, driver)),
        "memory_cap_mib": MEMORY_MIB,
        "aggregate_memory_cap_mib": sum(MEMORY_MIB.values()),
        "cpu_quota": CPU_QUOTA,
        "swap_cap_bytes": 0,
    }


def compose_limit(name, limits):
    memory = MEMORY_MIB[name]
    return (f"  {name}:\n    mem_limit: {memory}m\n    memswap_limit: {memory}m\n"
            f"    cpus: {CPU_QUOTA[name]}\n    cpuset: \"{limits['server_cpus']}\"\n    pids_limit: 2048\n")


def inspect_runtime(containers, limits, after=False):
    runtime = {}
    for role, container in containers.items():
        data = json.loads(subprocess.check_output(["docker", "inspect", container], text=True))[0]
        entries = subprocess.check_output(["docker", "top", container, "-eo", "pid,comm"], text=True)
        pids = [int(pid) for pid, command in (line.split() for line in entries.splitlines()[1:])
                if command in PROCESS_NAMES]
        if len(pids) != 1:
            raise RuntimeError(f"{role}: expected one Cadence or MySQL process, got {entries!r}")
        pid = pids[0]
        status = process_status(pid)
        group = parse_cgroups(Path(f"/proc/{pid}/cgroup").read_text().splitlines())
        cgroup = Path("/sys/fs/cgroup") / group[""]
        cpuset = (cgroup / "cpuset.cpus.effective").read_text().strip()
        cpu_max = (cgroup / "cpu.max").read_text().strip()
        quota, period = map(int, cpu_max.split())
        memory_max = int((cgroup / "memory.max").read_text())
        swap_max = int((cgroup / "memory.swap.max").read_text())
        events = dict(line.split() for line in (cgroup / "memory.events").read_text().splitlines())
        worker_override = [item for item in data["Config"]["Env"] if item.startswith("TOKIO_WORKER_THREADS=")]
        if role != "mysql" and worker_override:
            raise RuntimeError(f"{role}: unexpected Tokio override {worker_override}")
        if not (cpu_list(cpuset) == cpu_list(status["cpus_allowed"]) == cpu_list(limits["server_cpus"])
                and quota / period == CPU_QUOTA[role]
                and memory_max == MEMORY_MIB[role] * 1024**2 and swap_max == 0
                and data["HostConfig"]["PidsLimit"] == 2048
                and int(events["oom"]) == int(events["oom_kill"]) == 0
                and not data["State"]["OOMKilled"] and data["RestartCount"] == 0):
            raise RuntimeError(f"{role}: cgroup limits or service health do not match the low-end envelope")
        runtime[role] = {
            "container": data["Name"].lstrip("/"), "container_id": container, "image_id": data["Image"],
            "process": status, "cgroup": str(cgroup), "cpuset_cpus_effective": cpuset,
            "cpu_max": cpu_max, "memory_max": memory_max, "swap_max": swap_max,
            "memory_events": events, "tokio_worker_override": worker_override,
        }
    sql = ("SELECT @@version, @@innodb_flush_log_at_trx_commit, @@sync_binlog, @@log_bin; "
           "SELECT CONNECTION_TYPE, COUNT(*) FROM performance_schema.threads "
           "WHERE PROCESSLIST_ID != CONNECTION_ID() AND PROCESSLIST_USER = 'root' GROUP BY CONNECTION_TYPE; "
           "SHOW GLOBAL STATUS WHERE Variable_name IN "
           "('Bytes_sent','Bytes_received','Com_stmt_prepare','Com_stmt_execute','Com_commit','Connections','Innodb_os_log_fsyncs');")
    lines = subprocess.check_output(["docker", "exec", "-e", "MYSQL_PWD=root", containers["mysql"],
                                     "mysql", "-uroot", "-BN", "-e", sql], text=True).splitlines()
    version, flush, sync, log = lines[0].split("\t")
    counters = dict(line.split("\t") for line in lines[1:])
    transports = {key: int(counters.pop(key)) for key in ("TCP/IP", "SSL/TLS", "Socket") if key in counters}
    if (flush, sync, log) != ("1", "1", "1") or transports.get("Socket") or (after and not transports):
        raise RuntimeError(f"expected stock MySQL durability and TCP Cadence sessions, got {lines!r}")
    return {"runtime": runtime, "mysql": {
        "version": version, "durability": [int(flush), int(sync), int(log)], "session_transports": transports,
        "status": {key: int(value) for key, value in counters.items()},
    }}


class ImagePair:
    def __init__(self, out, service_images):
        self.compose = None
        self.mysql_image = None
        self.mysql_volumes = set()
        self.images = {}
        for arm in ARMS:
            image = service_images[arm]["history"]
            image_id = subprocess.check_output(
                ["docker", "image", "inspect", "--format", "{{.Id}}", image], text=True).strip()
            hashes = dict(line.split()[::-1] for line in
                          (out.parent / f"{arm}-binary.sha256").read_text().splitlines())
            self.images[arm] = {"id": image_id, "binary_sha256": hashes}
            if set(hashes) != set(BINARIES.values()) or len(set(hashes.values())) != (1 if arm == "compact" else 3):
                raise RuntimeError(f"{arm}: unexpected role executable manifest {hashes}")

    def check_compose(self, arm, config):
        # The service image tags are the only intended difference in Compose.
        for role in SERVICES:
            del config["services"][role]["image"]
        if self.compose is None:
            self.compose = config
        elif config != self.compose:
            raise RuntimeError(f"{arm}: resolved Compose settings differ outside the service image tags")

    def check_runtime(self, arm, before, db):
        if self.mysql_image is None:
            self.mysql_image = db["Image"]
        if db["Image"] != self.mysql_image:
            raise RuntimeError("MySQL image changed between cells")
        volumes = [m["Name"] for m in db["Mounts"]
                   if m["Type"] == "volume" and m["Destination"] == "/var/lib/mysql"]
        if len(volumes) != 1 or volumes[0] in self.mysql_volumes:
            raise RuntimeError("each cell needs a fresh MySQL volume")
        self.mysql_volumes.add(volumes[0])
        expected = self.images[arm]
        for role, binary in BINARIES.items():
            state = before["runtime"][role]
            pid = state["process"]["pid"]
            digest = subprocess.check_output(
                ["sudo", "-n", "sha256sum", f"/proc/{pid}/exe"], text=True).split()[0]
            if state["image_id"] != expected["id"] or digest != expected["binary_sha256"][binary]:
                raise RuntimeError(f"{arm} {role}: unexpected running image or executable")
            state["binary_sha256"] = digest


def load_json(out, stem):
    return json.loads((out / f"{stem}.json").read_text())


def write_report(out, repetitions, concurrency, image_pair):
    cells = []
    for rep in range(repetitions):
        for arm in arm_order(rep):
            arm_id = f"{rep:02d}-{arm}"
            before = load_json(out, f"low-end-before-{arm_id}")
            after = load_json(out, f"low-end-after-{arm_id}")
            names = {role: state["container"] for role, state in before["runtime"].items()}
            for role, state in before["runtime"].items():
                end = after["runtime"][role]
                if (state["container_id"], state["process"]["pid"]) != (end["container_id"], end["process"]["pid"]):
                    raise RuntimeError(f"{role} was replaced in {arm_id}")
            for conc in concurrency:
                lane = f"{arm_id}-c{conc}"
                result = load_json(out, f"result-{lane}")
                samples = load_json(out, f"result-{lane}-samples")
                resources = load_json(out, f"resources-{lane}")
                success = result["successful"]
                if success != result["requests"] or result["failed"] or result["errors"] or len(samples) != success:
                    raise RuntimeError(f"SDK output incomplete for {lane}")
                ends = sorted(item["start_unix_nano"] + round(item["latency_ms"] * 1e6) for item in samples)
                low, high = success // 4, 3 * success // 4
                middle = (high - low) * 1e9 / (ends[high] - ends[low])
                cpu = {role: resources["containers"][name]["cpu_seconds"] * 1000 / success
                       for role, name in names.items()}
                processes = {role: resources["processes"][name] for role, name in names.items()}
                user, system, rss = (out / f"driver-{lane}.time").read_text().split()
                cells.append({
                    "pair": rep + 1, "arm": arm, "concurrency": conc,
                    "binary_sha256": {role: before["runtime"][role]["binary_sha256"] for role in SERVICES},
                    "successful": success, "failed": result["failed"], "elapsed_seconds": result["elapsed_seconds"],
                    "workflows_per_second": result["successful_workflows_per_second"],
                    "middle_half_workflows_per_second": middle, "latency_ms": result["latency_ms"],
                    "cpu_ms_per_success": cpu, "total_cpu_ms_per_success": sum(cpu.values()),
                    "peak_total_sampled_cgroup_memory_bytes": resources["peak_total_sampled_cgroup_memory_bytes"],
                    "peak_cgroup_memory_bytes": {role: resources["containers"][name]["peak_cgroup_memory_bytes"]
                                                 for role, name in names.items()},
                    "processes": processes,
                    "driver_whole_process": {"cpu_seconds": float(user) + float(system), "peak_rss_bytes": int(rss) * 1024},
                })
    evidence = {
        "host": load_json(out, "host"), "sources": (out / "source.txt").read_text(),
        "images": image_pair.images, "mysql_image": image_pair.mysql_image,
        "mysql_volume_names": sorted(image_pair.mysql_volumes),
        "driver_sha256": (out.parent / "drivers.sha256").read_text(),
        "cells": cells,
    }
    (out / "low-end-report.json").write_text(json.dumps(evidence, indent=2) + "\n")
    rows = ["## Two-CPU all-Rust MySQL SDK comparison",
            "| Pair | Arm | c | Success/fail | Full/middle wf/s | p95/p99 ms | CPU ms/success | Stack peak MiB | History RSS MiB |",
            "|---|---|---:|---:|---:|---:|---:|---:|---:|"]
    for cell in cells:
        tail = cell["latency_ms"]
        history = cell["processes"]["history"]
        rows.append(f"| {cell['pair']} | {cell['arm']} | {cell['concurrency']} | {cell['successful']}/{cell['failed']} | "
                    f"{cell['workflows_per_second']:.2f}/{cell['middle_half_workflows_per_second']:.2f} | "
                    f"{tail['p95']:.0f}/{tail['p99']:.0f} | {cell['total_cpu_ms_per_success']:.2f} | "
                    f"{cell['peak_total_sampled_cgroup_memory_bytes'] / 1024**2:.1f} | "
                    f"{history['peak_sampled_rss_bytes'] / 1024**2:.1f} |")
    (out / "low-end-report.md").write_text("\n".join(rows) + "\n")
