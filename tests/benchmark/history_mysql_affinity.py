"""Opt-in History/MySQL topology experiment for the paired SDK runner."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess

SERVICES = ("frontend", "matching", "history", "worker")
RUST_IMAGE = "cadence-rust:ci"
MYSQL_IMAGE = "mysql:8.0"
COUNTERS = (
    "Bytes_sent", "Bytes_received", "Questions", "Com_stmt_prepare", "Com_stmt_execute",
    "Com_select", "Com_insert", "Com_update", "Com_delete", "Com_commit",
    "Innodb_os_log_fsyncs", "Innodb_log_writes", "Innodb_log_waits",
    "Innodb_data_fsyncs", "Innodb_row_lock_waits",
)
SETTINGS = {"innodb_flush_log_at_trx_commit": 1, "sync_binlog": 1, "log_bin": 1,
            "innodb_flush_log_at_timeout": 1, "general_log": 0}


def capture(*args):
    return subprocess.check_output(args, text=True).strip()


def write_json(path, data):
    path.write_text(json.dumps(data, indent=2) + "\n")


def parse_cpus(mask):
    cpus = set()
    for group in mask.split(","):
        if group:
            first, _, last = group.partition("-")
            cpus.update(range(int(first), int(last or first) + 1))
    return cpus


def cpu_list(cpus):
    return ",".join(map(str, sorted(cpus)))


def runner_topology():
    group = next(row[3:] for row in Path("/proc/self/cgroup").read_text().splitlines()
                 if row.startswith("0::"))
    cgroup = Path("/sys/fs/cgroup") / group.lstrip("/")
    return {
        "allowed": sorted(os.sched_getaffinity(0)),
        "lscpu": capture("lscpu"),
        "logical_topology": capture("lscpu", "-e=CPU,CORE,SOCKET,NODE,ONLINE"),
        "runner_cgroup": {name: (cgroup / name).read_text().strip()
                          for name in ("cpuset.cpus.effective", "cpu.max", "memory.max", "memory.swap.max")},
    }


def cpu_masks(allowed, rep, arm):
    reserved = sorted(allowed)[rep % len(allowed)]
    masks = dict.fromkeys((*SERVICES, "mysql"), allowed)
    if arm == "isolated":
        masks.update(history={reserved}, mysql=allowed - {reserved})
    return masks


def preflight(output):
    topology = runner_topology()
    write_json(output, topology)
    allowed = set(topology["allowed"])
    # A one-CPU History reservation must leave at least two CPUs eligible for
    # MySQL's 1.5-core quota. Fail before the long build if it cannot.
    if len(allowed) < 3:
        raise RuntimeError(f"need at least three allowed logical CPUs, found {sorted(allowed)}")
    for rep, arm in ((0, "control"), (0, "isolated"), (1, "isolated")):
        masks = cpu_masks(allowed, rep, arm)
        for mask in {cpu_list(masks[service]) for service in ("history", "mysql")}:
            effective = capture("docker", "run", "--rm", "--cpuset-cpus", mask, "--cpus", "0.5",
                                "--memory", "128m", "--memory-swap", "128m", "--pids-limit", "64",
                                "--entrypoint", "cat", MYSQL_IMAGE, "/sys/fs/cgroup/cpuset.cpus.effective")
            if parse_cpus(effective) != parse_cpus(mask):
                raise RuntimeError(f"Docker preflight cpuset {effective} does not match {mask}")


def history_pool_override(out):
    # Same default-store-only idle limit as the f337bf3de History SQL benchmark.
    template = capture("docker", "run", "--rm", "--memory", "128m", "--memory-swap", "128m",
                       "--cpus", "0.5", "--pids-limit", "64", "--entrypoint", "cat",
                       RUST_IMAGE, "/etc/cadence/config_template.yaml")
    head, mysql_marker, remainder = template.partition('{{- else if eq $db "mysql" }}')
    mysql, postgres_marker, tail = remainder.partition('{{- else if eq $db "postgres" }}')
    default, visibility_marker, visibility = mysql.partition("\n        visibility:\n")
    plugin = '                pluginName: "mysql"\n'
    if not all((mysql_marker, postgres_marker, visibility_marker)) or (
        "maxIdleConns:" in mysql or default.count(plugin) != 1 or visibility.count(plugin) != 1
    ):
        raise RuntimeError("expected the stock MySQL default and visibility template")
    config = out / "history-config-template.yaml"
    config.write_text(head + mysql_marker + default.replace(plugin, plugin + "                maxIdleConns: 20\n")
                      + visibility_marker + visibility + postgres_marker + tail + "\n")
    override = out / "history-pool-override.yaml"
    override.write_text(
        "services:\n  history:\n    environment:\n"
        "      CONFIG_TEMPLATE_PATH: /benchmark-config-template.yaml\n"
        f"    volumes:\n      - {config.resolve()}:/benchmark-config-template.yaml:ro\n"
    )
    return override


def mysql_status(database, output):
    keys = ",".join(f"'{key}'" for key in COUNTERS)
    settings = " UNION ALL ".join(f"SELECT '{key}', @@GLOBAL.{key}" for key in SETTINGS)
    raw = capture("docker", "exec", "-e", "MYSQL_PWD=root", database,
                  "mysql", "-uroot", "-BN", "-e",
                  f"SHOW GLOBAL STATUS WHERE Variable_name IN ({keys}); {settings}; SELECT 'version', @@version;")
    pairs = dict(row.split("\t") for row in raw.splitlines())
    data = {key: int(pairs[key]) for key in (*COUNTERS, *SETTINGS)}
    data["version"] = pairs["version"]
    write_json(output, data)
    if any(data[key] != expected for key, expected in SETTINGS.items()):
        raise RuntimeError(f"MySQL settings differ from stock durability: {data}")
    return data


class Affinity:
    def __init__(self, out):
        self.out = out
        self.topology = runner_topology()
        self.allowed = set(self.topology["allowed"])
        self.volumes = set()
        self.cells = {}
        self.images = {name: capture("docker", "image", "inspect", "--format", "{{.Id}}", name)
                       for name in (RUST_IMAGE, MYSQL_IMAGE)}
        self.driver_hashes = {name: self.hash_driver(name) for name in ("cadence-benchmark", "cadence-cli")}
        write_json(out / "topology.json", self.topology)

    def hash_driver(self, name):
        return hashlib.sha256((self.out.parent / name).read_bytes()).hexdigest()

    def override(self, rep, arm):
        masks = cpu_masks(self.allowed, rep, arm)
        path = self.out / f"affinity-{rep:02d}-{arm}.yaml"
        # Peers inherit the full parent cpuset in both arms.
        path.write_text("services:\n" + "".join(
            f'  {s}:\n    cpuset: "{cpu_list(masks[s])}"\n' for s in ("history", "mysql")
        ))
        return path

    def verify(self, rep, arm, identities, database):
        masks = cpu_masks(self.allowed, rep, arm)
        for name, digest in self.driver_hashes.items():
            if self.hash_driver(name) != digest:
                raise RuntimeError(f"{name} changed between cells")
        if os.sched_getaffinity(0) != self.allowed:
            raise RuntimeError("driver parent CPU eligibility changed")
        report = {}
        for service in (*SERVICES, "mysql"):
            ident = identities[service]
            cid = ident["Id"] if service == "mysql" else ident["container_id"]
            info = database if service == "mysql" else json.loads(capture("docker", "inspect", cid))[0]
            expected_image = self.images[MYSQL_IMAGE if service == "mysql" else RUST_IMAGE]
            if info["Image"] != expected_image:
                raise RuntimeError(f"{service} is running image {info['Image']}, expected {expected_image}")
            cgroup = {}
            for line in capture("docker", "exec", cid, "sh", "-ec", """
                for f in cpuset.cpus.effective cpu.max memory.max memory.swap.max pids.max; do
                    printf '%s ' "$f"
                    cat "/sys/fs/cgroup/$f"
                done
                grep '^Cpus_allowed_list:' /proc/1/status
                """).splitlines():
                name, value = line.split(maxsplit=1)
                cgroup[name] = value
            docker = {key: info["HostConfig"][key] for key in
                      ("CpusetCpus", "NanoCpus", "Memory", "MemorySwap", "PidsLimit")}
            expected_mask = cpu_list(masks[service]) if service in ("history", "mysql") else ""
            memory = (1800 if service == "mysql" else 1400) * 1024**2
            quota = 1.5 if service == "mysql" else 1.0
            budget, period = map(int, cgroup["cpu.max"].split())
            if (docker["CpusetCpus"] != expected_mask
                or parse_cpus(cgroup["cpuset.cpus.effective"]) != masks[service]
                or parse_cpus(cgroup["Cpus_allowed_list:"]) != masks[service]
                or docker["NanoCpus"] != quota * 10**9 or budget / period != quota
                or docker["Memory"] != memory or docker["MemorySwap"] != memory
                or int(cgroup["memory.max"]) != memory or cgroup["memory.swap.max"] != "0"
                or docker["PidsLimit"] != 2048 or cgroup["pids.max"] != "2048"):
                raise RuntimeError(f"{service}: unexpected limits/affinity {docker} {cgroup}; expected mask {masks[service]}")
            report[service] = {"container_id": cid, "container_name": info["Name"].lstrip("/"),
                               "pid": info["State"]["Pid"], "image_id": info["Image"],
                               "docker": docker, "cgroup": cgroup}
        volumes = [mount["Name"] for mount in database["Mounts"]
                   if mount["Type"] == "volume" and mount["Destination"] == "/var/lib/mysql"]
        if len(volumes) != 1 or volumes[0] in self.volumes:
            raise RuntimeError(f"MySQL data volume is missing or reused: {volumes}")
        self.volumes.add(volumes[0])
        report["mysql"]["data_volume"] = volumes[0]
        report["mysql"]["binary_sha256"] = capture("docker", "exec", database["Id"], "sh", "-ec",
                                                   'sha256sum "$(command -v mysqld)"')
        pool = capture("docker", "exec", report["history"]["container_id"], "awk",
                       "/^[[:space:]]*(databaseName|maxConns|maxIdleConns|maxConnLifetime):/",
                       "/etc/cadence/config/docker.yaml")
        if pool.count("maxIdleConns: 20") != 1:
            raise RuntimeError(f"expected History default-store idle 20: {pool}")
        report["history"]["rendered_pool_settings"] = pool
        write_json(self.out / f"limits-{rep:02d}-{arm}.json", report)
        return report

    def report_cell(self, key, result, resources, driver, limits, before, after):
        workload = json.loads(result.read_text())
        if (workload["successful"], workload["failed"], workload["warmup"]) != (6000, 0, 100):
            raise RuntimeError(f"{key}: expected 6,000 measured successes and zero errors")
        raw = json.loads(result.with_name(result.stem + "-samples.json").read_text())
        completions = sorted(s["start_unix_nano"] + round(s["latency_ms"] * 1e6) for s in raw)
        if len(completions) != 6000:
            raise RuntimeError(f"{key}: missing completion samples")
        first, last = len(completions) // 4, 3 * len(completions) // 4
        middle = (last - first) * 1e9 / (completions[last] - completions[first])
        delta = {name: after[name] - before[name] for name in COUNTERS}
        if any(value < 0 for value in delta.values()):
            raise RuntimeError(f"{key}: MySQL counters reset")
        if min(delta[name] for name in ("Com_stmt_execute", "Com_commit", "Innodb_os_log_fsyncs")) <= 0:
            raise RuntimeError(f"{key}: missing MySQL workflow traffic")
        self.cells[key] = {
            "limits": limits,
            "full_workflows_s": workload["successful_workflows_per_second"],
            "middle_half_workflows_s": middle,
            "latency_ms": workload["latency_ms"],
            "measured_seconds": workload["elapsed_seconds"],
            "successful": workload["successful"], "failed": workload["failed"], "errors": workload["errors"],
            "mysql_counter_delta": delta, "mysql_counters_per_start": {n: v / 6100 for n, v in delta.items()},
            "mysql_settings": {name: after[name] for name in (*SETTINGS, "version")},
            "resources": json.loads(resources.read_text()),
            "cgroup_extra": json.loads((self.out / f"cgroup-extra-{key}.json").read_text()),
            "driver": json.loads(driver.read_text()),
            "driver_allowed": (self.out / f"driver-cpus-{key}.txt").read_text().strip(),
        }
        if parse_cpus(self.cells[key]["driver_allowed"]) != self.allowed:
            raise RuntimeError(f"{key}: SDK driver CPU eligibility changed")
        write_json(self.out / "history-mysql-affinity.json", {
            "source": (self.out / "source.txt").read_text(),
            "topology": self.topology,
            "images": self.images,
            "rust_hashes": (self.out.parent / "rust-binary.sha256").read_text().splitlines(),
            "driver_hashes": self.driver_hashes, "cells": self.cells,
        })


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Check runner topology before building the A/B binaries")
    parser.add_argument("--preflight", required=True, type=Path)
    preflight(parser.parse_args().preflight)
