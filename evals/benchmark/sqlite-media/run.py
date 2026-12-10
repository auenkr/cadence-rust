#!/usr/bin/env python3
"""Paired SDK measurements of SQLite WAL/FULL on ext4 and bounded tmpfs."""
import argparse
from contextlib import closing, suppress
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "evals/benchmark/paired"))
from collect_resources import extra_snapshot, parse_cgroups, snapshot

MIB = 1024**2
TMPFS_MIB = 256
ROLES = {
    "frontend": ("cadence-server-real", 192),
    "history": ("cadence-history", 384),
    "matching": ("cadence-server-real", 192),
    "worker": ("cadence-worker", 128),
}
DBS = {"cadence": "cadence.db", "visibility": "cadence_visibility.db"}
IMAGE = "cadence-rust:ci"
PROJECT = "sqlite-media-wait"
CLIENT_PORT = 7933


def output(*args):
    return subprocess.check_output(args, text=True).strip()


def save(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")


def wait_until(condition, seconds):
    deadline = time.monotonic() + seconds
    while not condition():
        if time.monotonic() >= deadline:
            raise RuntimeError(f"timed out after {seconds}s awaiting {condition}")
        time.sleep(0.1)


def digest_live(pid):
    return output("sudo", "-n", "sha256sum", f"/proc/{pid}/exe").split()[0]


def find_mount(path):
    return json.loads(output("findmnt", "-J", "-T", path, "-o", "TARGET,SOURCE,FSTYPE,OPTIONS"))["filesystems"][0]


def counters(path):
    return dict((key, int(value)) for key, value in (line.split() for line in path.read_text().splitlines()))


def optional_text(path):
    return path.read_text().strip() if path.is_file() else None


def filesystem_usage(path):
    stat = os.statvfs(path)
    return {"used_bytes": (stat.f_blocks - stat.f_bfree) * stat.f_frsize,
            "capacity_bytes": stat.f_blocks * stat.f_frsize}


def block_stats(path):
    device = Path(output("findmnt", "-nro", "SOURCE", "-T", path))
    if not device.is_block_device():
        return {}
    names = {device.name}
    parent = output("lsblk", "-ndo", "PKNAME", device)
    if parent:
        names.add(parent)
    return {name: optional_text(Path("/sys/class/block") / name / "stat") for name in sorted(names)}


def cgroup_for(pid):
    entries = Path(f"/proc/{pid}/cgroup").read_text().splitlines()
    return Path("/sys/fs/cgroup") / parse_cgroups(entries)[""]


def cmdline(pid):
    return Path(f"/proc/{pid}/cmdline").read_bytes().decode(errors="replace").split("\0")[:-1]


class Cell:
    def __init__(self, out, data, bundle, stack_cpus, driver_cpus, diagnostic):
        self.out, self.data, self.bundle = out, data, bundle
        self.stack_cpus, self.driver_cpus, self.diagnostic = stack_cpus, driver_cpus, diagnostic
        self.cli = bundle / "cadence"
        self.expected = {Path(name).name: digest for digest, name in
                         (line.split() for line in (bundle / "image-binaries.sha256").read_text().splitlines())}
        self.compose = ["docker", "compose", "-p", PROJECT, "-f", str(out / "compose.json")]

    def run(self, args, name, check=True, timeout=240):
        args = list(map(str, args))
        with (self.out / "commands.jsonl").open("a") as log:
            log.write(json.dumps(args) + "\n")
        with (self.out / f"{name}.log").open("w") as log:
            return subprocess.run(args, stdout=log, stderr=subprocess.STDOUT, check=check, timeout=timeout)

    def make_schema(self):
        os.chmod(self.data, 0o777)  # The image and schema tool use UID 1000.
        for store, filename in DBS.items():
            tool = ["docker", "run", "--rm", "--memory", "128m", "--memory-swap", "128m",
                    "--cpus", "0.5", "--pids-limit", "64", "--network", "none",
                    "-v", f"{self.data}:/cadence-data", "-w", "/cadence-data",
                    "--entrypoint", "cadence-sql-tool", IMAGE, "-pl", "sqlite", "--db", filename]
            self.run(tool + ["setup", "-v", "0.0"], f"init-{store}")
            self.run(tool + ["update-schema", "-d", f"/etc/cadence/schema/sqlite/{store}/versioned"],
                     f"schema-{store}")

    def setup(self):
        self.make_schema()
        # Match the existing low-end SQLite harness: four separate services,
        # four History shards, a one-connection pool, stock dynamic config.
        base = (ROOT / "go/docker/config_template.yaml").read_text()
        before, _, remainder = base.partition("\npersistence:\n")
        _, boundary, after = remainder.partition("\nringpop:\n")
        if not boundary:
            raise RuntimeError("cannot locate persistence in the stock configuration template")
        persistence = """
persistence:
    numHistoryShards: 4
    defaultStore: default
    visibilityStore: visibility
    datastores:
"""
        for name, filename in zip(("default", "visibility"), DBS.values()):
            persistence += f"""        {name}:
            sql:
                pluginName: sqlite
                databaseName: /cadence-data/{filename}
                maxConns: 1
                maxIdleConns: 1
"""
        template = self.out / "config_template.yaml"
        template.write_text(before + persistence + boundary + after)
        services = {}
        for role, (_, memory) in ROLES.items():
            service = {
                "image": IMAGE,
                "environment": {
                    "SERVICES": role,
                    "CADENCE_AUTO_SETUP": "false",
                    "DYNAMIC_CONFIG_FILE_PATH": "dynamicconfig/development.yaml",
                    "PRIMARY_FRONTEND_SERVICE": "frontend",
                    "RINGPOP_SEEDS": "frontend:7933,history:7934,matching:7935,worker:7939",
                },
                "volumes": [f"{self.data}:/cadence-data", f"{template}:/etc/cadence/config_template.yaml:ro"],
                "mem_limit": f"{memory}m", "memswap_limit": f"{memory}m",
                "cpus": 2, "pids_limit": 2048, "cpuset": ",".join(map(str, self.stack_cpus)),
            }
            if role == "history":
                service["healthcheck"] = {"test": ["CMD", "bash", "-c", "echo > /dev/tcp/$$(hostname -i)/7934"],
                                          "interval": "5s", "retries": 60}
            else:
                service["depends_on"] = {"history": {"condition": "service_healthy"}}
            if role == "frontend":
                service["ports"] = ["7933:7933", "7833:7833"]
            services[role] = service
        save(self.out / "compose.json", {"services": services})

    def launch(self, phase):
        self.run(self.compose + ["up", "-d", "--wait", "--wait-timeout", "180"], f"{phase}-up")
        def listening():
            try:
                with socket.create_connection(("127.0.0.1", CLIENT_PORT), timeout=1):
                    return True
            except OSError:
                return False
        wait_until(listening, 60)
        return self.verify(phase)

    def verify(self, phase):
        identities, cgroups = {}, {}
        for role, (expected_exe, memory) in ROLES.items():
            container = output(*self.compose, "ps", "-q", role)
            state = json.loads(output("docker", "inspect", container))[0]
            group = cgroup_for(state["State"]["Pid"])
            def selected_processes():
                result = []
                for pid in (group / "cgroup.procs").read_text().split():
                    with suppress(FileNotFoundError):
                        if Path(f"/proc/{pid}/comm").read_text().strip() == expected_exe[:15]:
                            result.append(int(pid))
                return result
            wait_until(lambda: len(selected_processes()) == 1, 30)
            pid, = selected_processes()
            digest = digest_live(pid)
            fields = {name: (group / name).read_text().strip() for name in
                      ("cpuset.cpus.effective", "cpu.max", "memory.max", "memory.swap.max",
                       "pids.max", "memory.events", "memory.peak")}
            quota, period = map(int, fields["cpu.max"].split())
            mountinfo = output("sudo", "-n", "cat", f"/proc/{pid}/mountinfo")
            mountline, = [line for line in mountinfo.splitlines() if line.split()[4] == "/cadence-data"]
            host_mount = find_mount(self.data)
            configured_mount, = [mount for mount in state["Mounts"] if mount["Destination"] == "/cadence-data"]
            if (digest != self.expected[expected_exe]
                    or state["Image"] != (self.bundle / "rust-image.txt").read_text().strip()
                    or configured_mount["Source"] != str(self.data)
                    or mountline.split(" - ", 1)[1].split()[0] != host_mount["fstype"]
                    or os.sched_getaffinity(pid) != set(self.stack_cpus) or quota != 2 * period
                    or int(fields["memory.max"]) != memory * MIB or fields["memory.swap.max"] != "0"
                    or fields["pids.max"] != "2048" or state["State"]["OOMKilled"]
                    or state["RestartCount"] or counters(group / "memory.events")["oom"]):
                raise RuntimeError(f"live runtime or resource mismatch for {role}: {fields}, {state['State']}")
            # Bundled SQLite is built FULL (2) by default for WAL. Source audit
            # verifies the production connection constructors leave it alone.
            has_full = subprocess.run(["sudo", "-n", "grep", "-aq", "DEFAULT_WAL_SYNCHRONOUS=2",
                                       f"/proc/{pid}/exe"]).returncode == 0
            if role != "worker" and not has_full:
                raise RuntimeError(f"WAL default FULL missing from live {role}")
            identities[role] = {"pid": pid, "sha256": digest, "container": container,
                                "image": state["Image"], "args": cmdline(pid),
                                "sqlite_wal_default_is_full": has_full, "mountinfo": mountline,
                                "mount": host_mount, "cgroup": str(group), **fields}
            cgroups[role] = (group, "v2")
        save(self.out / f"{phase}-runtime.json", identities)
        return identities, cgroups

    def databases(self, phase):
        results = {}
        for name in DBS.values():
            path = self.data / name
            with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as conn:
                journal, = conn.execute("PRAGMA journal_mode").fetchone()
                schema, = conn.execute("SELECT curr_version FROM schema_version").fetchone()
            if journal != "wal" or schema == "0.0":
                raise RuntimeError(f"unexpected database state {name}: {journal}, {schema}")
            info = path.stat()
            results[name] = {"journal": journal, "schema": schema, "dev": info.st_dev,
                             "inode": info.st_ino}
        save(self.out / f"{phase}-databases.json", results)
        return results

    def cli_args(self, *args):
        return ["taskset", "-c", ",".join(map(str, self.driver_cpus)), str(self.cli),
                "--address", "127.0.0.1:7833", "--transport", "grpc", "--domain", "benchmark", *args]

    def register(self):
        def ready():
            return (self.run(self.cli_args("domain", "register", "--rd", "1"), "domain",
                             check=False, timeout=20).returncode == 0
                    or self.run(self.cli_args("domain", "describe"), "describe",
                                check=False, timeout=20).returncode == 0)
        wait_until(ready, 90)

    def recovery(self, identities, old_databases, activities):
        samples = json.loads((self.out / "sdk-samples.json").read_text())
        sample = samples[-1]
        def read_history(phase):
            path = self.out / f"{phase}-history.json"
            args = self.cli_args("workflow", "show", "--wid", sample["workflow_id"],
                                 "--rid", sample["run_id"], "--output_filename", str(path))
            wait_until(lambda: self.run(args, phase, check=False, timeout=20).returncode == 0, 90)
            history = json.loads(path.read_text())
            events = history["events"] if isinstance(history, dict) else history
            kinds = [next(value for key, value in event.items() if key.lower() == "eventtype")
                     for event in events]
            if kinds[-1] != "WorkflowExecutionCompleted" or kinds.count("ActivityTaskCompleted") != activities:
                raise RuntimeError(f"SDK sample has unexpected completion history in {phase}: {kinds}")
            return history
        before = read_history("before-kill")
        self.run(["docker", "kill", "--signal", "KILL", *(r["container"] for r in identities.values())],
                 "sigkill")
        crashed = {role: json.loads(output("docker", "inspect", "--format", "{{json .State}}", info["container"]))
                   for role, info in identities.items()}
        save(self.out / "crashed-state.json", crashed)
        if any(state["Running"] or state["OOMKilled"] or state["ExitCode"] != 137 for state in crashed.values()):
            raise RuntimeError("expected SIGKILL of all four services")
        recovered, _ = self.launch("recovered")
        if any(recovered[r]["pid"] == identities[r]["pid"] for r in ROLES):
            raise RuntimeError("recovery did not restart every service")
        if self.databases("recovered") != old_databases or read_history("after-kill") != before:
            raise RuntimeError("completed history or database identity changed across process crash")

    def close(self):
        if (self.out / "compose.json").exists():
            self.run(self.compose + ["logs", "--no-color", "--tail", "120"], "services", check=False)
            self.run(self.compose + ["down", "-v", "--remove-orphans"], "down")


def sdk_stat(pid):
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return {name: int(fields[index]) for name, index in (("user_ticks", 11), ("system_ticks", 12))}


def sample(cell, cgroups, sdk_pid, tmpfs):
    groups = {}
    for name, (path, _) in cgroups.items():
        groups[name] = int(counters(path / "memory.stat")["shmem"])
    with suppress(FileNotFoundError, ProcessLookupError):
        sdk = sdk_stat(sdk_pid)
        return {"monotonic_ns": time.monotonic_ns(), "sdk": sdk,
            "cgroups": snapshot(cgroups), "shmem_bytes": groups,
            "tmpfs_bytes": filesystem_usage(cell.data)["used_bytes"] if tmpfs else 0}
    return None


def start_profiles(cell, identities):
    pids = [identities[role]["pid"] for role in ROLES]
    program = (Path(__file__).parent / "waits.bt").read_text()
    configured = cell.out / "waits.bt"
    configured.write_text(program.replace("__TARGETS__", " || ".join(f"pid == {pid}" for pid in pids)))
    processes = {}
    if cell.diagnostic == "waits":
        with (cell.out / "waits.log").open("w") as log:
            processes["waits"] = subprocess.Popen(
                ["sudo", "-n", "stdbuf", "-oL", "-eL", "bpftrace", str(configured)],
                stdout=log, stderr=subprocess.STDOUT)
        wait_until(lambda: processes["waits"].poll() is not None or
                   "WAITS_READY" in (cell.out / "waits.log").read_text(), 20)
        if processes["waits"].poll() is not None:
            raise RuntimeError("the wait observer failed; see waits.log")
    if cell.diagnostic == "perf" and shutil.which("perf"):
        with (cell.out / "perf.log").open("w") as log:
            processes["perf"] = subprocess.Popen(
                ["sudo", "-n", "perf", "record", "-e", "cpu-clock", "-F", "97",
                 "--call-graph", "dwarf,4096", "-m", "128", "-p", ",".join(map(str, pids)),
                 "-o", str(cell.out / "perf.data")], stdout=log, stderr=subprocess.STDOUT)
        time.sleep(0.5)
    return processes


def stop_profiles(cell, processes):
    exits = {}
    for name, proc in processes.items():
        if proc.poll() is None:
            proc.send_signal(signal.SIGINT)
        exits[name] = proc.wait(timeout=30)
    save(cell.out / "profile-exit.json", exits)
    if "waits" in exits and "@calls[" not in (cell.out / "waits.log").read_text():
        raise RuntimeError("the wait observer produced no syscall data; see waits.log")
    data = cell.out / "perf.data"
    if not data.exists():
        return
    try:
        if data.stat().st_size > 0:
            report = ["sudo", "-n", "perf", "report", "--stdio", "-s", "pid,dso,symbol", "-i", data]
            cell.run(report + ["--header", "--no-children", "--percent-limit", "0.1"], "perf-self", check=False)
            cell.run(report + ["--children", "--percent-limit", "0.8"], "perf-children", check=False)
            status = cell.run(["sudo", "-n", "perf", "script", "-i", data,
                               "-F", "pid,tid,event,ip,sym,dso,period"], "perf-stacks", check=False)
            if status.returncode == 0:
                subprocess.run(["gzip", "-n", cell.out / "perf-stacks.log"], check=True)
    finally:
        data.unlink()


def benchmark(cell, shape, identities, groups, tmpfs, requests, concurrency):
    marks = {name: cell.out / name for name in ("start", "ready", "end")}
    args = ["taskset", "-c", ",".join(map(str, cell.driver_cpus)), str(cell.bundle / "cadence-benchmark"),
            "-endpoint", f"127.0.0.1:{CLIENT_PORT}", "-domain", "benchmark", "-label", shape,
            "-shape", shape, "-payload-bytes", "1024", "-sticky=false", "-concurrency", str(concurrency),
            "-warmup", "200" if shape == "echo" else "100", "-requests", str(requests),
            "-measurement-start-file", str(marks["start"]), "-collector-ready-file", str(marks["ready"]),
            "-measurement-end-file", str(marks["end"]), "-output", str(cell.out / "sdk.json")]
    save(cell.out / "sdk-command.json", args)
    env = {**os.environ, "GOMAXPROCS": str(len(cell.driver_cpus))}
    profiles = {}
    with (cell.out / "sdk.log").open("w") as log:
        sdk = subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT, env=env)
        try:
            wait_until(lambda: marks["start"].exists() or sdk.poll() is not None, 180)
            if sdk.poll() is not None or marks["end"].exists():
                raise RuntimeError("SDK exited before measurement")
            driver = {"pid": sdk.pid, "sha256": digest_live(sdk.pid),
                      "affinity": sorted(os.sched_getaffinity(sdk.pid)), "cgroup": str(cgroup_for(sdk.pid)),
                      "GOMAXPROCS": env["GOMAXPROCS"], "clock_ticks_per_sec": os.sysconf("SC_CLK_TCK")}
            if driver["sha256"] != (cell.bundle / "driver.sha256").read_text().split()[0] or (
                    driver["affinity"] != cell.driver_cpus):
                raise RuntimeError(f"unverified live driver: {driver}")
            save(cell.out / "driver.json", driver)
            if cell.diagnostic:
                profiles = start_profiles(cell, identities)
            first = extra_snapshot(groups)
            device_before = block_stats(cell.data) if not tmpfs else {}
            initial = sample(cell, groups, sdk.pid, tmpfs)
            if initial is None:
                raise RuntimeError("SDK exited before baseline")
            timeline = [initial]
            marks["ready"].touch()
            deadline = time.monotonic() + 600
            with (cell.out / "usage.jsonl").open("w") as usage:
                usage.write(json.dumps(timeline[0]) + "\n")
                while not marks["end"].exists() and sdk.poll() is None:
                    time.sleep(0.05)
                    if (row := sample(cell, groups, sdk.pid, tmpfs)) is not None:
                        timeline.append(row)
                        usage.write(json.dumps(row) + "\n")
                    if time.monotonic() >= deadline:
                        raise RuntimeError("SDK measurement budget exceeded")
            last = extra_snapshot(groups)
            device_after = block_stats(cell.data) if not tmpfs else {}
            if profiles:
                running, profiles = profiles, {}
                stop_profiles(cell, running)
            if sdk.wait(timeout=180):
                raise RuntimeError("SDK run failed; see sdk.log")
        finally:
            if profiles:
                stop_profiles(cell, profiles)
            if sdk.poll() is None:
                sdk.kill()
                sdk.wait()
    result = json.loads((cell.out / "sdk.json").read_text())
    if result["successful"] != requests or result["failed"]:
        raise RuntimeError(f"{cell.out.name} did not complete all requests")
    save(cell.out / "cpu-counters.json", {"before": first, "after": last})
    save(cell.out / "block-stats.json", {"before": device_before, "after": device_after})
    cpu = {name: {key: (last[name][f"{key}_usec"] - first[name][f"{key}_usec"]) / requests / 1000
                  for key in ("usage", "user", "system")} for name in ROLES}
    stack_cost = sum(role["usage"] for role in cpu.values())
    sdk_seconds = sum(timeline[-1]["sdk"][k] - timeline[0]["sdk"][k] for k in timeline[0]["sdk"]) / driver["clock_ticks_per_sec"]
    sdk_cpu_share = sdk_seconds / result["elapsed_seconds"] / len(cell.driver_cpus)
    highwater = {name: int((path / "memory.peak").read_text()) for name, (path, _) in groups.items()}
    if any(counters(path / "memory.events")["max"] for path, _ in groups.values()):
        raise RuntimeError("a service experienced memory limit pressure")
    peak_tmpfs = max(row["tmpfs_bytes"] for row in timeline)
    if peak_tmpfs >= 0.9 * TMPFS_MIB * MIB:
        raise RuntimeError("tmpfs is too close to its capacity")
    if sdk_cpu_share >= 0.8:
        raise RuntimeError(f"SDK CPU lacks measured headroom: {sdk_cpu_share:.2%}")
    samples = json.loads((cell.out / "sdk-samples.json").read_text())
    finishes = sorted(s["start_unix_nano"] + s["latency_ms"] * 1e6 for s in samples)
    lower, upper = requests // 4, (requests * 3) // 4
    return {
        "cell": cell.out.name, "shape": shape, "requests": requests, "failed": result["failed"],
        "wp_s": result["successful_workflows_per_second"], "latency_ms": result["latency_ms"],
        "middle_half_wp_s": (upper - lower) * 1e9 / (finishes[upper] - finishes[lower]),
        "stack_cpu_ms": stack_cost, "cpu_ms": cpu, "stack_cpu_ceiling_at_observed_cost": 2000 / stack_cost,
        "stack_cpu_cores": stack_cost * result["successful_workflows_per_second"] / 1000,
        "sdk_cpu_ms": sdk_seconds * 1000 / requests, "sdk_cpu_share": sdk_cpu_share,
        "peak_cgroup_bytes": highwater, "peak_tmpfs_bytes": peak_tmpfs,
        "peak_stack_bytes": max(sum(cg["memory_bytes"] for cg in row["cgroups"].values()) for row in timeline),
        "peak_stack_plus_tmpfs_upper_bound_bytes": max(
            sum(cg["memory_bytes"] for cg in row["cgroups"].values()) + row["tmpfs_bytes"] for row in timeline),
        "peak_stack_excluding_shmem_plus_tmpfs_bytes": max(
            sum(cg["memory_bytes"] for cg in row["cgroups"].values())
            - sum(row["shmem_bytes"].values()) + row["tmpfs_bytes"] for row in timeline),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bundle", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--diagnostic", choices=("perf", "waits"))
    parser.add_argument("--smoke", action="store_true")
    args = parser.parse_args()
    cpus = sorted(os.sched_getaffinity(0))
    if len(cpus) < 4:
        raise RuntimeError("need two shared service CPUs and at least two other CPUs for SDK and sampling")
    os.sched_setaffinity(0, cpus[2:])
    args.out.mkdir(parents=True, exist_ok=True)
    summary = []
    with tempfile.TemporaryDirectory(prefix="sqlite-media-", dir=os.environ["RUNNER_TEMP"]) as work:
        work = Path(work)
        if find_mount(work)["fstype"] != "ext4":
            raise RuntimeError(f"ext4 baseline unavailable: {find_mount(work)}")
        ram = work / "ram"
        ram.mkdir()
        subprocess.run(["sudo", "-n", "mount", "-t", "tmpfs", "-o",
                        f"size={TMPFS_MIB}m,noswap,nodev,nosuid,noexec", "tmpfs", ram], check=True)
        try:
            mounted = find_mount(ram)
            if mounted["fstype"] != "tmpfs" or "noswap" not in mounted["options"].split(","):
                raise RuntimeError(f"unexpected diagnostic mount: {mounted}")
            save(args.out / "conditions.json", {"stack": cpus[:2], "driver": cpus[2:], "ext4": find_mount(work),
                 "tmpfs": mounted, "mount_budget_mib": TMPFS_MIB, "role_caps_mib": {r: v[1] for r, v in ROLES.items()},
                 "driver_cgroup": optional_text(cgroup_for(os.getpid()) / "cpu.max"),
                 "swaps": Path("/proc/swaps").read_text(), "host_memory": Path("/proc/meminfo").read_text()})
            shapes = [("echo", 6000), ("activities", 1800)]
            if args.diagnostic or args.smoke:
                shapes = [("echo", 6000 if args.diagnostic else 300)]
            orders = [("ext4", "tmpfs"), ("tmpfs", "ext4")]
            if args.diagnostic or args.smoke:
                orders = orders[:1]
            for shape, requests in shapes:
                for pair, order in enumerate(orders, 1):
                    for medium in order:
                        name = f"{shape}-{pair}-{medium}"
                        print(name, flush=True)
                        out = args.out / name
                        out.mkdir()
                        data = (ram if medium == "tmpfs" else work) / name
                        data.mkdir()
                        assert not any(data.iterdir()), f"expected fresh store: {data}"
                        cell = Cell(out, data, args.bundle, cpus[:2], cpus[2:], args.diagnostic)
                        try:
                            save(out / "filesystem.json", find_mount(data))
                            cell.setup()
                            identities, groups = cell.launch("initial")
                            cell.register()
                            original = cell.databases("initial")
                            result = benchmark(cell, shape, identities, groups, medium == "tmpfs", requests, 128)
                            cell.verify("measured")
                            if cell.databases("measured") != original:
                                raise RuntimeError("measurement changed database identity")
                            if not args.diagnostic:
                                cell.recovery(identities, original, 1 if shape == "echo" else 10)
                            summary.append(result)
                            save(args.out / "summary.json", summary)
                            print(json.dumps(result), flush=True)
                        finally:
                            cell.close()
                            subprocess.run(["sudo", "-n", "rm", "-rf", "--", data], check=True)
        finally:
            subprocess.run(["sudo", "-n", "umount", ram], check=True)


if __name__ == "__main__":
    main()
