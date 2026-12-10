"""SQLite benchmark process, configuration and resource checks."""
import json
import os
from pathlib import Path
import signal
import sqlite3
import subprocess
import time
from contextlib import closing, contextmanager

import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "paired"))
from collect_resources import parse_cgroups

BINARIES = {
    "frontend": "cadence-server-real",
    "matching": "cadence-server-real",
    "history": "cadence-history",
    "worker": "cadence-worker",
}
SERVICES = tuple(BINARIES)
LOW_END_MEMORY_MIB = {"frontend": 192, "matching": 192, "history": 384, "worker": 128}


def low_end_cpus():
    allowed = sorted(os.sched_getaffinity(0))
    if len(allowed) < 3:
        raise RuntimeError("need two stack CPUs and at least one SDK and collector CPU")
    return allowed[:2], allowed[2:]


def set_low_end_compose(out, cpus):
    stack, _ = cpus
    path = out / "resources-low-end-sqlite.yaml"
    path.write_text("services:\n" + "".join(
        f"  {name}:\n    mem_limit: {memory}m\n    memswap_limit: {memory}m\n"
        "    cpus: 2.0\n    pids_limit: 2048\n"
        f'    cpuset: "{",".join(map(str, stack))}"\n'
        for name, memory in LOW_END_MEMORY_MIB.items()))
    return path


def check_low_end_cgroup(container, name, cpus):
    pid = container["State"]["Pid"]
    groups = parse_cgroups(Path(f"/proc/{pid}/cgroup").read_text().splitlines())
    cgroup = Path("/sys/fs/cgroup") / groups[""]
    cpuset = (cgroup / "cpuset.cpus.effective").read_text().strip()
    cpu_list = set()
    for entry in cpuset.split(","):
        start, sep, end = entry.partition("-")
        cpu_list.update(range(int(start), int(end if sep else start) + 1))
    quota, period = map(int, (cgroup / "cpu.max").read_text().split())
    events = dict(line.split() for line in (cgroup / "memory.events").read_text().splitlines())
    if (cpu_list != set(cpus[0]) or quota / period != 2.0
            or int((cgroup / "memory.max").read_text()) != LOW_END_MEMORY_MIB[name] * 1024**2
            or int((cgroup / "memory.swap.max").read_text()) != 0
            or container["HostConfig"]["PidsLimit"] != 2048
            or int(events["oom"]) or int(events["oom_kill"])
            or container["State"]["OOMKilled"] or container["RestartCount"]):
        raise RuntimeError(f"{name} does not match the constrained resource profile")
    return {"pid": pid, "cpu_quota": quota / period, "cpuset": cpuset, "memory_events": events}


def sqlite_environment(root, out, env, cpus, data, tag, run, split=False):
    data.chmod(0o777)  # The pinned schema tool and Cadence image run as UID 1000.
    for store in ("cadence", "visibility"):
        name = "cadence.db" if store == "cadence" else "cadence_visibility.db"
        tool = [
            "docker", "run", "--rm", "--memory", "128m", "--memory-swap", "128m",
            "--cpus", "0.5", "--pids-limit", "64", "--network", "none",
            "--volume", f"{data}:/cadence-data", "--workdir", "/cadence-data",
            "--entrypoint", "cadence-sql-tool", "cadence-go:ci",
            "-pl", "sqlite", "--db", name,
        ]
        run(tool + ["setup", "-v", "0.0"], f"sqlite-init-{tag}-{store}")
        run(tool + ["update-schema", "-d", f"/etc/cadence/schema/sqlite/{store}/versioned"],
            f"sqlite-schema-{tag}-{store}")
    if split:
        source = data / "cadence.db"
        target = data / "cadence_matching.db"
        with closing(sqlite3.connect(f"file:{source}?mode=ro", uri=True)) as combined:
            if any(combined.execute(f"SELECT EXISTS(SELECT 1 FROM {table})").fetchone()[0]
                   for table in ("task_lists", "tasks")):
                raise RuntimeError("split fixture requires empty combined task tables")
            tables = combined.execute(
                "SELECT sql FROM sqlite_master WHERE type='table' AND name IN ('tasks', 'task_lists')"
            ).fetchall()
        if len(tables) != 2 or target.exists():
            raise RuntimeError("split fixture requires two canonical task tables and a new destination")
        with closing(sqlite3.connect(target)) as matching:
            with matching:
                for (ddl,) in tables:
                    matching.execute(ddl)
        (data / ".matching-split-fixture").write_text("cadence matching split fixture v1\n")
    # The read-only host inspection can leave WAL sidecars owned by the
    # runner. SQLite requires the Cadence image user to write those sidecars.
    databases = sorted(data.glob("*.db*"))
    run(["sudo", "-n", "chown", "1000:1000", *databases], f"sqlite-owners-{tag}")
    run(["stat", "-c", "%n %u:%g %a", *databases], f"sqlite-file-modes-{tag}")
    template_path = "/etc/cadence/config_template.yaml"
    base = (root / "go/docker/config_template.yaml").read_text()
    before, _, remainder = base.partition("\npersistence:\n")
    _, boundary, after = remainder.partition("\nringpop:\n")
    if not boundary:
        raise RuntimeError("cannot locate SQLite persistence template section")
    persistence = """
persistence:
    numHistoryShards: 4
    defaultStore: default
    visibilityStore: visibility
    datastores:
        default:
            sql:
                pluginName: sqlite
                databaseName: /cadence-data/cadence.db
                maxConns: 1
                maxIdleConns: 1
        visibility:
            sql:
                pluginName: sqlite
                databaseName: /cadence-data/cadence_visibility.db
                maxConns: 1
                maxIdleConns: 1
"""
    template = out / "sqlite-config-template.yaml"
    template.write_text(before + persistence + boundary + after)
    compose = out / "sqlite-compose.yaml"
    compose.write_text("services:\n" + "".join(
        f"  {role}:\n    image: ${{CADENCE_IMAGE_{role.upper()}:-cadence-rust:ci}}\n"
        "    environment:\n"
        f"      SERVICES: {role}\n" +
        ("      CADENCE_EVAL_MATCHING_SQLITE_SPLIT: /cadence-data/.matching-split-fixture\n"
         if role == "matching" and split else "") +
        "      CADENCE_EVAL_SQLITE_DURABILITY: '1'\n"
        "      CADENCE_AUTO_SETUP: 'false'\n"
        "      DYNAMIC_CONFIG_FILE_PATH: dynamicconfig/development.yaml\n"
        "      PRIMARY_FRONTEND_SERVICE: frontend\n"
        "      RINGPOP_SEEDS: frontend:7933,history:7934,matching:7935,worker:7939\n"
        "    volumes:\n"
        f"      - {data}:/cadence-data\n"
        f"      - {template}:{template_path}:ro\n"
        + ('    healthcheck: { test: ["CMD", "bash", "-c", "echo > /dev/tcp/$$(hostname -i)/7934"],'
           ' interval: 5s, retries: 60 }\n' if role == "history" else
           '    depends_on: { history: { condition: service_healthy } }\n')
        + ('    ports: ["7933:7933", "7833:7833"]\n' if role == "frontend" else "")
        for role in SERVICES))
    limits = set_low_end_compose(out, cpus)
    return {**env, "COMPOSE_FILE": os.pathsep.join(map(str, (compose, limits)))}


def service_process_ids(identities):
    pids_by_role = {}
    for role in SERVICES:
        pid = inspect(identities[role]["container_id"])["State"]["Pid"]
        group = parse_cgroups(Path(f"/proc/{pid}/cgroup").read_text().splitlines())[""]
        pids = (Path("/sys/fs/cgroup") / group / "cgroup.procs").read_text().splitlines()
        # Linux truncates task names to 15 characters.
        candidates = [p for p in pids if Path(f"/proc/{p}/comm").read_text().strip() == BINARIES[role][:15]]
        if len(candidates) != 1:
            raise RuntimeError(f"expected one {BINARIES[role]} process for {role}, got {candidates}")
        pids_by_role[role] = int(candidates[0])
    return pids_by_role


def process_rss_high_water(identities):
    """Record each service process's lifetime peak RSS through the end of the cell."""
    high_water = {}
    for role, pid in service_process_ids(identities).items():
        status = Path(f"/proc/{pid}/status").read_text().splitlines()
        high_water[role] = int(next(line.split()[1] for line in status if line.startswith("VmHWM:"))) * 1024
    return high_water


@contextmanager
def trace_kernel(root, out, tag, identities):
    """Aggregate kernel sync and failed fcntl calls in a separate SDK cell."""
    filesystem = subprocess.check_output(
        ["findmnt", "-n", "-T", os.environ.get("TMPDIR") or "/tmp", "-o", "FSTYPE"],
        text=True,
    ).strip()
    if filesystem != "ext4":
        raise RuntimeError(f"SQLite kernel file attribution requires ext4; found {filesystem}")
    pids = service_process_ids(identities)
    directory = root / "evals/benchmark/matching-sqlite-split"
    template = (directory / "kernel.bt").read_text()
    program = out / f"kernel-{tag}.bt"
    program.write_text(template.replace("__TARGETS__", " || ".join(f"pid == {pid}" for pid in pids.values())))
    logfile = out / f"kernel-{tag}.log"
    with logfile.open("w") as logs:
        process = subprocess.Popen(
            ["sudo", "-n", "stdbuf", "-oL", "-eL", "bpftrace", str(program)],
            start_new_session=True, stdout=logs, stderr=subprocess.STDOUT,
        )
        started_ns = None
        try:
            deadline = time.monotonic() + 30
            while "SQLITE_KERNEL_READY" not in logfile.read_text():
                if process.poll() is not None or time.monotonic() >= deadline:
                    raise RuntimeError(f"kernel trace did not start; see {logfile}")
                time.sleep(0.2)
            started_ns = time.time_ns()
            yield
        finally:
            ended_ns = time.time_ns()
            if process.poll() is None:
                process.send_signal(signal.SIGINT)
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
            if started_ns is not None:
                (out / f"kernel-{tag}.json").write_text(json.dumps({
                    "pids": pids, "start_unix_nano": started_ns, "end_unix_nano": ended_ns,
                    "bpftrace_status": process.returncode,
                }, indent=2) + "\n")
    if process.returncode or "@sync_calls[" not in logfile.read_text():
        raise RuntimeError(f"kernel trace did not collect sync calls; see {logfile}")


def inspect(container):
    return json.loads(subprocess.check_output(["docker", "inspect", container], text=True))[0]
