"""Evidence for alternating all-Rust SQL backend benchmark cells."""
import json
import os
from pathlib import Path
import signal
import sqlite3
import subprocess
import time
from contextlib import closing, contextmanager

from collect_resources import parse_cgroups

BINARIES = {
    "frontend": "cadence-server-real",
    "matching": "cadence-server-real",
    "history": "cadence-history",
    "worker": "cadence-worker",
}
SERVICES = tuple(BINARIES)
IMAGES = {"mysql": "mysql:8.0", "postgres": "postgres:13"}
POOL = ('maxConns: 20', 'maxIdleConns: 20', 'maxConnLifetime: "1h"')
LOW_END_MEMORY_MIB = {"frontend": 192, "matching": 192, "history": 384, "worker": 128}


def low_end_cpus():
    allowed = sorted(os.sched_getaffinity(0))
    if len(allowed) < 3:
        raise RuntimeError("need two stack CPUs and at least one SDK and collector CPU")
    return allowed[:2], allowed[2:]


def low_end_limits(backend):
    return dict(LOW_END_MEMORY_MIB) if backend == "sqlite" else {**LOW_END_MEMORY_MIB, backend: 1024}


def set_low_end_compose(out, backend, cpus):
    stack, _ = cpus
    path = out / f"resources-low-end-{backend}.yaml"
    path.write_text("services:\n" + "".join(
        f"  {name}:\n    mem_limit: {memory}m\n    memswap_limit: {memory}m\n"
        f"    cpus: {1.5 if name == backend else 2.0}\n    pids_limit: 2048\n"
        f'    cpuset: "{",".join(map(str, stack))}"\n'
        for name, memory in low_end_limits(backend).items()))
    return path


def check_low_end_cgroup(container, name, backend, cpus):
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
    if (cpu_list != set(cpus[0]) or quota / period != (1.5 if name == backend else 2.0)
            or int((cgroup / "memory.max").read_text()) != low_end_limits(backend)[name] * 1024**2
            or int((cgroup / "memory.swap.max").read_text()) != 0
            or container["HostConfig"]["PidsLimit"] != 2048
            or int(events["oom"]) or int(events["oom_kill"])
            or container["State"]["OOMKilled"] or container["RestartCount"]):
        raise RuntimeError(f"{name} does not match the constrained resource profile")
    return {"pid": pid, "cpu_quota": quota / period, "cpuset": cpuset, "memory_events": events}


def compose_envs(root, out, limits, env, cpus=None, sqlite_pair=False):
    template_path = "/etc/cadence/config_template.yaml"
    template = subprocess.check_output(
        ["docker", "run", "--rm", "--entrypoint", "cat", "cadence-rust:ci", template_path],
        text=True,
    )
    mysql_block = '        {{- else if eq $db "mysql" }}\n'
    postgres_block = '        {{- else if eq $db "postgres" }}\n'
    before, mysql_and_after = template.split(mysql_block)
    mysql, after = mysql_and_after.split(postgres_block)
    if mysql.count('                connectProtocol: "tcp"\n') != 2:
        raise RuntimeError("expected two MySQL TCP datastores in the shared template")
    mysql = mysql.replace('                connectProtocol: "tcp"\n',
                          '                connectProtocol: "tcp"\n' +
                          "".join(f"                {setting}\n" for setting in POOL))
    shared_template = out / "sql-config-template.yaml"
    shared_template.write_text(before + mysql_block + mysql + postgres_block + after)
    mount = out / "sql-config-override.yaml"
    mount.write_text("services:\n" + "".join(
        f"  {svc}:\n    volumes:\n      - {shared_template}:{template_path}:ro\n"
        for svc in SERVICES))
    files = root / "evals/e2e/docker-drop-in"
    compose = {"mysql": "docker-compose.split.yml", "postgres": "docker-compose.split.postgres.yml"}
    if sqlite_pair:
        compose = {"postgres": compose["postgres"]}
    envs = {}
    for backend, filename in compose.items():
        overlays = [files / filename, limits, mount]
        if cpus:
            overlays.append(set_low_end_compose(out, backend, cpus))
        envs[backend] = {**env, "COMPOSE_FILE": os.pathsep.join(map(str, overlays))}
    return envs


def sqlite_environment(root, out, env, cpus, data, tag, run, sample=0):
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
        f"      SERVICES: {role}\n"
        f"      CADENCE_SQLITE_CONTENTION_SAMPLE: '{sample}'\n"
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
    limits = set_low_end_compose(out, "sqlite", cpus)
    return {**env, "COMPOSE_FILE": os.pathsep.join(map(str, (compose, limits)))}


def check_sqlite(out, identities, tag, data, cpus, run, before=False, image_files="rust"):
    for name in ("cadence.db", "cadence_visibility.db"):
        with closing(sqlite3.connect(f"file:{data / name}?mode=ro", uri=True)) as conn:
            journal = conn.execute("PRAGMA journal_mode").fetchone()[0]
            schema = conn.execute("SELECT curr_version FROM schema_version").fetchone()[0]
        if journal != "wal" or schema == "0.0":
            raise RuntimeError(f"{tag}: unexpected SQLite journal or schema for {name}")
        (out / f"{tag}-{name}.json").write_text(json.dumps({"journal_mode": journal, "schema": schema}) + "\n")
    cgroups = {}
    expected_image = (out.parent / f"{image_files}-image.txt").read_text().split()[0]
    expected_hashes = {line.split()[0] for line in (out.parent / f"{image_files}-binary.sha256").read_text().splitlines()}
    for role in SERVICES:
        state = inspect(identities[role]["container_id"])
        if state["Image"] != expected_image:
            raise RuntimeError(f"{tag} {role} wrong Rust image ID")
        cgroups[role] = check_low_end_cgroup(state, role, "sqlite", cpus)
        if before:
            identity = f"runtime-{tag}-{role}"
            run(["docker", "exec", state["Id"], "sh", "-ec",
                 'grep -aq DEFAULT_WAL_SYNCHRONOUS=2 "$1"; sha256sum "$1"', "check",
                 f"/usr/local/bin/{BINARIES[role]}"], identity)
            if (out / f"{identity}.log").read_text().split()[0] not in expected_hashes:
                raise RuntimeError(f"{tag} {role} wrong Rust binary")
    (out / f"cgroups-{tag}.json").write_text(json.dumps(cgroups, indent=2) + "\n")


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
    directory = root / "evals/benchmark/sqlite-contention"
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


def sql_command(backend, container, database, query):
    if backend == "mysql":
        return ["docker", "exec", "-e", "MYSQL_PWD=root", container, "mysql",
                "-h", "127.0.0.1", "-uroot", "-BN", "-D", database, "-e", query]
    return ["docker", "exec", "-e", "PGPASSWORD=cadence", container, "psql",
            "-h", "127.0.0.1", "-U", "postgres", "-XAt", "-F", "\t", "-v", "ON_ERROR_STOP=1",
            "-d", database, "-c", query]


SETTINGS = {
    "mysql": (
        "SELECT @@innodb_flush_log_at_trx_commit, @@sync_binlog, @@log_bin; "
        "SELECT VERSION(), @@transaction_isolation, @@autocommit, @@max_connections, "
        "@@binlog_group_commit_sync_delay, @@binlog_group_commit_sync_no_delay_count, "
        "@@innodb_flush_method, @@innodb_buffer_pool_size;",
        "1\t1\t1",
    ),
    "postgres": (
        "SELECT current_setting('fsync'), current_setting('synchronous_commit'), "
        "current_setting('full_page_writes'), "
        "version(), current_setting('default_transaction_isolation'), "
        "current_setting('max_connections'), current_setting('wal_level'), "
        "current_setting('synchronous_standby_names'), current_setting('commit_delay'), "
        "current_setting('commit_siblings'), current_setting('shared_buffers');",
        "on\ton\ton",
    ),
}


def inspect(container):
    return json.loads(subprocess.check_output(["docker", "inspect", container], text=True))[0]


def check_runtime(out, backend, db, identities, tag, run, cpus=None):
    expected_bins = {
        file.rsplit("/", 1)[-1]: digest
        for line in (out.parent / "rust-binary.sha256").read_text().splitlines()
        for digest, file in [line.split()]
        if file.rsplit("/", 1)[-1] in BINARIES.values()
    }
    expected_image = (out.parent / "rust-image.txt").read_text().split()[0]
    quotas = (("NanoCpus", 1_000_000_000, 1_500_000_000),
              ("Memory", 1400 * 1024**2, 1800 * 1024**2),
              ("MemorySwap", 1400 * 1024**2, 1800 * 1024**2),
              ("PidsLimit", 2048, 2048))
    cgroups = {}
    for service in (*SERVICES, backend):
        data = db if service == backend else inspect(identities[service]["container_id"])
        if cpus:
            cgroups[service] = check_low_end_cgroup(data, service, backend, cpus)
        else:
            for key, app_value, db_value in quotas:
                if data["HostConfig"][key] != (db_value if service == backend else app_value):
                    raise RuntimeError(f"{tag} {service} has unexpected {key}")
        if service == backend:
            if data["Config"]["Image"] != IMAGES[backend]:
                raise RuntimeError(f"{tag} wrong database image")
            continue
        if data["Image"] != expected_image:
            raise RuntimeError(f"{tag} {service} wrong Rust image ID")
        name = f"runtime-{tag}-{service}"
        binary = BINARIES[service]
        run(["docker", "exec", data["Id"], "sha256sum", f"/usr/local/bin/{binary}"], name)
        if (out / f"{name}.log").read_text().split()[0] != expected_bins[binary]:
            raise RuntimeError(f"{tag} {service} wrong Rust binary")
        name = f"config-{tag}-{service}"
        run(["docker", "exec", data["Id"], "cat", "/etc/cadence/config/docker.yaml"], name)
        config = (out / f"{name}.log").read_text()
        addr = f'{backend}:{3306 if backend == "mysql" else 5432}'
        for setting in (*POOL, 'connectProtocol: "tcp"', f'connectAddr: "{addr}"'):
            if config.count(setting) != 2:
                raise RuntimeError(f"{tag} {service} expected {setting} in both datastores")

    if cpus:
        (out / f"cgroups-{tag}.json").write_text(json.dumps(cgroups, indent=2) + "\n")
    query, expected = SETTINGS[backend]
    run(sql_command(backend, db["Id"], "cadence", query), f"durability-{tag}")
    results = (out / f"durability-{tag}.log").read_text().splitlines()
    if not results or results[0].split("\t")[:3] != expected.split("\t"):
        raise RuntimeError(f"{tag} unexpected database durability settings")
    for name, version in (("cadence", "0.8"), ("cadence_visibility", "0.9" if backend == "postgres" else "0.8")):
        run(sql_command(backend, db["Id"], name,
                        "SELECT db_name, curr_version, min_compatible_version FROM schema_version"),
            f"schema-{tag}-{name}")
        if (out / f"schema-{tag}-{name}.log").read_text().split()[:2] != [name, version]:
            raise RuntimeError(f"{tag} unexpected {name} schema version")
    path = "/var/lib/mysql" if backend == "mysql" else "/var/lib/postgresql/data"
    return next(m["Name"] for m in db["Mounts"] if m["Destination"] == path and m["Type"] == "volume")


def write_summary(out, repetitions, concurrency, backends=tuple(IMAGES), sqlite_ab=False):
    def read(file):
        return json.loads((out / file).read_text())

    cells = []
    for rep in range(repetitions):
        order = backends if rep % 2 == 0 else tuple(reversed(backends))
        for backend in order:
            identities = read(f"identities-{rep:02d}-{backend}.json")
            for conc in concurrency:
                tag = f"{rep:02d}-{backend}-c{conc}"
                result = read(f"result-{tag}.json")
                success = result["successful"]
                if result["failed"] or success != result["requests"] or result["errors"]:
                    raise RuntimeError(f"incomplete SDK workload in {tag}")
                samples = read(f"result-{tag}-samples.json")
                if len(samples) != success or success < 8:
                    raise RuntimeError(f"insufficient successful timing samples in {tag}")
                origin = min(s["start_unix_nano"] for s in samples)
                completions = sorted((s["start_unix_nano"] - origin) / 1e9 + s["latency_ms"] / 1000
                                     for s in samples)
                lo, hi = success // 4, 3 * success // 4
                resources = read(f"resources-{tag}.json")
                throttling = read(f"cgroup-extra-{tag}.json")["delta"]
                cpu, quota = {}, {}
                services = SERVICES if sqlite_ab or backend == "sqlite" else (*SERVICES, backend)
                for service in services:
                    name = (identities[service]["Name"].lstrip("/") if service == backend
                            else identities[service]["container_name"])
                    component = "database" if service == backend else service
                    container = resources["containers"][name]
                    cpu[component] = container["cpu_seconds"] * 1000 / success
                    quota[component] = {key: throttling[name][key] for key in
                                        ("nr_periods", "nr_throttled", "throttled_usec")}
                cpu["sdk"] = result["sdk_cpu_seconds"] * 1000 / success
                cells.append({
                    "repetition": rep + 1, "database": "sqlite" if sqlite_ab else backend,
                    "arm": backend, "concurrency": conc, "successful": success,
                    "failed": result["failed"], "errors": result["errors"], "elapsed_seconds": result["elapsed_seconds"],
                    "full_workflows_per_second": result["successful_workflows_per_second"],
                    "middle_half_workflows_per_second": (hi - lo) / (completions[hi] - completions[lo]),
                    "latency_ms": result["latency_ms"], "cpu_s_per_1000": cpu, "cpu_quota_counters": quota,
                    "peak_total_sampled_cgroup_memory_bytes": resources["peak_total_sampled_cgroup_memory_bytes"],
                })
                if sqlite_ab:
                    cells[-1]["process_rss_high_water_bytes"] = read(f"rss-{tag}.json")
    (out / "sql-backend-summary.json").write_text(json.dumps(cells, indent=2) + "\n")
    for cell in cells:
        print(json.dumps(cell), flush=True)
