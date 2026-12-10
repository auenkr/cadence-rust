"""Evidence for alternating all-Rust SQL backend benchmark cells."""
import json
import os
from pathlib import Path
import sqlite3
import subprocess
from contextlib import closing

from collect_resources import parse_cgroups, process_status

BINARIES = {
    "frontend": "cadence-server-real",
    "matching": "cadence-server-real",
    "history": "cadence-history",
    "worker": "cadence-worker",
}
SERVICES = tuple(BINARIES)
STUDY_MYSQL = "mysql@sha256:62fb722c78b24245ddff1796a0fcee4a49cc5b87e0aaaf20c92d1da9e0a2497b"
PROCESS_NAMES = {"cadence-server-", "cadence-server-real", "cadence-server", "cadence-history", "cadence-worker", "mysqld"}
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


def read_running_process(container):
    rows = subprocess.check_output(["docker", "top", container, "-eo", "pid,comm"], text=True).splitlines()
    pids = [int(pid) for pid, command in (row.split() for row in rows[1:]) if command in PROCESS_NAMES]
    if len(pids) != 1:
        raise RuntimeError(f"expected one Cadence or database process in {container}: {rows}")
    return process_status(pids[0])


def check_low_end_cgroup(container, name, backend, cpus, process=None):
    pid = process["pid"] if process else container["State"]["Pid"]
    groups = parse_cgroups(Path(f"/proc/{pid}/cgroup").read_text().splitlines())
    cgroup = Path("/sys/fs/cgroup") / groups[""]
    cpuset = (cgroup / "cpuset.cpus.effective").read_text().strip()
    def cpu_list(spec):
        cpus = set()
        for entry in spec.split(","):
            start, sep, end = entry.partition("-")
            cpus.update(range(int(start), int(end if sep else start) + 1))
        return cpus
    quota, period = map(int, (cgroup / "cpu.max").read_text().split())
    events = dict(line.split() for line in (cgroup / "memory.events").read_text().splitlines())
    if (cpu_list(cpuset) != set(cpus[0])
            or process and cpu_list(process["cpus_allowed"]) != set(cpus[0])
            or quota / period != (1.5 if name == backend else 2.0)
            or int((cgroup / "memory.max").read_text()) != low_end_limits(backend)[name] * 1024**2
            or int((cgroup / "memory.swap.max").read_text()) != 0
            or container["HostConfig"]["PidsLimit"] != 2048
            or int(events["oom"]) or int(events["oom_kill"])
            or container["State"]["OOMKilled"] or container["RestartCount"]):
        raise RuntimeError(f"{name} does not match the constrained resource profile")
    return {"pid": pid, "cpu_quota": quota / period, "cpuset": cpuset, "memory_events": events,
            "memory_max_bytes": int((cgroup / "memory.max").read_text()), "swap_max_bytes": 0}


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


def stock_mysql_environment(root, out, env, cpus):
    image = out / "mysql-study-image.yaml"
    image.write_text(f"services:\n  mysql:\n    image: {STUDY_MYSQL}\n")
    return {**env, "COMPOSE_FILE": os.pathsep.join(map(str, (
        root / "evals/e2e/docker-drop-in/docker-compose.split.yml",
        set_low_end_compose(out, "mysql", cpus), image,
    )))}


def sqlite_environment(root, out, env, cpus, data, tag, run):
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
    # The SQLite-only executable explicitly rejects configured Kafka clients.
    before_kafka, kafka, kafka_config = base.partition("\nkafka:\n")
    _, public_client, after_kafka = kafka_config.partition("\npublicClient:\n")
    if not kafka or not public_client:
        raise RuntimeError("cannot locate the Kafka config in the SQLite template")
    base = before_kafka + public_client + after_kafka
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
        process = identities[role].get("process")
        cgroups[role] = check_low_end_cgroup(state, role, "sqlite", cpus, process)
        if process:
            digest = running_hash(process)
            if digest not in expected_hashes:
                raise RuntimeError(f"{tag} {role} wrong running Rust executable")
            cgroups[role]["binary_sha256"] = digest
        if before:
            identity = f"runtime-{tag}-{role}"
            run(["docker", "exec", state["Id"], "sh", "-ec",
                 'grep -aq DEFAULT_WAL_SYNCHRONOUS=2 "$1"; sha256sum "$1"', "check",
                 f"/usr/local/bin/{BINARIES[role]}"], identity)
            if (out / f"{identity}.log").read_text().split()[0] not in expected_hashes:
                raise RuntimeError(f"{tag} {role} wrong Rust binary")
    (out / f"cgroups-{tag}.json").write_text(json.dumps(cgroups, indent=2) + "\n")


def running_hash(process):
    return subprocess.check_output(
        ["sudo", "-n", "sha256sum", f"/proc/{process['pid']}/exe"], text=True
    ).split()[0]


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


def check_runtime(out, backend, db, identities, tag, run, cpus=None, stock_mysql=False):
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
            process = identities[service].get("process")
            cgroups[service] = check_low_end_cgroup(data, service, backend, cpus, process)
        else:
            for key, app_value, db_value in quotas:
                if data["HostConfig"][key] != (db_value if service == backend else app_value):
                    raise RuntimeError(f"{tag} {service} has unexpected {key}")
        if service == backend:
            if (data["Config"]["Image"] != (STUDY_MYSQL if stock_mysql else IMAGES[backend])
                    or stock_mysql and data.get("ImageManifestDescriptor", {}).get("digest") !=
                    STUDY_MYSQL.partition("@")[2]):
                raise RuntimeError(f"{tag} wrong database image")
            continue
        if data["Image"] != expected_image:
            raise RuntimeError(f"{tag} {service} wrong Rust image ID")
        name = f"runtime-{tag}-{service}"
        binary = BINARIES[service]
        if stock_mysql:
            digest = running_hash(identities[service]["process"])
            if digest != expected_bins[binary]:
                raise RuntimeError(f"{tag} {service} wrong running Rust executable")
            cgroups[service]["binary_sha256"] = digest
        run(["docker", "exec", data["Id"], "sha256sum", f"/usr/local/bin/{binary}"], name)
        if (out / f"{name}.log").read_text().split()[0] != expected_bins[binary]:
            raise RuntimeError(f"{tag} {service} wrong Rust binary")
        name = f"config-{tag}-{service}"
        run(["docker", "exec", data["Id"], "cat", "/etc/cadence/config/docker.yaml"], name)
        config = (out / f"{name}.log").read_text()
        addr = f'{backend}:{3306 if backend == "mysql" else 5432}'
        pool = () if stock_mysql else POOL
        if stock_mysql and any(setting in config for setting in ("maxConns:", "maxIdleConns:", "maxConnLifetime:")):
            raise RuntimeError(f"{tag} {service} specified a pool override")
        if stock_mysql and any(value.startswith("TOKIO_WORKER_THREADS=") for value in data["Config"]["Env"]):
            raise RuntimeError(f"{tag} {service} specified a Tokio worker override")
        for setting in (*pool, 'connectProtocol: "tcp"', f'connectAddr: "{addr}"'):
            if config.count(setting) != 2:
                raise RuntimeError(f"{tag} {service} expected {setting} in both datastores")

    if cpus:
        (out / f"cgroups-{tag}.json").write_text(json.dumps(cgroups, indent=2) + "\n")
    query, expected = SETTINGS[backend]
    run(sql_command(backend, db["Id"], "cadence", query), f"durability-{tag}")
    results = (out / f"durability-{tag}.log").read_text().splitlines()
    if not results or results[0].split("\t")[:3] != expected.split("\t"):
        raise RuntimeError(f"{tag} unexpected database durability settings")
    if stock_mysql:
        name = f"transports-{tag}"
        run(sql_command(backend, db["Id"], "cadence",
                        "SELECT CONNECTION_TYPE, COUNT(*) FROM performance_schema.threads "
                        "WHERE PROCESSLIST_ID != CONNECTION_ID() AND PROCESSLIST_USER = 'root' "
                        "GROUP BY CONNECTION_TYPE"), name)
        transports = {line.split("\t")[0] for line in (out / f"{name}.log").read_text().splitlines()}
        if not transports or not transports <= {"TCP/IP", "SSL/TLS"}:
            raise RuntimeError(f"{tag} expected TCP sessions, got {transports}")
    for name, version in (("cadence", "0.8"), ("cadence_visibility", "0.9" if backend == "postgres" else "0.8")):
        run(sql_command(backend, db["Id"], name,
                        "SELECT db_name, curr_version, min_compatible_version FROM schema_version"),
            f"schema-{tag}-{name}")
        if (out / f"schema-{tag}-{name}.log").read_text().split()[:2] != [name, version]:
            raise RuntimeError(f"{tag} unexpected {name} schema version")
    path = "/var/lib/mysql" if backend == "mysql" else "/var/lib/postgresql/data"
    return next(m["Name"] for m in db["Mounts"] if m["Destination"] == path and m["Type"] == "volume")


def write_summary(out, repetitions, concurrency, backends):
    def read(file):
        return json.loads((out / file).read_text())

    cells = []
    for rep in range(repetitions):
        arms = tuple(backends)
        order = arms if rep % 2 == 0 else tuple(reversed(arms))
        for arm in order:
            backend = backends[arm]
            identities = read(f"identities-{rep:02d}-{arm}.json")
            for conc in concurrency:
                tag = f"{rep:02d}-{arm}-c{conc}"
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
                services = SERVICES if backend == "sqlite" else (*SERVICES, backend)
                for service in services:
                    name = (identities[service]["Name"].lstrip("/") if service == backend
                            else identities[service]["container_name"])
                    component = "database" if service == backend else service
                    container = resources["containers"][name]
                    cpu[component] = container["cpu_seconds"] * 1000 / success
                    quota[component] = {key: throttling[name][key] for key in
                                        ("nr_periods", "nr_throttled", "throttled_usec")}
                sdk_user, sdk_system, sdk_rss_kib = map(float, (out / f"driver-{tag}.time").read_text().split())
                limits = low_end_limits(backend)
                cells.append({
                    "repetition": rep + 1, "database": backend,
                    "arm": arm, "concurrency": conc, "successful": success,
                    "failed": result["failed"], "errors": result["errors"], "elapsed_seconds": result["elapsed_seconds"],
                    "full_workflows_per_second": result["successful_workflows_per_second"],
                    "middle_half_workflows_per_second": (hi - lo) / (completions[hi] - completions[lo]),
                    "latency_ms": result["latency_ms"], "cpu_ms_per_success": cpu, "cpu_quota_counters": quota,
                    "total_cpu_ms_per_success": sum(cpu.values()),
                    "memory_caps_mib": limits, "total_memory_cap_mib": sum(limits.values()),
                    "sdk_whole_process_cpu_seconds": sdk_user + sdk_system,
                    "sdk_whole_process_peak_rss_bytes": int(sdk_rss_kib) * 1024,
                    "peak_total_sampled_cgroup_memory_bytes": resources["peak_total_sampled_cgroup_memory_bytes"],
                })
    (out / "sql-backend-summary.json").write_text(json.dumps(cells, indent=2) + "\n")
    for cell in cells:
        print(json.dumps(cell), flush=True)

    if {"mysql", "compact"} <= set(backends):
        paired = []
        for rep in range(1, repetitions + 1):
            for conc in concurrency:
                group = {c["arm"]: c for c in cells if c["repetition"] == rep and c["concurrency"] == conc}
                ratios = {"repetition": rep, "concurrency": conc}
                for metric in ("full_workflows_per_second", "middle_half_workflows_per_second",
                               "total_cpu_ms_per_success", "peak_total_sampled_cgroup_memory_bytes"):
                    ratios[f"compact_over_mysql_{metric}"] = group["compact"][metric] / group["mysql"][metric]
                paired.append(ratios)
        (out / "paired-ratios.json").write_text(json.dumps(paired, indent=2) + "\n")
