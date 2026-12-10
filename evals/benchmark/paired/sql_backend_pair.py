"""Evidence for alternating all-Rust MySQL and PostgreSQL benchmark cells."""
import json
import os
from pathlib import Path
import subprocess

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
    return {**LOW_END_MEMORY_MIB, backend: 1024}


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


def compose_envs(root, out, limits, env, cpus=None):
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
    envs = {}
    for backend, filename in compose.items():
        overlays = [files / filename, limits, mount]
        if cpus:
            overlays.append(set_low_end_compose(out, backend, cpus))
        envs[backend] = {**env, "COMPOSE_FILE": os.pathsep.join(map(str, overlays))}
    return envs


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


def write_summary(out, repetitions, concurrency):
    def read(file):
        return json.loads((out / file).read_text())

    cells = []
    for rep in range(repetitions):
        order = list(IMAGES) if rep % 2 == 0 else list(reversed(IMAGES))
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
                for service in (*SERVICES, backend):
                    name = (identities[service]["Name"].lstrip("/") if service == backend
                            else identities[service]["container_name"])
                    component = "database" if service == backend else service
                    container = resources["containers"][name]
                    cpu[component] = container["cpu_seconds"] * 1000 / success
                    quota[component] = {key: throttling[name][key] for key in
                                        ("nr_periods", "nr_throttled", "throttled_usec")}
                cpu["sdk"] = result["sdk_cpu_seconds"] * 1000 / success
                cells.append({
                    "repetition": rep + 1, "database": backend, "concurrency": conc, "successful": success,
                    "failed": result["failed"], "errors": result["errors"], "elapsed_seconds": result["elapsed_seconds"],
                    "full_workflows_per_second": result["successful_workflows_per_second"],
                    "middle_half_workflows_per_second": (hi - lo) / (completions[hi] - completions[lo]),
                    "latency_ms": result["latency_ms"], "cpu_s_per_1000": cpu, "cpu_quota_counters": quota,
                    "peak_total_sampled_cgroup_memory_bytes": resources["peak_total_sampled_cgroup_memory_bytes"],
                })
    (out / "sql-backend-summary.json").write_text(json.dumps(cells, indent=2) + "\n")
    for cell in cells:
        print(json.dumps(cell), flush=True)
