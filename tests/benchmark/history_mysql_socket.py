"""Opt-in History/MySQL transport experiment for the paired SDK runner."""
import argparse
import hashlib
import json
import os
import re
from pathlib import Path
import subprocess
import time

SERVICES = ("frontend", "matching", "history", "worker")
RUST_IMAGE = "cadence-rust:ci"
MYSQL_IMAGE = "mysql:8.0"
SERVER_SOCKET_DIR = "/cadence-benchmark-socket"
SERVER_SOCKET = f"{SERVER_SOCKET_DIR}/mysql.sock"
# The async companion may discover @@socket after a TCP handshake. Mount at
# a different path so only the explicit Unix configuration reaches it.
HISTORY_SOCKET_DIR = "/cadence-benchmark-history-socket"
HISTORY_SOCKET = f"{HISTORY_SOCKET_DIR}/mysql.sock"
ACCOUNT = "cadence_history_bench"
PASSWORD = "cadence_history_benchmark"
TCP_ADDRESS = "mysql:3306"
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


def mysql_query(database, sql):
    return capture("docker", "exec", "-e", "MYSQL_PWD=root", database,
                   "mysql", "--protocol=SOCKET", f"--socket={SERVER_SOCKET}", "-uroot", "-BN", "-e", sql)


def write_account_setup(out):
    path = out / "history-benchmark-account.sql"
    path.write_text(
        f"CREATE USER '{ACCOUNT}'@'%' IDENTIFIED WITH caching_sha2_password BY '{PASSWORD}';\n"
        f"GRANT ALL ON cadence.* TO '{ACCOUNT}'@'%';\n"
    )
    return path


def mysql_override(out):
    setup = write_account_setup(out)
    return {
        "command": [f"--socket={SERVER_SOCKET}"],
        "volumes": [
            f"history-mysql-socket:{SERVER_SOCKET_DIR}",
            f"{setup.resolve()}:/docker-entrypoint-initdb.d/01-benchmark-account.sql:ro",
        ],
    }


def preflight(output):
    """Check mounted socket access as UID 1000 plus account selection before building Rust."""
    topology = runner_topology()
    write_json(output, topology)
    name = f"cadence-socket-preflight-{os.getpid()}"
    db = mysql_override(output.parent)
    socket_mount = db["volumes"][0].replace("history-mysql-socket", name)
    subprocess.run(["docker", "volume", "create", name], check=True)
    try:
        subprocess.run(["docker", "run", "-d", "--name", name, "--cpus", "1.5",
                        "--memory", "1800m", "--memory-swap", "1800m", "--pids-limit", "2048",
                        "-e", "MYSQL_ROOT_PASSWORD=root", "-v", socket_mount, "-v", db["volumes"][1],
                        MYSQL_IMAGE, *db["command"]], check=True)
        for _ in range(60):
            # The entrypoint's temporary initialization server does not listen on TCP.
            if subprocess.run(["docker", "exec", name, "mysqladmin", "ping", "-h", "127.0.0.1"],
                              capture_output=True).returncode == 0:
                break
            time.sleep(2)
        else:
            raise RuntimeError("MySQL preflight did not start its TCP listener")
        query = "SELECT CURRENT_USER(), @@socket"
        client = ["-e", f"MYSQL_PWD={PASSWORD}", "--user", "1000:1000", "--cpus", "0.5",
                  "--memory", "128m", "--memory-swap", "128m", "--pids-limit", "64",
                  "--entrypoint", "mysql", MYSQL_IMAGE,
                  "-BN", f"-u{ACCOUNT}", "--ssl-mode=DISABLED", "--get-server-public-key", "-e", query]
        result = {
            "tcp": capture("docker", "run", "--rm", "--network", f"container:{name}", *client,
                           "--protocol=TCP", "-h", "127.0.0.1"),
            "unix": capture("docker", "run", "--rm", "-v", f"{name}:{HISTORY_SOCKET_DIR}:ro", *client,
                            "--protocol=SOCKET", f"--socket={HISTORY_SOCKET}"),
        }
        statement_count = mysql_query(
            name, "PREPARE probe FROM 'SELECT 123'; EXECUTE probe; "
            "SELECT SUM(p.COUNT_EXECUTE) FROM performance_schema.prepared_statements_instances p "
            "JOIN performance_schema.threads t ON t.THREAD_ID=p.OWNER_THREAD_ID "
            "WHERE t.PROCESSLIST_ID=CONNECTION_ID() AND p.STATEMENT_NAME='probe';"
        ).splitlines()
        write_json(output, {**topology, "authenticated_probes": result, "prepared_probe": statement_count})
        if statement_count != ["123", "1"]:
            raise RuntimeError(f"MySQL prepared-statement instrumentation unavailable: {statement_count}")
        if any(value != f"{ACCOUNT}@%\t{SERVER_SOCKET}" for value in result.values()):
            raise RuntimeError(f"transport probes authenticated as different accounts: {result}")
    finally:
        subprocess.run(["docker", "logs", "--tail", "70", name], check=False)
        subprocess.run(["docker", "rm", "-fv", name], check=False)
        subprocess.run(["docker", "volume", "rm", name], check=True)


def history_template(template, arm):
    head, mysql_marker, remainder = template.partition('{{- else if eq $db "mysql" }}')
    mysql, postgres_marker, tail = remainder.partition('{{- else if eq $db "postgres" }}')
    default, visibility_marker, visibility = mysql.partition("\n        visibility:\n")
    if not all((mysql_marker, postgres_marker, visibility_marker)) or "maxIdleConns:" in mysql:
        raise RuntimeError("expected the stock MySQL default and visibility template")
    replacements = {
        'pluginName: "mysql"': 'pluginName: "mysql"\n                maxIdleConns: 20',
        'user: {{ default .Env.MYSQL_USER "" }}': f'user: "{ACCOUNT}"',
        'password: {{ default .Env.MYSQL_PWD "" }}': f'password: "{PASSWORD}"',
    }
    if arm == "unix":
        replacements.update({
            'connectAddr: "{{ default .Env.MYSQL_SEEDS "" }}:{{ default .Env.DB_PORT "3306" }}"':
                f'connectAddr: "{HISTORY_SOCKET}"',
            'connectProtocol: "tcp"': 'connectProtocol: "unix"',
        })
    for field, value in replacements.items():
        if default.count(field) != 1:
            raise RuntimeError(f"expected one default-store field {field}")
        default = default.replace(field, value)
    return head + mysql_marker + default + visibility_marker + visibility + postgres_marker + tail + "\n"


def transport_evidence(database, arm, output, require_traffic=False):
    sql = (
        "SELECT User, Host, plugin, account_locked FROM mysql.user "
        f"WHERE User='{ACCOUNT}'; "
        "SELECT t.PROCESSLIST_ID, t.PROCESSLIST_USER, t.PROCESSLIST_HOST, t.PROCESSLIST_DB, "
        "t.CONNECTION_TYPE, COALESCE((SELECT SUM(p.COUNT_EXECUTE) "
        "FROM performance_schema.prepared_statements_instances p "
        "WHERE p.OWNER_THREAD_ID=t.THREAD_ID), 0) "
        "FROM performance_schema.threads t "
        "WHERE t.PROCESSLIST_DB IN ('cadence','cadence_visibility') "
        f"OR t.PROCESSLIST_USER='{ACCOUNT}' ORDER BY t.PROCESSLIST_ID;"
    )
    account, *sessions = [line.split("\t") for line in mysql_query(database, sql).splitlines()]
    own = []
    peers = []
    for identifier, user, host, schema, connection, executes in sessions:
        row = {"id": int(identifier), "user": user, "host": host, "schema": schema,
               "connection_type": connection, "prepared_executes": int(executes)}
        (own if user == ACCOUNT else peers).append(row)
    evidence = {"account": account, "history_default": own, "other_cadence_sessions": peers}
    write_json(output, evidence)
    if account != [ACCOUNT, "%", "caching_sha2_password", "N"]:
        raise RuntimeError(f"unexpected History account definition: {account}")
    expected = "Socket" if arm == "unix" else "TCP/IP"
    if any(row["schema"] != "cadence" or row["connection_type"] != expected for row in own):
        raise RuntimeError(f"unexpected History default-store sessions: {own}")
    if any(row["connection_type"] != "TCP/IP" for row in peers):
        raise RuntimeError(f"unexpected non-TCP peer or visibility session: {peers}")
    if require_traffic and (not any(row["prepared_executes"] > 0 for row in own)
                            or not any(row["schema"] == "cadence_visibility" for row in peers)):
        raise RuntimeError(f"missing live History default-store or visibility evidence: {evidence}")
    return evidence


def mysql_status(database, output):
    keys = ",".join(f"'{key}'" for key in COUNTERS)
    settings = " UNION ALL ".join(f"SELECT '{key}', @@GLOBAL.{key}" for key in SETTINGS)
    raw = mysql_query(database,
                  f"SHOW GLOBAL STATUS WHERE Variable_name IN ({keys}); {settings}; SELECT 'version', @@version; SELECT 'socket', @@socket;")
    pairs = dict(row.split("\t") for row in raw.splitlines())
    data = {key: int(pairs[key]) for key in (*COUNTERS, *SETTINGS)}
    data["version"] = pairs["version"]
    data["socket"] = pairs["socket"]
    write_json(output, data)
    if data["socket"] != SERVER_SOCKET or any(data[key] != expected for key, expected in SETTINGS.items()):
        raise RuntimeError(f"MySQL settings differ from stock durability: {data}")
    return data


class SocketComparison:
    def __init__(self, out):
        self.out = out
        self.topology = runner_topology()
        self.allowed = set(self.topology["allowed"])
        self.volume_sources = set()
        self.pool_configs = {}
        self.mysql = mysql_override(out)
        template = capture("docker", "run", "--rm", "--memory", "128m", "--memory-swap", "128m",
                           "--cpus", "0.5", "--pids-limit", "64", "--entrypoint", "cat",
                           RUST_IMAGE, "/etc/cadence/config_template.yaml")
        for arm in ("tcp", "unix"):
            path = out / f"history-{arm}-config-template.yaml"
            path.write_text(history_template(template, arm))
            self.pool_configs[arm] = path
        self.cells = {}
        self.config_hash = None
        self.images = {name: capture("docker", "image", "inspect", "--format", "{{.Id}}", name)
                       for name in (RUST_IMAGE, MYSQL_IMAGE)}
        self.driver_hashes = {name: self.hash_driver(name) for name in ("cadence-benchmark", "cadence-cli")}
        write_json(out / "topology.json", self.topology)

    def hash_driver(self, name):
        return hashlib.sha256((self.out.parent / name).read_bytes()).hexdigest()

    def override(self, rep, arm):
        socket_volume = f"history-mysql-socket-{rep:02d}-{arm}"
        path = self.out / f"transport-{rep:02d}-{arm}.yaml"
        mysql = {**self.mysql, "volumes": [
            volume.replace("history-mysql-socket:", f"{socket_volume}:")
            for volume in self.mysql["volumes"]
        ]}
        write_json(path, {
            "services": {
                "history": {
                    "environment": {"CONFIG_TEMPLATE_PATH": "/benchmark-config-template.yaml"},
                    "volumes": [
                        f"{self.pool_configs[arm].resolve()}:/benchmark-config-template.yaml:ro",
                        f"{socket_volume}:{HISTORY_SOCKET_DIR}:ro",
                    ],
                },
                "mysql": mysql,
            },
            "volumes": {socket_volume: {}},
        })
        return path

    def verify(self, rep, arm, identities, database):
        for name, digest in self.driver_hashes.items():
            if self.hash_driver(name) != digest:
                raise RuntimeError(f"{name} changed between cells")
        if os.sched_getaffinity(0) != self.allowed:
            raise RuntimeError("driver parent CPU eligibility changed")
        report = {}
        mounts = {}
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
            mounts[service] = info["Mounts"]
            memory = (1800 if service == "mysql" else 1400) * 1024**2
            quota = 1.5 if service == "mysql" else 1.0
            budget, period = map(int, cgroup["cpu.max"].split())
            if (docker["CpusetCpus"]
                or parse_cpus(cgroup["cpuset.cpus.effective"]) != self.allowed
                or parse_cpus(cgroup["Cpus_allowed_list:"]) != self.allowed
                or docker["NanoCpus"] != quota * 10**9 or budget / period != quota
                or docker["Memory"] != memory or docker["MemorySwap"] != memory
                or int(cgroup["memory.max"]) != memory or cgroup["memory.swap.max"] != "0"
                or docker["PidsLimit"] != 2048 or cgroup["pids.max"] != "2048"):
                raise RuntimeError(f"{service}: unexpected limits/affinity {docker} {cgroup}; expected mask {self.allowed}")
            report[service] = {"container_id": cid, "container_name": info["Name"].lstrip("/"),
                               "pid": info["State"]["Pid"], "image_id": info["Image"],
                               "docker": docker, "cgroup": cgroup}

        def mounted_volume(service, destination, writable):
            matches = [m for m in mounts[service]
                       if m["Type"] == "volume" and m["Destination"] == destination and m["RW"] == writable]
            if len(matches) != 1:
                raise RuntimeError(f"{service}: missing volume at {destination}")
            return matches[0]

        data = mounted_volume("mysql", "/var/lib/mysql", True)
        socket = mounted_volume("mysql", SERVER_SOCKET_DIR, True)
        history_socket = mounted_volume("history", HISTORY_SOCKET_DIR, False)
        if (socket["Name"] != history_socket["Name"] or socket["Source"] != history_socket["Source"]
            or data["Source"] == socket["Source"]
            or {data["Source"], socket["Source"]} & self.volume_sources):
            raise RuntimeError("MySQL needs fresh, separate data and shared socket volumes in each cell")
        if any(m["Destination"] in (SERVER_SOCKET_DIR, HISTORY_SOCKET_DIR) for peer in ("frontend", "matching", "worker") for m in mounts[peer]):
            raise RuntimeError("only History may share the MySQL socket volume")
        self.volume_sources.update((data["Source"], socket["Source"]))
        report["mysql"]["data_volume"] = data["Name"]
        report["mysql"]["socket_volume"] = socket["Name"]
        report["history"]["socket_volume"] = history_socket["Name"]
        report["mysql"]["binary_sha256"] = capture("docker", "exec", database["Id"], "sh", "-ec",
                                                   'sha256sum "$(command -v mysqld)"')
        cid = report["history"]["container_id"]
        capture("docker", "exec", cid, "sh", "-ec", 'test -S "$1" && test ! -e "$2"',
                "check-socket-paths", HISTORY_SOCKET, SERVER_SOCKET)
        rendered = capture("docker", "exec", cid, "cat", "/etc/cadence/config/docker.yaml")
        default, shared = rendered.split("\n        visibility:\n", 1)
        visibility = re.split(r"\n {0,8}\S", shared, 1)[0]
        expected = HISTORY_SOCKET if arm == "unix" else TCP_ADDRESS
        fields = dict(re.findall(r'^ +([a-zA-Z]+): "?([^"\n]+)"?$', default, re.MULTILINE))
        if (fields.get("connectProtocol") != arm or fields.get("connectAddr") != expected
            or fields.get("databaseName") != "cadence" or fields.get("user") != ACCOUNT
            or fields.get("password") != PASSWORD or fields.get("maxIdleConns") != "20"
            or "maxConns" in fields or "maxConnLifetime" in fields):
            raise RuntimeError("unexpected rendered History default-store configuration")
        if f'connectAddr: "{TCP_ADDRESS}"' not in visibility or 'connectProtocol: "tcp"' not in visibility:
            raise RuntimeError("History visibility must use the stock TCP path")
        normalized = default.replace(f'connectProtocol: "{arm}"', 'connectProtocol: "<arm>"').replace(
            f'connectAddr: "{expected}"', 'connectAddr: "<address>"')
        # dockerize also renders per-container IPs outside persistence; compare only the SQL stores.
        default_store = normalized.split("\n        default:\n", 1)[1]
        config_hash = hashlib.sha256((default_store + visibility).encode()).hexdigest()
        if self.config_hash and self.config_hash != config_hash:
            raise RuntimeError("rendered History persistence configuration differs beyond transport")
        self.config_hash = config_hash
        report["history"]["rendered_default_store"] = {
            "database": fields["databaseName"], "user": ACCOUNT, "protocol": arm, "address": expected,
            "max_idle_conns": int(fields["maxIdleConns"]), "max_conns": None, "max_conn_lifetime": None,
            "normalized_sql_stores_sha256": config_hash,
        }
        write_json(self.out / f"limits-{rep:02d}-{arm}.json", report)
        return report

    def report_cell(self, key, result, resources, driver, limits, before, after, transport_before, transport_after):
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
        resource_report = json.loads(resources.read_text())
        self.cells[key] = {
            "limits": limits,
            "full_workflows_s": workload["successful_workflows_per_second"],
            "middle_half_workflows_s": middle,
            "latency_ms": workload["latency_ms"],
            "measured_seconds": workload["elapsed_seconds"],
            "successful": workload["successful"], "failed": workload["failed"], "errors": workload["errors"],
            "mysql_counter_delta": delta, "mysql_counters_per_start": {n: v / 6100 for n, v in delta.items()},
            "mysql_settings": {name: after[name] for name in (*SETTINGS, "version", "socket")},
            "transport_before": transport_before, "transport_after": transport_after,
            "resources": resource_report,
            "cpu_ms_per_success": {
                service: 1000 * resource_report["containers"][info["container_name"]]["cpu_seconds"]
                / workload["successful"]
                for service, info in limits.items()
            },
            "cgroup_extra": json.loads((self.out / f"cgroup-extra-{key}.json").read_text()),
            "driver": json.loads(driver.read_text()),
            "driver_allowed": (self.out / f"driver-cpus-{key}.txt").read_text().strip(),
        }
        if parse_cpus(self.cells[key]["driver_allowed"]) != self.allowed:
            raise RuntimeError(f"{key}: SDK driver CPU eligibility changed")
        write_json(self.out / "history-mysql-socket.json", {
            "source": (self.out / "source.txt").read_text(),
            "topology": self.topology,
            "images": self.images,
            "rust_hashes": (self.out.parent / "rust-binary.sha256").read_text().splitlines(),
            "driver_hashes": self.driver_hashes, "cells": self.cells,
        })


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Verify MySQL transports before building the A/B binaries")
    parser.add_argument("--preflight", required=True, type=Path)
    preflight(parser.parse_args().preflight)
