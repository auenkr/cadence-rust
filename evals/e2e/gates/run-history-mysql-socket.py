#!/usr/bin/env python3
"""Qualify a co-located standalone History with Go Frontend, Matching and Worker."""
import argparse
import json
import os
from pathlib import Path
import re
import shutil
import signal
import socket
import stat
import subprocess
import time
import uuid


ROOT = Path(__file__).resolve().parents[3]
DEFAULT_USER = "history_socket_default"
VISIBILITY_USER = "history_socket_visibility"
PASSWORD = "history_socket_fixture"
GO_SERVICES = "frontend,matching,worker"
SERVER_SOCKET = "/cadence-mysql-server/mysql.sock"


def wait_for(probe, label, seconds=90):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if result := probe():
            return result
        time.sleep(1)
    raise RuntimeError(f"timed out waiting for {label}")


def listening(port, process):
    if process.poll() is not None:
        raise RuntimeError(f"{process.args[0]} exited with {process.returncode}")
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=1):
            return True
    except OSError:
        return False


def configure(out, tcp, unix, root_password):
    source = ROOT / "go" / "config"
    go = out / "config"
    go.mkdir()
    shutil.copyfile(source / "base.yaml", go / "base.yaml")
    shutil.copyfile(source / "dynamicconfig/development.yaml", out / "go-dynamic.yaml")
    (out / "history-dynamic.yaml").write_text(
        (out / "go-dynamic.yaml").read_text() + "\nsystem.enableGRPCOutbound:\n  - value: true\n"
    )

    def development(path, source_file, dynamic):
        config = re.sub(r"\${[A-Z_]+:(\d+)}", r"\1", source_file.read_text())
        config = config.replace("config/dynamicconfig/development.yaml", str(dynamic))
        path.write_text(config)

    development(go / "development.yaml", source / "development.yaml", out / "go-dynamic.yaml")

    def store(name, address, protocol, user, password, limit, idle):
        return (
            f"    mysql-{name}:\n      sql:\n        pluginName: mysql\n"
            f"        databaseName: cadence{'_visibility' if name == 'visibility' else ''}\n"
            f"        connectAddr: {json.dumps(str(address))}\n        connectProtocol: {protocol}\n"
            f"        user: {user}\n        password: {json.dumps(password)}\n"
            f"        maxConns: {limit}\n        maxIdleConns: {idle}\n"
        )

    header = (
        "persistence:\n  defaultStore: mysql-default\n  visibilityStore: mysql-visibility\n"
        "  numHistoryShards: 4\n  datastores:\n"
    )
    (go / "development_mysql.yaml").write_text(
        header + store("default", tcp, "tcp", "root", root_password, 20, 20)
        + store("visibility", tcp, "tcp", "root", root_password, 2, 2)
    )
    history = out / "history-unix.yaml"
    development(history, ROOT / "rust/config/development.yaml", out / "history-dynamic.yaml")
    common = history.read_text().split("\nringpop:", 1)[1]
    visibility = store("visibility", tcp, "tcp", VISIBILITY_USER, PASSWORD, 2, 2)
    for protocol, address in (("unix", unix), ("tcp", tcp)):
        (out / f"history-{protocol}.yaml").write_text(
            header + store("default", address, protocol, DEFAULT_USER, PASSWORD, 0, 20)
            + visibility + "\nringpop:" + common
        )
    return go


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for binary in ("go-server", "rust-history-binary", "sdk", "out"):
        parser.add_argument(f"--{binary}", type=Path, required=True)
    args = parser.parse_args()
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    container = os.environ["CADENCE_MYSQL_DOCKER_CONTAINER"]
    tcp = os.environ["CADENCE_MYSQL_ADDR"]
    unix = Path(os.environ["CADENCE_GATE_MYSQL_SOCKET_DIR"]) / "mysql.sock"
    root_password = os.environ["CADENCE_MYSQL_PASSWORD"]
    go_config = configure(out, tcp, unix, root_password)
    env = {**os.environ, "CADENCE_ENVIRONMENT": "development", "CADENCE_TCHANNEL_PEER": "127.0.0.1:7933"}
    processes = []
    results = {"goServices": GO_SERVICES.split(","), "historyHosts": 1, "phases": {},
               "executables": {}}

    def save():
        (out / "results.json").write_text(json.dumps(results, indent=2) + "\n")

    def docker(*command):
        return subprocess.check_output(["docker", *command], text=True, timeout=60).strip()

    def mysql(sql):
        return docker("exec", "-e", f"MYSQL_PWD={root_password}", container,
                      "mysql", "--protocol=TCP", "-h127.0.0.1", "-uroot", "-BN", "-e", sql)

    def start(name, command, process_env=env):
        with (out / f"{name}.log").open("w") as log:
            process = subprocess.Popen(command, cwd=out, env=process_env, stdout=log, stderr=subprocess.STDOUT)
        processes.append(process)
        if name != "strace":
            executable = subprocess.check_output(
                ["sha256sum", f"/proc/{process.pid}/exe"], text=True).split()[0]
            expected = subprocess.check_output(["sha256sum", command[0]], text=True).split()[0]
            assert executable == expected, (name, executable, expected)
            results["executables"][name] = {"pid": process.pid, "sha256": executable}
            save()
        return process

    def start_history(name, protocol):
        process = start(name, [args.rust_history_binary.resolve(), "--config", out / f"history-{protocol}.yaml",
                               "--root", out, "start", "--services", "history"])
        wait_for(lambda: listening(7834, process), "History gRPC listener")
        return process

    def stop_history(process, name, sig):
        process.send_signal(sig)
        rc = process.wait(timeout=75)
        assert rc == (-signal.SIGKILL if sig == signal.SIGKILL else 0), (name, rc)
        if sig == signal.SIGTERM:
            assert "History shutdown complete" in (out / f"{name}.log").read_text(), name

    def sdk(name, domain, **settings):
        process = start(f"sdk-{name}", [args.sdk.resolve()],
                        {**env, "CADENCE_MIXED_MATCHING_DOMAIN": domain, **settings})
        rc = process.wait(timeout=90)
        (out / f"sdk-{name}.exit").write_text(f"{rc}\n")
        assert rc == 0, f"SDK {name} exited {rc}"
        return (out / f"sdk-{name}.log").read_text()

    def current_run(workflow):
        return mysql(f"SELECT LOWER(HEX(run_id)) FROM cadence.current_executions WHERE workflow_id='{workflow}';")

    def seed(name):
        domain = f"socket-{name}-{uuid.uuid4().hex[:12]}"
        workflow = f"echo-{uuid.uuid4().hex}"
        output = sdk(f"{name}-seed", domain, CADENCE_HISTORY_RESTART_SEED=workflow)
        run = re.search(r"DYNAMODB_SEEDED_RUN_ID=([a-f0-9-]+)", output).group(1)
        assert current_run(workflow) == run.replace("-", ""), (name, run)
        results["phases"][name] = {"domain": domain, "workflowId": workflow, "runId": run}
        save()

    def finish(name):
        proof = results["phases"][name]
        workflow, run = proof["workflowId"], proof["runId"]
        assert current_run(workflow) == run.replace("-", ""), (name, run)
        output = sdk(f"{name}-recovery", proof["domain"], CADENCE_MIXED_RESTART_WORKFLOW_ID=workflow,
                     CADENCE_MIXED_RESTART_TASK_LIST=workflow, CADENCE_HISTORY_RESTART_EXPECT_RUN=run)
        assert "Existing Go SDK resumed and completed the pre-restart workflow/activity" in output
        assert current_run(workflow) == run.replace("-", ""), (name, run)
        proof.update(workflowCompletions=1, activityCompletions=1)
        save()

    def snapshot(name, protocol):
        accounts = mysql("SELECT User, Host, plugin, account_locked FROM mysql.user "
                         f"WHERE User IN ('{DEFAULT_USER}','{VISIBILITY_USER}') ORDER BY User;")
        assert accounts.splitlines() == [f"{user}\t%\tcaching_sha2_password\tN"
                                         for user in (DEFAULT_USER, VISIBILITY_USER)], accounts
        rows = mysql(
            "SELECT t.PROCESSLIST_ID, t.PROCESSLIST_USER, t.PROCESSLIST_DB, t.CONNECTION_TYPE, "
            "COALESCE((SELECT SUM(p.COUNT_EXECUTE) FROM performance_schema.prepared_statements_instances p "
            "WHERE p.OWNER_THREAD_ID=t.THREAD_ID), 0) "
            "FROM performance_schema.threads t WHERE t.PROCESSLIST_DB IN ('cadence','cadence_visibility') "
            f"OR t.PROCESSLIST_USER IN ('{DEFAULT_USER}','{VISIBILITY_USER}') ORDER BY t.PROCESSLIST_ID;"
        )
        (out / f"sessions-{name}.tsv").write_text(accounts + "\n" + rows + "\n")
        expected = {
            DEFAULT_USER: ("cadence", "Socket" if protocol == "unix" else "TCP/IP"),
            VISIBILITY_USER: ("cadence_visibility", "TCP/IP"),
        }
        seen = set()
        for _, user, schema, transport, executes in (row.split("\t") for row in rows.splitlines()):
            if user in expected:
                assert (schema, transport) == expected[user], (name, user, schema, transport)
                if int(executes) > 0:
                    seen.add(user)
            else:
                assert transport == "TCP/IP", (name, user, transport)
                seen.add("peer")
        return seen == {DEFAULT_USER, VISIBILITY_USER, "peer"}

    def socket_info():
        assert unix.is_socket() and not os.access(unix.parent, os.W_OK)
        info = {}
        for path in (unix.parent, unix):
            s = path.stat()
            info[str(path)] = {"uid": s.st_uid, "gid": s.st_gid, "mode": oct(stat.S_IMODE(s.st_mode)),
                               "inode": s.st_ino}
        return info

    def mysql_ready():
        try:
            return mysql("SELECT 1") == "1"
        except subprocess.CalledProcessError:
            return False

    try:
        for user, schema in ((DEFAULT_USER, "cadence"), (VISIBILITY_USER, "cadence_visibility")):
            mysql(f"CREATE USER '{user}'@'%' IDENTIFIED WITH caching_sha2_password BY '{PASSWORD}'; "
                  f"GRANT SELECT, INSERT, UPDATE, DELETE ON {schema}.* TO '{user}'@'%';")
        settings = mysql("SELECT @@version, @@socket, @@innodb_flush_log_at_trx_commit, @@sync_binlog, @@log_bin;")
        assert settings.split("\t")[1:] == [SERVER_SOCKET, "1", "1", "1"], settings
        results.update(
            mysqlSettings=settings.split("\t"), socketBefore=socket_info(),
            mysqlImage=docker("inspect", "--format", "{{.Image}}", container),
            mounts=json.loads(docker("inspect", "--format", "{{json .Mounts}}", container)),
            mysqlLimits=json.loads(docker("inspect", "--format",
                                          "[{{.HostConfig.NanoCpus}},{{.HostConfig.Memory}},"
                                          "{{.HostConfig.MemorySwap}},{{.HostConfig.PidsLimit}}]", container)),
        )
        save()
        go = start("go-peers", [args.go_server.resolve(), "--config", go_config, "--zone", "mysql",
                               "start", "--auto-setup", "--services", GO_SERVICES])
        wait_for(lambda: listening(7833, go), "Go Frontend with MySQL schema", 180)
        history = start_history("history-initial", "unix")

        seed("carried")
        seed("sigkill")
        stop_history(history, "history-initial", signal.SIGKILL)
        history = start_history("history-after-kill", "unix")
        finish("sigkill")
        wait_for(lambda: snapshot("sigkill", "unix"), "Unix History and TCP peer/visibility sessions")

        seed("sigterm")
        stop_history(history, "history-after-kill", signal.SIGTERM)
        history = start_history("history-after-term", "unix")
        finish("sigterm")
        wait_for(lambda: snapshot("sigterm", "unix"), "Unix sessions after graceful restart")

        seed("mysql")
        trace_path = out / "mysql-reconnect.strace"
        # Keep the same History process alive and observe its own failed dial
        # with the pathname gone before bringing MySQL back.
        trace_path.touch()
        trace = start("strace", ["sudo", "timeout", "-s", "INT", "100s", "strace", "-f",
                                 "-e", "trace=connect", "-s", "256", "-o", trace_path,
                                 "-p", str(history.pid)])
        wait_for(lambda: "attached" in (out / "strace.log").read_text(), "strace attachment", 10)
        docker("stop", "--time", "20", container)
        assert not unix.exists(), f"MySQL did not unlink {unix}"

        def failed_dial():
            return next((line for line in trace_path.read_text().splitlines()
                         if str(unix) in line and "ENOENT" in line), None)

        results["failedSocketConnect"] = wait_for(failed_dial, "History dialing the absent socket", 45)
        results["mysqlRecoveryHistoryPid"] = history.pid
        save()
        docker("start", container)
        wait_for(mysql_ready, "MySQL after restart")
        assert history.poll() is None and go.poll() is None
        assert mysql("SELECT @@version, @@socket, @@innodb_flush_log_at_trx_commit, @@sync_binlog, @@log_bin;") == settings
        results["socketAfter"] = socket_info()
        finish("mysql")
        wait_for(lambda: snapshot("mysql", "unix"), "reopened Unix and TCP sessions after MySQL restart")
        assert trace.wait(timeout=105) == 124, "strace ended before its deadline"

        seed("fallback")
        stop_history(history, "history-after-term", signal.SIGTERM)
        history = start_history("history-fallback", "tcp")
        finish("fallback")
        finish("carried")
        wait_for(lambda: snapshot("fallback", "tcp"), "TCP default store, visibility and peer sessions")
        assert history.poll() is None and go.poll() is None
        if env.get("CADENCE_EXPERIMENT_TRANSFER_REUSE_TAIL") == "1":
            extensions = {path.name: path.read_text().count("stage=transfer_tail_extended")
                          for path in out.glob("history-*.log")}
            assert sum(extensions.values()) > 0, extensions
            results["transferSliceExtensions"] = extensions
        if env.get("CADENCE_EXPERIMENT_TRANSFER_CACHE_PAGES") == "1":
            output = out / "cache-page-sdk.json"
            proof_domain = results["phases"]["fallback"]["domain"]
            burst = start("cache-page-sdk", [
                env["CADENCE_TRANSFER_CACHE_PAGE_DRIVER"], "-endpoint", "127.0.0.1:7933",
                "-label", "cache-page-mixed", "-shape", "echo", "-domain", proof_domain,
                "-sticky=false", "-concurrency", "64", "-warmup", "16", "-requests", "256",
                "-output", output,
            ])
            assert burst.wait(timeout=120) == 0
            summary = json.loads(output.read_text())
            assert summary["successful"] == 256 and summary["failed"] == 0
            batches = (out / "history-fallback.log").read_text().count("stage=transfer_cached_page_batch")
            assert batches > 0, "SDK burst did not exercise the transfer cache-page path"
            results["transferCachePageBatches"] = batches
        results["conclusion"] = "passed"
        save()
    finally:
        for process in reversed(processes):
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()


if __name__ == "__main__":
    main()
