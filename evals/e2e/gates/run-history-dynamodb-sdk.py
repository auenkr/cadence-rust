#!/usr/bin/env python3
"""Replace only Go History. Keep shared event nodes and the other stores on SQLite."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import signal
import socket
import subprocess
import time
import uuid


ROOT = Path(__file__).resolve().parents[3]
TABLE = "cadence-history-local"
ENDPOINT = os.environ["AWS_ENDPOINT_URL_DYNAMODB"]


def retry(probe, label, seconds=60):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        result = probe()
        if result:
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


def dynamodb(operation, **kwargs):
    command = [
        "aws", "dynamodb", operation, "--endpoint-url", ENDPOINT,
        "--table-name", TABLE, "--output", "json",
    ]
    for name, value in kwargs.items():
        command.extend([f"--{name.replace('_', '-')}", json.dumps(value) if not isinstance(value, str) else value])
    if operation in {"scan", "get-item"}:
        command.append("--consistent-read")
    return json.loads(subprocess.check_output(command, text=True, timeout=15))


def database_ready():
    command = [
        "aws", "dynamodb", "list-tables", "--endpoint-url", ENDPOINT,
        "--cli-connect-timeout", "2", "--cli-read-timeout", "2", "--limit", "1",
    ]
    return subprocess.run(command, check=False, stdout=subprocess.DEVNULL,
                          stderr=subprocess.DEVNULL).returncode == 0


def current_workflow(workflow):
    digest = hashlib.sha256(workflow.encode()).hexdigest()
    rows = dynamodb(
        "scan", filter_expression="sk = :current AND contains(pk, :digest)",
        expression_attribute_values={":current": {"S": "current"}, ":digest": {"S": digest}},
    )["Items"]
    if not rows:
        return None
    assert len(rows) == 1, rows
    return rows[0]


def shard_range(shard):
    row = dynamodb("get-item", key={"pk": {"S": f"shard#{shard}"}, "sk": {"S": "shard"}})
    return int(row["Item"]["range_id"]["N"])


def configure(work):
    source = ROOT / "go" / "config"
    config = work / "config"
    rust_config = work / "rust-config"
    config.mkdir()
    rust_config.mkdir()
    shutil.copy(source / "base.yaml", config)
    shutil.copy(source / "base.yaml", rust_config)
    dynamic = work / "dynamic.yaml"
    dynamic.write_text(
        (source / "dynamicconfig" / "development.yaml").read_text()
        + "\nsystem.enableGRPCOutbound:\n  - value: true\n"
    )
    development = (source / "development.yaml").read_text()
    development = re.sub(r"\$\{[A-Z_]+:(\d+)\}", r"\1", development)
    development = development.replace("config/dynamicconfig/development.yaml", str(dynamic))
    (config / "development.yaml").write_text(development)
    (rust_config / "development.yaml").write_text(development)
    sqlite = (source / "development_sqlite.yaml").read_text()
    for filename in ["cadence.db", "cadence_visibility.db"]:
        sqlite = sqlite.replace(f'"{filename}"', json.dumps(str(work / filename)))
    (config / "development_sqlite.yaml").write_text(sqlite)
    (rust_config / "development_sqlite.yaml").write_text(
        sqlite.replace("persistence:\n", f"persistence:\n  historyExecutionDynamoDB:\n    table: {TABLE}\n    bootstrap: true\n", 1)
    )
    return config, rust_config


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--go-server", type=Path, required=True)
    parser.add_argument("--history", type=Path, required=True)
    parser.add_argument("--sdk", type=Path, required=True)
    parser.add_argument("--dynamodb-container", required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    config, rust_config = configure(out)
    env = dict(os.environ)
    env.update(CADENCE_ENVIRONMENT="development", CADENCE_TCHANNEL_PEER="127.0.0.1:7933")
    domain = f"history-dynamodb-{uuid.uuid4().hex}"
    workflow = f"pending-{uuid.uuid4().hex}"
    env["CADENCE_MIXED_MATCHING_DOMAIN"] = domain
    processes = []

    def start(name, command):
        with (out / f"{name}.log").open("ab") as log:
            process = subprocess.Popen(command, cwd=out, env=env, stdout=log, stderr=subprocess.STDOUT)
        processes.append(process)
        return process

    def sdk(name, **sdk_env):
        with (out / f"{name}.log").open("w") as log:
            result = subprocess.run([args.sdk.resolve()], env={**env, **sdk_env}, stdout=log,
                                    stderr=subprocess.STDOUT, timeout=90, check=False)
        (out / f"{name}.exit").write_text(f"{result.returncode}\n")
        result.check_returncode()
        return (out / f"{name}.log").read_text()

    go_services = "frontend,matching,worker"
    history_command = [
        args.history.resolve(), "--config", rust_config, "--root", out,
        "--env", "development", "--zone", "sqlite", "start", "--services", "history",
    ]
    try:
        retry(database_ready, "DynamoDB Local before service startup")
        go = start("go-peers", [args.go_server.resolve(), "--config", config, "--zone", "sqlite", "start",
                                "--auto-setup", "--services", go_services])
        retry(lambda: listening(7833, go), "Go Frontend and SQLite", 120)
        history = start("history", history_command)
        retry(lambda: listening(7834, history), "standalone Rust History", 120)

        seed = sdk("sdk-seed", CADENCE_HISTORY_DYNAMODB_SEED=workflow)
        run = re.search(r"DYNAMODB_SEEDED_RUN_ID=([a-f0-9-]+)", seed).group(1)
        before = retry(lambda: current_workflow(workflow), "published DynamoDB current run")
        shard = int(before["pk"]["S"].split("#")[1])
        range_before = shard_range(shard)
        history.send_signal(signal.SIGKILL)
        assert history.wait(timeout=15) == -signal.SIGKILL
        subprocess.run(["docker", "restart", args.dynamodb_container], check=True, timeout=45)
        retry(database_ready, "DynamoDB Local after restart")
        assert current_workflow(workflow) == before
        assert shard_range(shard) == range_before

        # Runtime uses read-only schema verification on the recovered table.
        sqlite = rust_config / "development_sqlite.yaml"
        sqlite.write_text(sqlite.read_text().replace("bootstrap: true", "bootstrap: false"))
        history = start("history-restarted", history_command)
        retry(lambda: listening(7834, history), "restarted standalone Rust History", 120)
        range_after = retry(lambda: (current if (current := shard_range(shard)) > range_before else None),
                            "renewed DynamoDB shard ownership")
        result = sdk("sdk-recovery", CADENCE_MIXED_RESTART_WORKFLOW_ID=workflow,
                     CADENCE_MIXED_RESTART_TASK_LIST=workflow, CADENCE_HISTORY_DYNAMODB_EXPECT_RUN=run)
        assert "Existing Go SDK resumed and completed the pre-restart workflow/activity" in result
        after = current_workflow(workflow)
        assert after["revision"] != before["revision"]
        assert go.poll() is None and history.poll() is None
        (out / "results.json").write_text(json.dumps({
            "workflowId": workflow, "runId": run, "goServices": go_services.split(","),
            "historyShard": shard, "rangeBefore": range_before, "rangeAfter": range_after,
            "currentRevisionBefore": before["revision"]["S"],
            "currentRevisionAfter": after["revision"]["S"],
            "activityCompletions": 1, "workflowCompletions": 1,
        }, indent=2) + "\n")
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
