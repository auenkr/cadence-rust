"""Exercise the concrete scan/fix workflow against an isolated Cassandra schema."""
import json
import re
import subprocess
import time
import uuid


DOMAIN = "worker-scanner-fixture"
SOURCE = "worker-scanner-broken-history"
SCANNER = "worker-scanner-probe-scan"
FIXER = "worker-scanner-probe-fix"


def verify_scanner(*, work, cli, cassandra, start_worker, stop_worker, record):
    def command(name, argv):
        result = subprocess.run(argv, text=True, capture_output=True, timeout=60)
        (work / f"{name}.log").write_text(result.stdout + result.stderr)
        if result.returncode:
            raise RuntimeError(f"{name} exited {result.returncode}; see {name}.log")
        return result.stdout

    def query(name, cql):
        output = command(name, [*cassandra, "-e", cql])
        return [json.loads(line.strip()) for line in output.splitlines()
                if line.strip().startswith("{")]

    def cadence(name, domain, *options):
        return command(name, [*cli, "--domain", domain, *options])

    def start_workflow(wid, domain, workflow_type, task_list, params=None):
        payload = [] if params is None else ["--input", json.dumps(params)]
        output = cadence(f"start-{wid}", domain, "workflow", "start", "--wid", wid,
                         "--workflow_type", workflow_type, "--tasklist", task_list,
                         "--execution_timeout", "900", "--decision_timeout", "10", *payload)
        match = re.search(r"run Id: ([a-f0-9-]+)", output, re.IGNORECASE)
        if not match:
            raise RuntimeError(f"start {wid} did not return a run ID")
        return str(uuid.UUID(match.group(1)))

    def history(wid, run_id):
        path = work / f"{wid}-history.json"
        cadence(f"history-{wid}", "cadence-system", "workflow", "show", "--wid", wid,
                "--rid", run_id, "--output_filename", str(path))
        return json.loads(path.read_text())

    def completed(wid, run_id):
        end = time.monotonic() + 240
        while time.monotonic() < end:
            events = history(wid, run_id)
            last = events[-1]["eventType"]
            if last == "WorkflowExecutionCompleted":
                record(f"{wid}-completed", True, run_id)
                return
            if last in {"WorkflowExecutionFailed", "WorkflowExecutionTimedOut",
                        "WorkflowExecutionCanceled", "WorkflowExecutionTerminated"}:
                raise RuntimeError(f"{wid} ended with {last}")
            time.sleep(3)
        raise RuntimeError(f"{wid} did not complete")

    def check_blob(suffix):
        matching = []
        for path in (work / "blobstore").glob(f"*.{suffix}"):
            body = path.read_text()
            if SOURCE in body and "history_exists" in body:
                matching.append(path.name)
        record(f"history-exists-{suffix}-blob", bool(matching), json.dumps(matching))
        if not matching:
            raise RuntimeError(f"missing {suffix} blob for {SOURCE}")

    cadence("register-fixture-domain", DOMAIN, "domain", "register", "--rd", "1")
    # Go Frontend and History refresh the domain cache every ten seconds.
    time.sleep(12)
    source_run = start_workflow(SOURCE, DOMAIN, "scanner-fixture", "never-polled")
    rows = (f"SELECT JSON shard_id, run_id FROM executions WHERE workflow_id = '{SOURCE}' "
            "ALLOW FILTERING")
    concrete = [row for row in query("read-concrete-execution", rows)
                if row["run_id"] == source_run]
    if len(concrete) != 1:
        raise RuntimeError(f"expected one concrete row for {source_run}, got {concrete}")
    history_query = f"SELECT JSON node_id FROM history_node WHERE tree_id = {source_run}"
    if not query("source-history-before", history_query):
        raise RuntimeError(f"missing seeded history for {source_run}")
    command("remove-fixture-history", [*cassandra, "-e",
                                       f"DELETE FROM history_node WHERE tree_id = {source_run}"])
    if query("source-history-after-delete", history_query):
        raise RuntimeError("fixture history survived the delete")
    record("isolated-missing-history-fixture", True, source_run)

    start_worker("scan")
    # The first Worker start also registers cadence-system when it is missing.
    time.sleep(12)
    scan_run = start_workflow(SCANNER, "cadence-system", "cadence-sys-executions-scanner-workflow",
                              "cadence-sys-executions-scanner-tasklist-0",
                              {"Shards": {"List": [concrete[0]["shard_id"]]}})
    completed(SCANNER, scan_run)
    check_blob("corrupted")

    stop_worker()
    fixer_run = start_workflow(
        FIXER, "cadence-system", "cadence-sys-executions-fixer-workflow",
        "cadence-sys-executions-fixer-tasklist-0",
        {"ScannerWorkflowWorkflowID": SCANNER, "ScannerWorkflowRunID": scan_run},
    )
    queued = history(FIXER, fixer_run)
    if any(event["eventType"] == "DecisionTaskStarted" for event in queued):
        raise RuntimeError("a Worker polled the fixer during the outage")
    record("fixer-queued-during-worker-outage", True, fixer_run)

    start_worker("fix")
    completed(FIXER, fixer_run)
    check_blob("fixed")
    remaining = [row for row in query("verify-concrete-execution-removed", rows)
                 if row["run_id"] == source_run]
    record("fixer-removed-concrete-row", not remaining, json.dumps(remaining))
