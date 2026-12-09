#!/usr/bin/env python3
"""Run alternating, fresh-database Go/Rust benchmark pairs."""
import argparse
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
import time


ROOT = Path(__file__).resolve().parents[3]
OUT = ROOT / "out" / "paired-benchmark"
COMPOSE = ROOT / "tests/docker-drop-in/docker-compose.split.yml"
PROJECT = "cadence-fm-benchmark"
EVENTS = []
sys.path.insert(0, str(ROOT / "tests/benchmark"))
from compare import compare, markdown
from render_report import render_html
import three_arm_report


def run(args, name, env=None, timeout=None, check=True):
    log = OUT / f"{name}.log"
    command = [str(x) for x in args]
    started = time.time()
    with log.open("w") as stream:
        try:
            status = subprocess.run(command, cwd=ROOT, env=env, stdout=stream,
                                    stderr=subprocess.STDOUT, timeout=timeout).returncode
        except subprocess.TimeoutExpired:
            status = 124
            stream.write(f"\nBenchmark harness timeout after {timeout} seconds\n")
    event = {"name": name, "command": shlex.join(command),
             "exit_code": status, "log": str(log.relative_to(ROOT)),
             "started_unix": started, "elapsed_seconds": time.time() - started}
    EVENTS.append(event)
    persist_events()
    if check and status:
        raise RuntimeError(f"{name} exited {status}; see {log}")
    return status


DIGEST_SQL = ("SELECT SCHEMA_NAME, COUNT_STAR, SUM_ROWS_SENT, SUM_ROWS_AFFECTED, SUM_ROWS_EXAMINED, "
              "ROUND(SUM_TIMER_WAIT/1e9,1), LEFT(REPLACE(DIGEST_TEXT, '\\n', ' '), 220) "
              "FROM performance_schema.events_statements_summary_by_digest "
              "WHERE SCHEMA_NAME LIKE 'cadence%' ORDER BY COUNT_STAR DESC LIMIT 60; "
              "SELECT COUNT(*), SUM(ROWS_SENT), SUM(ROWS_AFFECTED), EVENT_NAME, LEFT(REPLACE(SQL_TEXT, '\\n', ' '), 200) t "
              "FROM performance_schema.events_statements_history_long GROUP BY EVENT_NAME, t ORDER BY 1 DESC LIMIT 80; "
              "SELECT 'timer_tasks', COUNT(*), LENGTH(data), LEFT(HEX(data), 24) FROM cadence.timer_tasks GROUP BY 3, 4 ORDER BY 2 DESC LIMIT 30; "
              "SELECT 'timer_row', shard_id, visibility_timestamp, task_id, HEX(data) FROM cadence.timer_tasks ORDER BY shard_id, task_id LIMIT 60; ")
STATUS_SQL = ("SHOW GLOBAL STATUS WHERE Variable_name IN ('Bytes_sent','Bytes_received','Questions','Com_stmt_prepare','Com_stmt_execute','Com_select','Com_insert','Com_update','Com_delete','Com_commit');")
MYSQL_PASSIVE_STATUS = (
    STATUS_SQL + "SHOW GLOBAL STATUS WHERE Variable_name IN ("
    "'Innodb_row_lock_waits','Innodb_row_lock_time','Innodb_deadlocks',"
    "'Innodb_log_waits','Innodb_log_writes','Innodb_os_log_fsyncs','Innodb_data_fsyncs',"
    "'Innodb_buffer_pool_reads','Innodb_buffer_pool_read_requests','Innodb_buffer_pool_wait_free'); "
    "SELECT @@version AS version, @@innodb_flush_log_at_trx_commit AS innodb_flush_log_at_trx_commit,"
    " @@sync_binlog AS sync_binlog, @@log_bin AS log_bin;"
)


def mysql_status(database, name):
    run(["docker", "exec", "-e", "MYSQL_PWD=root", database, "mysql", "-uroot", "-B", "-e", MYSQL_PASSIVE_STATUS], name)
    # Default Performance Schema aggregates retain disconnected sessions.
    # Take only endpoint snapshots, outside the SDK measurement window.
    pool_sql = (
        "SHOW GLOBAL STATUS WHERE Variable_name IN ("
        "'Connections','Threads_connected','Max_used_connections','Aborted_connects',"
        "'Aborted_clients','Connection_errors_max_connections','Performance_schema_accounts_lost',"
        "'Performance_schema_digest_lost','Com_stmt_close'); "
        "SELECT USER, HOST, CURRENT_CONNECTIONS, TOTAL_CONNECTIONS "
        "FROM performance_schema.accounts WHERE USER IS NOT NULL ORDER BY USER, HOST; "
        "SELECT USER, HOST, EVENT_NAME, COUNT_STAR "
        "FROM performance_schema.events_statements_summary_by_account_by_event_name "
        "WHERE USER IS NOT NULL AND COUNT_STAR > 0 AND EVENT_NAME IN ("
        "'statement/sql/select','statement/sql/commit','statement/com/Prepare',"
        "'statement/com/Execute','statement/com/Close stmt','statement/com/Quit',"
        "'statement/com/Ping','statement/com/Reset Connection') ORDER BY USER, HOST, EVENT_NAME; "
        "SELECT SCHEMA_NAME, DIGEST_TEXT, COUNT_STAR, SUM_TIMER_WAIT "
        "FROM performance_schema.events_statements_summary_by_digest "
        "WHERE UPPER(DIGEST_TEXT) LIKE 'SELECT %MAX_ALLOWED_PACKET%' "
        "OR UPPER(DIGEST_TEXT) LIKE 'SELECT %WAIT_TIMEOUT%' "
        "ORDER BY SCHEMA_NAME, DIGEST_TEXT;"
    )
    run(["docker", "exec", "-e", "MYSQL_PWD=root", database, "mysql", "-uroot", "-B", "-e", pool_sql],
        name.replace("mysql-status-", "mysql-pool-", 1))


def mysql_workflow_digests(database, name):
    # Leave the digest consumers and general log at their stock settings.
    sql = (
        "SELECT SCHEMA_NAME,DIGEST_TEXT,COUNT_STAR,SUM_TIMER_WAIT,SUM_LOCK_TIME,SUM_ERRORS "
        "FROM performance_schema.events_statements_summary_by_digest "
        "WHERE SCHEMA_NAME = 'cadence' OR DIGEST_TEXT LIKE 'COMMIT%' "
        "ORDER BY SCHEMA_NAME,DIGEST_TEXT;"
    )
    run(["docker", "exec", "-e", "MYSQL_PWD=root", database, "mysql", "-uroot", "-B", "-e", sql], name)
    # The default digest table omits native prepared executions. Snapshot the
    # live prepared statements instead. Evicted statements and sessions that
    # have ended are excluded, so these are lower bounds.
    prepared_sql = (
        "SELECT OBJECT_INSTANCE_BEGIN, OWNER_THREAD_ID, STATEMENT_ID, SQL_TEXT, "
        "COUNT_EXECUTE,SUM_TIMER_EXECUTE,SUM_LOCK_TIME,SUM_ERRORS "
        "FROM performance_schema.prepared_statements_instances "
        "WHERE REGEXP_LIKE(SQL_TEXT, "
        "'^(INSERT INTO history_(node|tree)|UPDATE (current_executions|executions)|SELECT (range_id|next_event_id)|SELECT shard_id,domain_id,workflow_id,run_id,create_request_id)','i') "
        "ORDER BY OBJECT_INSTANCE_BEGIN;"
    )
    run(["docker", "exec", "-e", "MYSQL_PWD=root", database, "mysql", "-uroot", "-B", "-e", prepared_sql],
        name.replace("mysql-digests-", "mysql-prepared-", 1))


def process_rss(identities, key):
    # Per-process lifetime peak RSS. Cgroup samples separately cover the SDK window.
    peaks = {}
    for service, identity in identities.items():
        container = identity["Id"] if service == "mysql" else identity["container_id"]
        processes = subprocess.check_output(["docker", "top", container, "-eo", "pid,comm"], text=True)
        peaks[service] = []
        for row in processes.splitlines()[1:]:
            pid, command = row.split(maxsplit=1)
            try:
                status = Path(f"/proc/{pid}/status").read_text().splitlines()
            except FileNotFoundError:
                continue  # Transient health check process.
            for field in status:
                if field.startswith("VmHWM:"):
                    peaks[service].append({"command": command, "peak_rss_kib": int(field.split()[1])})
                    break
    (OUT / f"process-rss-{key}.json").write_text(json.dumps(peaks, indent=2) + "\n")


def sql_digest(database, name, reset):
    """Server-side SQL counters (same instrument for every arm; MySQL only, diagnostics)."""
    # Global status is cumulative: the reset snapshot is the baseline for the delta.
    # Prepared-statement executions are not in the digest table: also sample the last
    # 10000 statements (history_long) grouped by SQL text.
    sql = ("UPDATE performance_schema.setup_consumers SET ENABLED='YES' WHERE NAME='events_statements_history_long'; "
           "TRUNCATE TABLE performance_schema.events_statements_history_long; "
           "TRUNCATE TABLE performance_schema.events_statements_summary_by_digest; " + STATUS_SQL
           if reset else DIGEST_SQL + STATUS_SQL)
    if os.environ.get("PROFILE") == "2":
        # Diagnostics only (both arms): general log grouped by normalized statement text.
        sql += ("SET GLOBAL general_log=0; TRUNCATE TABLE mysql.general_log; SET GLOBAL log_output='TABLE'; SET GLOBAL general_log=1;"
                if reset else
                "SET GLOBAL general_log=0; SELECT COUNT(*), SUM(LENGTH(argument)), command_type, "
                "LEFT(REGEXP_REPLACE(SUBSTRING_INDEX(SUBSTRING_INDEX(CONVERT(argument USING latin1), '_binary', 1), \"'\", 1), '[0-9]+', 'N'), 150) t "
                "FROM mysql.general_log WHERE command_type IN ('Execute','Query') GROUP BY command_type, t ORDER BY 1 DESC LIMIT 80;")
    run(["docker", "exec", "-e", "MYSQL_PWD=root", database, "mysql", "-uroot", "-B", "-e", sql], name, check=False)


def persist_events():
    (OUT / "commands.json").write_text(json.dumps(EVENTS, indent=2) + "\n")


def prepare_measurement_files(paths):
    # The collector starts before the SDK process. Driver-side cleanup is too
    # late to stop it observing markers from an earlier attempt.
    for path in paths:
        Path(path).unlink(missing_ok=True)


def history_idle_ab_compose(resource_override, sql_arms):
    # Use each arm's identical published template as its starting point.
    template = subprocess.check_output([
        "docker", "run", "--rm", "--memory", "128m", "--memory-swap", "128m",
        "--cpus", "0.5", "--pids-limit", "64", "--entrypoint", "cat", "cadence-rust:ci",
        "/etc/cadence/config_template.yaml",
    ], text=True)
    mysql_branch, sep, remainder = template.partition('{{- else if eq $db "mysql" }}')
    mysql, next_branch, following = remainder.partition('{{- else if eq $db "postgres" }}')
    if not sep or not next_branch or "maxIdleConns:" in mysql:
        raise RuntimeError("expected the stock MySQL template without an explicit idle limit")
    default_mysql, visibility, visibility_mysql = mysql.partition("\n        visibility:\n")
    marker = '                pluginName: "mysql"\n'
    if default_mysql.count(marker) != 1 or visibility_mysql.count(marker) != 1:
        raise RuntimeError("expected one MySQL default and one visibility store in the template")
    candidate = mysql_branch + sep + default_mysql.replace(marker, marker + "                maxIdleConns: 20\n")
    candidate += visibility + visibility_mysql + next_branch + following
    overrides = {}
    configurations = ((arm, candidate) for arm in sql_arms) if sql_arms else (("rust", template), ("idle20", candidate))
    for arm, contents in configurations:
        config = OUT / f"history-config-template-{arm}.yaml"
        config.write_text(contents)
        override = OUT / f"history-pool-override-{arm}.yaml"
        override.write_text(
            "services:\n  history:\n    environment:\n"
            "      CONFIG_TEMPLATE_PATH: /benchmark-config-template.yaml\n"
            f"    volumes:\n      - {config.resolve()}:/benchmark-config-template.yaml:ro\n"
        )
        overrides[arm] = (str(COMPOSE), str(resource_override), str(override))
    return overrides


def write_summary(repetitions, concurrency):
    metadata = {"host": json.loads((OUT / "host.json").read_text()),
                "sources": (OUT / "source.txt").read_text()}
    def binary_hashes(arm):
        path = OUT.parent / f"{arm}-binary.sha256"
        if not path.exists():
            return {}
        return {f"{arm.title()} image {binary}": digest for digest, binary in
                (line.split(maxsplit=1) for line in path.read_text().splitlines() if line.strip())}

    go_hashes = binary_hashes("go")
    go_metadata = {**metadata, "binary_sha256": go_hashes}
    rust_metadata = {**metadata, "binary_sha256": {**go_hashes, **binary_hashes("rust")}}
    for conc in concurrency:
        paths = lambda kind, arm: [OUT / f"{kind}-{rep:02d}-{arm}-c{conc}.json" for rep in range(repetitions)]
        report = compare(paths("result", "go"), paths("result", "rust"),
                         go_metadata, rust_metadata, paths("resources", "go"), paths("resources", "rust"))
        if report["resources"]["status"] != "comparable":
            raise RuntimeError(f"resources are not comparable: {report['resources']}")
        prefix = OUT / f"comparison-c{conc}"
        prefix.with_suffix(".json").write_text(json.dumps(report, indent=2) + "\n")
        prefix.with_suffix(".md").write_text(markdown(report))
        prefix.with_suffix(".html").write_text(render_html(report))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--requests", type=int, default=1000)
    parser.add_argument("--warmup", type=int, default=10)
    parser.add_argument("--repetitions", type=int, default=5)
    parser.add_argument("--target-rate", default="", help="optional cap on workflow start rate (wf/s); empty = unchanged")
    parser.add_argument("--shape", default="echo", choices=["echo", "activities", "signal-timer", "child", "history"])
    parser.add_argument("--sticky", action="store_true")
    parser.add_argument("--payload-bytes", type=int, default=1024)
    parser.add_argument("--concurrency", default="1,16,64")
    parser.add_argument("--rust-services", default="frontend,matching",
                        help="comma list of services run from the Rust image in the rust arm")
    parser.add_argument("--database", choices=["mysql", "postgres", "cassandra"], default="mysql")
    parser.add_argument("--control-image", default="",
                        help="enables three-arm mode (go, control, rust candidate); docker tag of the control Rust image")
    parser.add_argument("--sql-digest", action="store_true",
                        help="enable MySQL statement consumers and digest snapshots (adds A/A noise)")
    parser.add_argument("--mysql-status", action="store_true",
                        help="capture MySQL status before SDK warmup and after history sampling")
    parser.add_argument("--mysql-history-idle-ab", action="store_true",
                        help="pair the same Rust image with stock MySQL and 20 default-store idle slots in History")
    parser.add_argument("--mysql-history-sql", action="store_true",
                        help="measure History SQL with 20 default-store idle slots, optionally paired with a Rust control")
    args = parser.parse_args()
    if args.mysql_status and (args.database != "mysql" or args.sql_digest):
        parser.error("--mysql-status requires MySQL and cannot be combined with --sql-digest")
    capture_sql_digest = args.database == "mysql" and args.sql_digest
    three = bool(args.control_image) and not args.mysql_history_sql
    global COMPOSE
    db_service = args.database
    if db_service == "postgres":
        COMPOSE = ROOT / "tests/docker-drop-in/docker-compose.split.postgres.yml"
    elif db_service == "cassandra":
        COMPOSE = ROOT / "tests/docker-drop-in/docker-compose.cassandra.yml"
    if args.requests < 1 or args.warmup < 0 or args.repetitions < 1 or args.payload_bytes < 0:
        parser.error("requests/repetitions must be positive and warmup nonnegative")
    rust_services = {x for x in args.rust_services.split(",") if x}
    all_services = {"frontend", "matching", "history", "worker"}
    if not rust_services <= all_services:
        parser.error("bad --rust-services")
    if args.mysql_history_idle_ab and (
        not args.mysql_status or three or rust_services != all_services
        or os.environ.get("PROFILE", "0") != "0" or os.environ.get("BENCH_DYNAMIC_CONFIG_EXTRA")
    ):
        parser.error("idle A/B requires all Rust services, passive MySQL capture, and stock workload settings")
    if args.mysql_history_sql and (
        not args.mysql_status or args.mysql_history_idle_ab or rust_services != all_services
        or os.environ.get("PROFILE", "0") != "0" or os.environ.get("BENCH_HEAP_PROFILE") == "1"
        or os.environ.get("BENCH_DYNAMIC_CONFIG_EXTRA") or os.environ.get("BENCH_AA_ARM") in ("1", "true")
        or args.sticky or args.shape != "echo"
    ):
        parser.error("History SQL measurement requires unprofiled, non-sticky all-Rust echo with stock dynamic config")
    profile_services = set()
    if os.environ.get("PROFILE") == "1":
        profile_services = set(os.environ.get("PROFILE_SERVICES", "history").split(","))
        if not profile_services <= rust_services:
            parser.error(f"profile services must be Rust services: {', '.join(sorted(profile_services - rust_services))}")
    concurrency = [int(value) for value in args.concurrency.split(",")]
    if not concurrency or any(value < 1 for value in concurrency):
        parser.error("concurrency must be a comma separated list of positive integers")
    OUT.mkdir(parents=True, exist_ok=True)
    env = os.environ.copy()
    override = OUT / "resource-limits.yaml"
    override.write_text("services:\n" + "".join(
        f"  {name}:\n    mem_limit: 1400m\n    memswap_limit: 1400m\n    cpus: 1.0\n    pids_limit: 2048\n"
        + ("    environment:\n"
           + ("      CADENCE_MEM_REPORT: \"1\"\n" if (os.environ.get("BENCH_MEM_REPORT") == "1" or os.environ.get("BENCH_HEAP_PROFILE") == "1") else "")
           + ("      CADENCE_HEAP_PROFILE_DIR: /tmp/heap\n" if os.environ.get("BENCH_HEAP_PROFILE") == "1" else "")
           + (f"      CADENCE_HISTORY_SQL_SLOW_MS: \"{os.environ['BENCH_SQL_SLOW_MS']}\"\n" if os.environ.get("BENCH_SQL_SLOW_MS") else "")
           + ("      CADENCE_TRACE_DECISION: \"1\"\n"
              "      RUST_LOG: warn,decision_trace=info,cadence_history::wiring::assembly::queue_v2_wiring=info\n"
              if os.environ.get("BENCH_TRACE_DECISION") == "true" else "")
           if (name == "history" or os.environ.get("BENCH_TRACE_DECISION") == "true") and (os.environ.get("BENCH_MEM_REPORT") == "1" or os.environ.get("BENCH_HEAP_PROFILE") == "1" or os.environ.get("BENCH_SQL_SLOW_MS") or os.environ.get("BENCH_TRACE_DECISION") == "true") else "")
        for name in ("frontend", "matching", "history", "worker")))
    def dyn_files(extra, tag):
        # Diagnostic: dynamic config for an arm; extra top-level keys replace base keys.
        base = subprocess.check_output(["docker", "run", "--rm", "--entrypoint", "cat", "cadence-go:ci",
                                        "/etc/cadence/dynamicconfig/development.yaml"], text=True)
        extra = extra.replace("\\n", "\n")
        keys = {l.split(":", 1)[0] for l in extra.splitlines() if l and not l[0].isspace() and not l.startswith("-")}
        kept, skip = [], False
        for l in base.splitlines():
            if l and not l[0].isspace() and not l.startswith("-"):
                skip = l.split(":", 1)[0] in keys
            if not skip:
                kept.append(l)
        dyn = OUT / f"development{tag}.yaml"
        dyn.write_text("\n".join(kept).rstrip("\n") + "\n" + extra + "\n")
        dyn_override = OUT / f"dynamic-config-override{tag}.yaml"
        dyn_override.write_text("services:\n" + "".join(
            f"  {name}:\n    volumes:\n      - {dyn.resolve()}:/etc/cadence/dynamicconfig/development.yaml:ro\n"
            for name in ("frontend", "matching", "history", "worker")))
        return (str(COMPOSE), str(override), str(dyn_override))

    raw_extra = os.environ.get("BENCH_DYNAMIC_CONFIG_EXTRA", "")
    # 'ARMS|arm=<yaml>|arm=<yaml>' gives each arm (go/control/rust/aa) its own extra config;
    # arms not listed use the image defaults. Plain text applies to every arm.
    arm_compose = {}
    if raw_extra.startswith("ARMS|"):
        for part in raw_extra[5:].split("|"):
            arm_name, _, arm_extra = part.partition("=")
            arm_compose[arm_name.strip()] = dyn_files(arm_extra, "-" + arm_name.strip())
        compose_files = (str(COMPOSE), str(override))
    elif raw_extra:
        compose_files = dyn_files(raw_extra, "")
    else:
        compose_files = (str(COMPOSE), str(override))
    sql_arms = (("control", "rust") if args.control_image else ("rust",)) if args.mysql_history_sql else ()
    if args.mysql_history_idle_ab or sql_arms:
        arm_compose = history_idle_ab_compose(override, sql_arms)
    env["COMPOSE_FILE"] = os.pathsep.join(compose_files)
    for service in ("FRONTEND", "MATCHING", "HISTORY", "WORKER"):
        env[f"CADENCE_IMAGE_{service}"] = "cadence-go:ci"
    base_env = dict(env)
    (OUT / "source.txt").write_text(
        f"head={subprocess.check_output(['git','rev-parse','HEAD'], cwd=ROOT, text=True).strip()}\n"
        f"go_tree={subprocess.check_output(['git','rev-parse','HEAD:go'], cwd=ROOT, text=True).strip()}\n"
        f"rust_tree={subprocess.check_output(['git','rev-parse','HEAD:rust'], cwd=ROOT, text=True).strip()}\n"
        f"driver_tree={subprocess.check_output(['git','rev-parse','HEAD:tests/frontend-gate/benchmark'], cwd=ROOT, text=True).strip()}\n"
        f"go_image={subprocess.check_output(['docker','image','inspect','cadence-go:ci','--format','{{.Id}}'], text=True).strip()}\n"
        f"rust_image={subprocess.check_output(['docker','image','inspect','cadence-rust:ci','--format','{{.Id}}'], text=True).strip()}\n"
        + (f"control_image={subprocess.check_output(['docker','image','inspect',args.control_image,'--format','{{.Id}}'], text=True).strip()}\n" if args.control_image else ""))
    images = {"go": "cadence-go:ci", "rust": "cadence-rust:ci"}
    if args.mysql_history_idle_ab:
        images = {"rust": images["rust"], "idle20": images["rust"]}
    if sql_arms:
        images = {arm: args.control_image if arm == "control" else "cadence-rust:ci" for arm in sql_arms}
    if three:
        images["control"] = args.control_image
        if os.environ.get("BENCH_AA_ARM") in ("1", "true"):
            images["aa"] = images["rust"]
    service_images = {
        arm: {service: image if service in rust_services else "cadence-go:ci"
              for service in ("frontend", "matching", "history", "worker")}
        for arm, image in images.items()
    }
    if sql_arms and args.control_image:
        for service in ("frontend", "matching", "worker"):
            service_images["rust"][service] = args.control_image
    (OUT / "host.json").write_text(json.dumps({
        "runner_os": os.environ.get("RUNNER_OS"),
        "runner_arch": os.environ.get("RUNNER_ARCH"),
        "github_runner": os.environ.get("ImageOS"),
        "requests": args.requests, "warmup": args.warmup,
        "repetitions": args.repetitions, "payload_bytes": args.payload_bytes,
        "concurrency": concurrency, "sticky_execution": args.sticky, "shape": args.shape,
        "order": "three-arm: rotated go/control/rust per repetition" if three else "alternates by repetition; each arm gets a new database",
        "target_rate": float(args.target_rate) if args.target_rate else 0,
        "control_image": args.control_image or None,
        "cpu_profile_services": sorted(profile_services),
        "sql_digest": capture_sql_digest,
        "mysql_status": args.mysql_status,
        "mysql_history_idle_ab": args.mysql_history_idle_ab,
        "mysql_history_sql": args.mysql_history_sql,
        "database": {"mysql": "mysql:8.0", "postgres": "postgres:13", "cassandra": "cassandra:4.1"}[db_service], "rust_services": sorted(rust_services),
        "service_images": service_images,
        "transport": "TChannel",
        "cpu_memory_limits": "Each service: 1 CPU/1400 MiB, DB: 1.5 CPU/1800 MiB; see resolved compose configs",
    }, indent=2) + "\n")
    try:
        for rep in range(args.repetitions):
            if three:
                # BENCH_AA_ARM=1 adds a fourth arm "aa": the candidate image again (A/A noise in the same job).
                base = ["go", "control", "rust"] + (["aa"] if os.environ.get("BENCH_AA_ARM") in ("1", "true") else [])
                order = base[rep % len(base):] + base[:rep % len(base)]
            else:
                order = list(images) if rep % 2 == 0 else list(reversed(images))
            for arm in order:
                # Recreate the entire project, including MySQL state, for every arm.
                run(["docker", "compose", "-p", PROJECT, "down", "-v", "--remove-orphans"],
                    f"down-{rep:02d}-{arm}", env=base_env)
                arm_env = dict(base_env)
                if arm in arm_compose:
                    arm_env["COMPOSE_FILE"] = os.pathsep.join(arm_compose[arm])
                for svc, image in service_images[arm].items():
                    arm_env[f"CADENCE_IMAGE_{svc.upper()}"] = image
                (OUT / f"compose-{rep:02d}-{arm}.yaml").write_text(
                    subprocess.check_output(["docker", "compose", "-p", PROJECT,
                        "config"], cwd=ROOT, env=arm_env, text=True))
                run(["docker", "compose", "-p", PROJECT, "up", "-d"],
                    f"up-{rep:02d}-{arm}", env=arm_env, timeout=600)
                ready = False
                for attempt in range(60):
                    if subprocess.run(["bash", "-lc", "echo > /dev/tcp/127.0.0.1/7933"],
                                      cwd=ROOT, stdout=subprocess.DEVNULL,
                                      stderr=subprocess.DEVNULL).returncode == 0:
                        ready = True
                        break
                    time.sleep(5)
                if not ready:
                    run(["docker", "compose", "-p", PROJECT, "logs", "--no-color"],
                        f"not-ready-{rep:02d}-{arm}", env=arm_env, check=False)
                    raise RuntimeError(f"frontend did not become ready for {arm} rep {rep}")
                expected = service_images[arm]
                containers = []
                identities = {}
                for service, expected_image in expected.items():
                    container = subprocess.check_output(["docker", "compose", "-p", PROJECT,
                        "ps", "-q", service], cwd=ROOT, env=arm_env, text=True).strip()
                    actual = subprocess.check_output(["docker", "inspect", "--format",
                        "{{.Config.Image}}", container], cwd=ROOT, text=True).strip()
                    if actual != expected_image:
                        raise RuntimeError(f"{arm} arm {service} uses {actual}, expected {expected_image}")
                    name = subprocess.check_output(["docker", "inspect", "--format", "{{.Name}}", container], text=True).strip().lstrip("/")
                    containers.append(name)
                    image_id = subprocess.check_output(["docker", "inspect", "--format", "{{.Image}}", container], text=True).strip()
                    identities[service] = {"container_id": container, "container_name": name, "image": actual, "image_id": image_id}
                    if args.mysql_status:
                        identities[service]["network_addresses"] = json.loads(subprocess.check_output(
                            ["docker", "inspect", "--format", "{{json .NetworkSettings.Networks}}", container],
                            text=True))
                        run(["docker", "exec", container, "awk",
                             "/^[[:space:]]*(databaseName|maxConns|maxIdleConns|maxConnLifetime):/",
                             "/etc/cadence/config/docker.yaml"],
                            f"pool-config-{rep:02d}-{arm}-{service}")
                    run(["docker", "top", container, "-eo", "pid,comm,args"], f"process-{rep:02d}-{arm}-{service}")
                database = subprocess.check_output(["docker", "compose", "-p", PROJECT, "ps", "-q", db_service], cwd=ROOT, env=arm_env, text=True).strip()
                identities[db_service] = json.loads(subprocess.check_output(["docker", "inspect", "--format", "{{json .}}", database], text=True))
                if args.mysql_history_idle_ab or sql_arms:
                    containers.append(identities[db_service]["Name"].lstrip("/"))
                (OUT / f"identities-{rep:02d}-{arm}.json").write_text(json.dumps(identities, indent=2) + "\n")
                cli = [str(ROOT / "out/cadence-cli"), "--address", "127.0.0.1:7833", "--transport", "grpc", "--domain", "benchmark", "domain"]
                for attempt in range(30):
                    if run(cli + ["register", "--rd", "1"], f"domain-{rep:02d}-{arm}-{attempt}", env=arm_env, timeout=30, check=False) == 0:
                        break
                    if run(cli + ["describe"], f"domain-describe-{rep:02d}-{arm}-{attempt}", env=arm_env, timeout=30, check=False) == 0:
                        break
                    time.sleep(2)
                else:
                    raise RuntimeError(f"domain registration not ready for {arm}")
                for conc in concurrency:
                    result = OUT / f"result-{rep:02d}-{arm}-c{conc}.json"
                    prefix = OUT / f"measurement-{rep:02d}-{arm}-c{conc}"
                    start_marker, end_marker, ready_marker = [str(prefix) + suffix for suffix in (".start", ".end", ".ready")]
                    resources = OUT / f"resources-{rep:02d}-{arm}-c{conc}.json"
                    prepare_measurement_files((start_marker, end_marker, ready_marker, result, resources))
                    collector_command = [sys.executable, str(ROOT / "tests/benchmark/collect_resources.py"),
                        "--start-event", start_marker, "--end-event", end_marker, "--ready-event", ready_marker,
                        "--event-timeout", "1800", "--interval", "0.05", "--output", str(resources), "--extra-output", str(OUT / f"cgroup-extra-{rep:02d}-{arm}-c{conc}.json"), "--containers", *containers]
                    collector_log = OUT / f"collector-{rep:02d}-{arm}-c{conc}.log"
                    collector_started = time.time()
                    collector_stream = collector_log.open("w")
                    profiler = None
                    if profile_services and arm == "rust":
                        pids = [subprocess.check_output(["docker", "inspect", "--format", "{{.State.Pid}}", identities[s]["container_id"]], text=True).strip()
                                for s in sorted(profile_services)]
                        profiler = subprocess.Popen([sys.executable, str(ROOT / "Benchmark/profile.py"), "--start", start_marker, "--end", end_marker,
                            "--output-prefix", str(OUT / f"profile-{rep:02d}-{arm}-c{conc}"), "--flamegraph-dir", os.environ["FLAMEGRAPH_DIR"],
                            "--max-seconds", "1800", "--pids", *pids], stdout=(OUT / f"profile-{rep:02d}-{arm}-c{conc}.log").open("w"), stderr=subprocess.STDOUT)
                    monitor = subprocess.Popen(collector_command, cwd=ROOT, stdout=collector_stream, stderr=subprocess.STDOUT)
                    snap_name = f"cass-{rep:02d}-{arm}-c{conc}"
                    if db_service == "cassandra":
                        run(["docker", "exec", database, "nodetool", "tablestats", "-F", "json"], snap_name + "-before", check=False)
                    if capture_sql_digest:
                        sql_digest(database, f"sqldigest-reset-{rep:02d}-{arm}-c{conc}", True)
                    try:
                        if args.mysql_status:
                            mysql_status(database, f"mysql-status-before-{rep:02d}-{arm}-c{conc}")
                        if sql_arms:
                            mysql_workflow_digests(database, f"mysql-digests-before-{rep:02d}-{arm}-c{conc}")
                        driver_usage = OUT / f"driver-usage-{rep:02d}-{arm}-c{conc}.json"
                        # Whole-process CPU bounds measured-window CPU from above.
                        # The SDK binary and its timing markers remain unchanged.
                        run(["timeout", "--kill-after=5s", "1800s",
                             "/usr/bin/time", "--quiet", "--output", str(driver_usage), "--format",
                             '{"user_seconds":%U,"system_seconds":%S,"peak_rss_kib":%M}',
                             str(ROOT / "out/cadence-benchmark"), "-endpoint", "127.0.0.1:7933",
                             "-domain", "benchmark", "-label", arm,
                             "-requests", str(args.requests), "-warmup", str(args.warmup),
                             "-concurrency", str(conc), "-payload-bytes", str(args.payload_bytes),
                             f"-sticky={str(args.sticky).lower()}", "-shape", args.shape,
                             *(["-target-rate", args.target_rate] if args.target_rate else []),
                             "-measurement-start-file", start_marker, "-measurement-end-file", end_marker,
                             "-collector-ready-file", ready_marker,
                             "-output", str(result)], f"run-{rep:02d}-{arm}-c{conc}",
                            env={**arm_env, "LC_NUMERIC": "C"}, timeout=1810)
                        if db_service == "cassandra":
                            run(["docker", "exec", database, "nodetool", "tablestats", "-F", "json"], snap_name + "-after", check=False)
                        if capture_sql_digest:
                            sql_digest(database, f"sqldigest-{rep:02d}-{arm}-c{conc}", False)
                        if args.mysql_status:
                            mysql_status(database, f"mysql-status-after-{rep:02d}-{arm}-c{conc}")
                        if sql_arms:
                            mysql_workflow_digests(database, f"mysql-digests-after-{rep:02d}-{arm}-c{conc}")
                        if args.mysql_history_idle_ab:
                            process_rss(identities, f"{rep:02d}-{arm}-c{conc}")
                        if monitor.wait(timeout=15) != 0:
                            raise RuntimeError(f"resource collector failed; see {collector_log}")
                        print(f"[progress] rep {rep + 1}/{args.repetitions} arm={arm} c{conc} done "
                              f"({time.time() - collector_started:.0f}s)", flush=True)
                        if profiler is not None and profiler.wait(timeout=1200):
                            raise RuntimeError("profiler failed")
                    finally:
                        if monitor.poll() is None:
                            monitor.terminate()
                            try:
                                monitor.wait(timeout=5)
                            except subprocess.TimeoutExpired:
                                monitor.kill()
                                monitor.wait()
                        collector_stream.close()
                        EVENTS.append({"name": f"collector-{rep:02d}-{arm}-c{conc}", "command": shlex.join(collector_command),
                            "exit_code": monitor.returncode, "log": str(collector_log.relative_to(ROOT)),
                            "started_unix": collector_started, "elapsed_seconds": time.time() - collector_started})
                        persist_events()
                if os.environ.get("BENCH_HEAP_PROFILE") == "1" and arm in ("rust", "control"):
                    hd = OUT / f"heap-{rep:02d}-{arm}"
                    hd.mkdir(exist_ok=True)
                    run(["docker", "compose", "-p", PROJECT, "cp", "history:/tmp/heap/.", str(hd)], f"heapcp-{rep:02d}-{arm}", env=arm_env, check=False)
                    run(["docker", "compose", "-p", PROJECT, "cp", "history:/usr/local/bin/cadence-history", str(hd / "cadence-history")], f"heapbin-{rep:02d}-{arm}", env=arm_env, check=False)
                run(["docker", "compose", "-p", PROJECT, "logs", "--no-color"],
                    f"services-{rep:02d}-{arm}", env=arm_env, check=False)
                slow = sum(1 for l in (OUT / f"services-{rep:02d}-{arm}.log").read_text(errors="replace").splitlines() if "sql transaction slow" in l)
                (OUT / f"slow-sql-count-{rep:02d}-{arm}.txt").write_text(f"{slow}\n")
                run(["docker", "compose", "-p", PROJECT, "down", "-v", "--remove-orphans"],
                    f"down-after-{rep:02d}-{arm}", env=arm_env)
        if three:
            three_arm_report.write(OUT, args.repetitions, concurrency)
        elif not args.mysql_history_idle_ab and not sql_arms:
            write_summary(args.repetitions, concurrency)
    finally:
        run(["docker", "compose", "-p", PROJECT, "logs", "--no-color"],
            "final-compose-logs", env=base_env, check=False)
        cleanup_status = run(["docker", "compose", "-p", PROJECT, "down", "-v", "--remove-orphans"],
            "cleanup", env=base_env, check=False)
        persist_events()
        if cleanup_status:
            raise RuntimeError("benchmark container cleanup failed")


if __name__ == "__main__":
    main()
