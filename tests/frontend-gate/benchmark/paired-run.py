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
import low_end_runtime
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
    low_end = parser.add_mutually_exclusive_group()
    low_end.add_argument("--low-end-runtime", action="store_true",
                         help="alternate stock and one-Tokio-worker all-Rust arms on a two-CPU MySQL cluster")
    low_end.add_argument("--low-end-history-pool", action="store_true",
                         help="alternate stock and 20 idle History MySQL connections on the two-CPU cluster")
    args = parser.parse_args()
    capture_sql_digest = args.database == "mysql" and args.sql_digest
    three = bool(args.control_image)
    global COMPOSE
    db_service = args.database
    if db_service == "postgres":
        COMPOSE = ROOT / "tests/docker-drop-in/docker-compose.split.postgres.yml"
    elif db_service == "cassandra":
        COMPOSE = ROOT / "tests/docker-drop-in/docker-compose.cassandra.yml"
    if args.requests < 1 or args.warmup < 0 or args.repetitions < 1 or args.payload_bytes < 0:
        parser.error("requests/repetitions must be positive and warmup nonnegative")
    rust_services = {x for x in args.rust_services.split(",") if x}
    if not rust_services <= {"frontend", "matching", "history", "worker"}:
        parser.error("bad --rust-services")
    limits = None
    if args.low_end_runtime or args.low_end_history_pool:
        if (args.database != "mysql" or rust_services != set(low_end_runtime.SERVICES)
                or three or args.sql_digest or os.environ.get("PROFILE", "0") != "0"
                or any(os.environ.get(key) not in (None, "", "0", "false") for key in (
                    "BENCH_DYNAMIC_CONFIG_EXTRA", "BENCH_HEAP_PROFILE", "BENCH_TRACE_DECISION",
                    "BENCH_MEM_REPORT", "BENCH_SQL_SLOW_MS"))):
            parser.error("the low-end comparison requires all four Rust services with stock MySQL and no other diagnostics")
        if args.requests < 1000 or args.warmup < 100 or args.repetitions < 2:
            parser.error("the low-end comparison requires at least 1000 requests, 100 warmups and two pairs")
        limits = low_end_runtime.envelope()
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
    runtime_overrides = {}
    if limits:
        override.write_text("services:\n" + "".join(
            low_end_runtime.compose_limit(name, limits) for name in low_end_runtime.MEMORY_MIB))
        if args.low_end_history_pool:
            runtime_overrides = low_end_runtime.write_history_pool_overrides(OUT)
        else:
            tuned_override = OUT / "low-end-tuned.yaml"
            tuned_override.write_text("services:\n" + "".join(
                f"  {name}:\n    environment:\n      TOKIO_WORKER_THREADS: \"1\"\n"
                for name in low_end_runtime.SERVICES))
            runtime_overrides["tuned"] = tuned_override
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
        + (f"control_image={subprocess.check_output(['docker','image','inspect',args.control_image,'--format','{{.Id}}'], text=True).strip()}\n" if three else ""))
    images = {"go": "cadence-go:ci", "rust": "cadence-rust:ci"}
    if three:
        images["control"] = args.control_image
        if os.environ.get("BENCH_AA_ARM") in ("1", "true"):
            images["aa"] = images["rust"]
    service_images = {
        arm: {service: image if service in rust_services else images["go"]
              for service in ("frontend", "matching", "history", "worker")}
        for arm, image in images.items()
    }
    if limits:
        service_images = {arm: service_images["rust"] for arm in ("baseline", "tuned")}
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
        "low_end_treatment": "history-mysql-idle-20" if args.low_end_history_pool else
                             "one-tokio-worker" if args.low_end_runtime else None,
        "database": {"mysql": "mysql:8.0", "postgres": "postgres:13", "cassandra": "cassandra:4.1"}[db_service], "rust_services": sorted(rust_services),
        "service_images": service_images,
        "transport": "TChannel",
        "cpu_memory_limits": limits or "Each service: 1 CPU/1400 MiB, DB: 1.5 CPU/1800 MiB; see resolved compose configs",
    }, indent=2) + "\n")
    try:
        for rep in range(args.repetitions):
            if three:
                # BENCH_AA_ARM=1 adds a fourth arm "aa": the candidate image again (A/A noise in the same job).
                base = ["go", "control", "rust"] + (["aa"] if os.environ.get("BENCH_AA_ARM") in ("1", "true") else [])
                order = base[rep % len(base):] + base[:rep % len(base)]
            elif limits:
                order = ["baseline", "tuned"] if rep % 2 == 0 else ["tuned", "baseline"]
            else:
                order = ["go", "rust"] if rep % 2 == 0 else ["rust", "go"]
            for arm in order:
                # Recreate the entire project, including MySQL state, for every arm.
                run(["docker", "compose", "-p", PROJECT, "down", "-v", "--remove-orphans"],
                    f"down-{rep:02d}-{arm}", env=base_env)
                arm_env = dict(base_env)
                if arm in arm_compose:
                    arm_env["COMPOSE_FILE"] = os.pathsep.join(arm_compose[arm])
                if arm in runtime_overrides:
                    arm_env["COMPOSE_FILE"] = os.pathsep.join((arm_env["COMPOSE_FILE"], str(runtime_overrides[arm])))
                if arm in ("rust", "control", "aa", "baseline", "tuned"):
                    for svc in rust_services:
                        arm_env[f"CADENCE_IMAGE_{svc.upper()}"] = args.control_image if arm == "control" else "cadence-rust:ci"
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
                    run(["docker", "top", container, "-eo", "pid,comm,args"], f"process-{rep:02d}-{arm}-{service}")
                database = subprocess.check_output(["docker", "compose", "-p", PROJECT, "ps", "-q", db_service], cwd=ROOT, env=arm_env, text=True).strip()
                identities[db_service] = json.loads(subprocess.check_output(["docker", "inspect", "--format", "{{json .}}", database], text=True))
                (OUT / f"identities-{rep:02d}-{arm}.json").write_text(json.dumps(identities, indent=2) + "\n")
                if limits:
                    runtime_ids = {service: identities[service]["container_id"] for service in expected}
                    runtime_ids[db_service] = database
                    before = low_end_runtime.inspect_runtime(runtime_ids, limits, arm == "tuned",
                                                             history_pool=args.low_end_history_pool)
                    (OUT / f"low-end-before-{rep:02d}-{arm}.json").write_text(json.dumps(before, indent=2) + "\n")
                    containers.append(before["runtime"][db_service]["container"])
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
                    sdk_command = [str(ROOT / "out/cadence-benchmark")]
                    if limits:
                        affinity = ["taskset", "-c", limits["driver_cpus"]]
                        collector_command = affinity + collector_command
                        for state in before["runtime"].values():
                            collector_command.extend(("--process-pid", state["container"], str(state["process"]["pid"])))
                        driver_time = OUT / f"driver-{rep:02d}-{arm}-c{conc}.time"
                        sdk_command = affinity + ["/usr/bin/time", "-f", "%U %S %M", "-o", str(driver_time)] + sdk_command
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
                        run(sdk_command + ["-endpoint", "127.0.0.1:7933",
                             "-domain", "benchmark", "-label", arm,
                             "-requests", str(args.requests), "-warmup", str(args.warmup),
                             "-concurrency", str(conc), "-payload-bytes", str(args.payload_bytes),
                             f"-sticky={str(args.sticky).lower()}", "-shape", args.shape,
                             *(["-target-rate", args.target_rate] if args.target_rate else []),
                             "-measurement-start-file", start_marker, "-measurement-end-file", end_marker,
                             "-collector-ready-file", ready_marker,
                             "-output", str(result)], f"run-{rep:02d}-{arm}-c{conc}",
                            env=arm_env, timeout=1800)
                        if db_service == "cassandra":
                            run(["docker", "exec", database, "nodetool", "tablestats", "-F", "json"], snap_name + "-after", check=False)
                        if capture_sql_digest:
                            sql_digest(database, f"sqldigest-{rep:02d}-{arm}-c{conc}", False)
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
                if limits:
                    after = low_end_runtime.inspect_runtime(runtime_ids, limits, arm == "tuned", after=True,
                                                            history_pool=args.low_end_history_pool)
                    (OUT / f"low-end-after-{rep:02d}-{arm}.json").write_text(json.dumps(after, indent=2) + "\n")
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
        if limits:
            low_end_runtime.write_report(OUT, args.repetitions, concurrency)
        elif three:
            three_arm_report.write(OUT, args.repetitions, concurrency)
        else:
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
