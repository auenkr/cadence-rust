#!/usr/bin/env bash
set -euo pipefail
root=$(git rev-parse --show-toplevel)
out=$root/out
binaries=$RUNNER_TEMP/local-history-bin/release
container=cadence-local-history
data=$(mktemp -d "$RUNNER_TEMP/cadence-local-history.XXXXXX")
cell=$out
sampler=
sdk_pid=
domain=benchmark
shape=${1:?workflow shape required}
profile=0
if [[ "$shape" == profile ]]; then
    profile=1
    shape=echo
fi
cleanup() {
    status=$?
    if [[ -n "$sampler" ]]; then kill "$sampler" 2>/dev/null || true; fi
    if [[ -n "$sdk_pid" ]]; then kill "$sdk_pid" 2>/dev/null || true; fi
    if (( status != 0 )); then
        docker logs --tail 80 "$container" > "$cell/container.log" 2>&1 || true
        tail -n 40 "$cell"/*.log || true
    fi
    docker rm -f "$container" >/dev/null 2>&1 || true
    rm -rf "$data"
}
trap cleanup EXIT

read -r server_cpus driver_cpus < <(python3 - <<'PY'
import os

cpus = sorted(os.sched_getaffinity(0))
assert len(cpus) >= 3
print(",".join(map(str, cpus[:2])), ",".join(map(str, cpus[2:])))
PY
)
printf 'server=%s\ndriver=%s\n' "$server_cpus" "$driver_cpus" > "$out/cpu-affinity.txt"

cli() {
    timeout 15 taskset -c "$driver_cpus" "$out/cadence-cli" \
        --address 127.0.0.1:7833 --transport grpc --domain "$domain" "$@"
}

create_schema() {
    mkdir -p "$work"
    cp -r "$root/go/config" "$work/config"
    # Both layouts use the already-qualified single History seed.
    sed -i 's/^  bootstrapHosts:.*/  bootstrapHosts: ["127.0.0.1:7934"]/' "$work/config/development.yaml"
    if [[ "$shape" == mixed ]]; then
        sed -i 's/^  numHistoryShards:.*/  numHistoryShards: 16/' "$work/config/development.yaml"
    fi
    cp "$work/config/development.yaml" "$work/config/development_sqlite.yaml" "$cell/"
    (
        cd "$work"
        for schema in cadence visibility; do
            db=cadence.db
            if [[ "$schema" == visibility ]]; then db=cadence_visibility.db; fi
            "$out/cadence-sql-tool" -pl sqlite --db "$db" setup -v 0.0
            "$out/cadence-sql-tool" -pl sqlite --db "$db" update-schema -d "$root/go/schema/sqlite/$schema/versioned"
        done
    ) > "$cell/schema.log" 2>&1
}

check_databases() {
    python3 - "$work" <<'PY'
import sqlite3
import sys
from pathlib import Path

for name in ("cadence.db", "cadence_visibility.db"):
    path = Path(sys.argv[1]) / name
    with sqlite3.connect(path.as_uri() + "?mode=ro", uri=True) as db:
        journal = db.execute("pragma journal_mode").fetchone()[0]
        schema = db.execute("select curr_version from schema_version").fetchone()[0]
    assert journal == "wal" and schema != "0.0", (name, journal, schema)
    print(name, path.stat().st_ino, journal, schema)
PY
}

start_cluster() {
    local opt_in=$1 phase=$2
    local log_args=()
    if [[ "$shape" == metadata ]]; then
        log_args=(-e RUST_LOG=warn,cadence_history::launcher=info)
    fi
    docker run -d --name "$container" --network host --cpuset-cpus "$server_cpus" \
        --memory 896m --memory-swap 896m --pids-limit 2048 --user "$(id -u):$(id -g)" \
        -e CADENCE_COLOCATED_HISTORY=1 -e "CADENCE_LOCAL_HISTORY=$opt_in" "${log_args[@]}" \
        -v "$binaries:/binaries:ro" -v "$work:/work" -v "$cell:/evidence" -w /work \
        --entrypoint /bin/bash cadence-local-history-ci -euc '
            wait_port() {
                for ((attempt = 0; attempt < 60; attempt++)); do
                    kill -0 "$2"
                    if (echo > "/dev/tcp/127.0.0.1/$1") 2>/dev/null; then return; fi
                    sleep 1
                done
                return 1
            }
            phase=$1
            common=(--root /work --env development --zone sqlite start --services)
            for role in frontend,matching,history worker; do
                case "$role" in
                    frontend,matching,history) binary=cadence-server; port=7833 ;;
                    worker) binary=cadence-worker; port=7939 ;;
                esac
                "/binaries/$binary" "${common[@]}" "$role" > "/evidence/$phase-$binary.log" 2>&1 &
                pid=$!
                printf "%s\n" "$pid" > "/evidence/$phase-$binary.pid"
                wait_port "$port" "$pid"
                printf "%s  %s\n" "$(sha256sum "/proc/$pid/exe" | cut -d" " -f1)" "$binary"
            done > "/evidence/$phase-binaries.sha256"
            wait -n
        ' launch "$phase" > "$cell/$phase-container-id.txt"
    for ((attempt = 0; attempt < 75; attempt++)); do
        test "$(docker inspect --format '{{.State.Running}}' "$container")" = true
        if [[ -f "$cell/$phase-binaries.sha256" ]] && diff -q "$out/rust-binaries.sha256" "$cell/$phase-binaries.sha256" >/dev/null; then
            break
        fi
        sleep 1
    done
    diff -u "$out/rust-binaries.sha256" "$cell/$phase-binaries.sha256"
    docker top "$container" -eo pid,args > "$cell/$phase-processes.txt"
    docker inspect --format '{{json .HostConfig}}' "$container" > "$cell/$phase-container-config.json"
    jq -e --arg cpus "$server_cpus" '.CpusetCpus == $cpus and .Memory == 939524096 and .MemorySwap == .Memory' \
        "$cell/$phase-container-config.json" > /dev/null
}

register() {
    for ((attempt = 0; attempt < 30; attempt++)); do
        if cli domain register --rd 1 || cli domain describe; then break; fi
        sleep 2
    done
    cli domain describe
}

run_sdk() {
    timeout 900 taskset -c "$driver_cpus" "$out/sdk" -endpoint 127.0.0.1:7933 \
        -domain "$domain" -payload-bytes 1024 "$@"
}

report_calls() {
    local phase=$1 snapshot=${2:-$1} pid seen total
    pid=$(cat "$cell/$phase-cadence-server.pid")
    seen=$(grep -c '^local_history_calls ' "$cell/$phase-cadence-server.log" || true)
    docker exec "$container" /bin/bash -c 'kill -USR1 "$1"' report "$pid"
    for ((attempt = 0; attempt < 10; attempt++)); do
        total=$(grep -c '^local_history_calls ' "$cell/$phase-cadence-server.log" || true)
        if (( total >= seen + 6 )); then break; fi
        sleep 1
    done
    test "$total" = "$((seen + 6))"
    grep '^local_history_calls ' "$cell/$phase-cadence-server.log" | tail -6 > "$cell/$snapshot-local-calls.txt"
}

run_mixed() {
    cell=$out/mixed
    work=$data/mixed
    mkdir -p "$cell"
    create_schema
    start_cluster 1 initial
    register > "$cell/domain.log" 2>&1
    check_databases > "$cell/db-before.txt"
    local requests=800 remote=127.0.0.1:17934 local_addr=127.0.0.1:7934
    local before after first_pid second_pid
    start_go_history() {
        local phase=$1
        docker exec -d "$container" /bin/bash -ec '
            phase=$1
            printf "%s\n" "$$" > "/evidence/$phase-go-history.pid"
            export HISTORY_PORT=17934 HISTORY_PORT_GRPC=17834 HISTORY_PORT_PPROF=17937
            exec /binaries/cadence-go-server --root /work --env development --zone sqlite \
                start --services history > "/evidence/$phase-go-history.log" 2>&1
        ' start "$phase"
        for ((attempt = 0; attempt < 90; attempt++)); do
            if [[ -s "$cell/$phase-go-history.pid" ]] && (echo > /dev/tcp/127.0.0.1/17834) 2>/dev/null; then break; fi
            sleep 1
        done
        local pid
        pid=$(cat "$cell/$phase-go-history.pid")
        docker exec "$container" sha256sum "/proc/$pid/exe" > "$cell/$phase-go-history.sha256"
        test "$(cut -d' ' -f1 "$cell/$phase-go-history.sha256")" = "$(cut -d' ' -f1 "$out/go-history-built.sha256")"
    }
    wait_split() {
        local phase=$1
        for ((attempt = 0; attempt < 45; attempt++)); do
            if cli admin history_host describe --had "$remote" --pf > "$cell/go-owner-$phase.json" 2>&1 &&
                cli admin history_host describe --had "$local_addr" --pf > "$cell/rust-owner-$phase.json" 2>&1 &&
                jq -es --arg remote "$remote" --arg local "$local_addr" '
                    .[0].address == $remote and .[1].address == $local
                    and (.[0].shardIDs | length) > 0 and (.[1].shardIDs | length) > 0
                    and ([.[].shardIDs[]] | sort) == [range(16)]
                ' "$cell/"{go,rust}"-owner-$phase.json" >/dev/null; then
                return 0
            fi
            sleep 2
        done
        cat "$cell/"{go,rust}"-owner-$phase.json"
        return 1
    }
    start_hits() {
        awk '$2 == "method=StartWorkflowExecution" { print substr($3,7) }' "$cell/$1-local-calls.txt"
    }
    run_phase() {
        local phase=$1 expected=$2
        report_calls initial "$phase-before"
        before=$(start_hits "$phase-before")
        run_sdk -shape echo -label "$phase" -requests "$requests" -warmup 0 -concurrency 16 \
            -output "$cell/$phase-sdk.json" > "$cell/$phase-sdk.log" 2>&1
        jq -e --argjson requests "$requests" '.successful == $requests and .failed == 0' "$cell/$phase-sdk.json"
        report_calls initial "$phase-after"
        after=$(start_hits "$phase-after")
        printf '%s local StartWorkflowExecution=%s total=%s\n' "$phase" "$((after-before))" "$requests" | tee -a "$cell/routing.txt"
        if [[ "$expected" == split ]]; then
            (( after - before > 0 && after - before < requests ))
        else
            (( after - before == requests ))
        fi
    }

    start_go_history initial
    first_pid=$(cat "$cell/initial-go-history.pid")
    wait_split initial
    run_phase with-go-history split
    docker exec "$container" /bin/bash -c 'kill -KILL "$1"' stop "$first_pid"
    # Ringpop must remove the dead remote owner before the local-only arm.
    for ((attempt = 0; attempt < 65; attempt++)); do
        if cli admin history_host describe --had "$local_addr" --pf > "$cell/rust-owner-promoted.json" 2>&1 &&
            jq -e '(.shardIDs | sort) == [range(16)]' "$cell/rust-owner-promoted.json" >/dev/null; then
            break
        fi
        sleep 2
    done
    jq -e '(.shardIDs | sort) == [range(16)]' "$cell/rust-owner-promoted.json"
    run_phase local-after-go-kill local
    start_go_history restarted
    second_pid=$(cat "$cell/restarted-go-history.pid")
    test "$first_pid" != "$second_pid"
    wait_split restarted
    run_phase with-go-history-restarted split
    check_databases > "$cell/db-after.txt"
    cmp "$cell/db-before.txt" "$cell/db-after.txt"
}

if [[ "$shape" == mixed ]]; then
    run_mixed
    exit 0
fi

if [[ "$shape" == metadata ]]; then
    cell=$out/bootstrap-rejection
    work=$data/invalid-bootstrap
    mkdir -p "$cell" "$work"
    cp -r "$root/go/config" "$work/config"
    sed -i 's/^  bootstrapHosts:.*/  bootstrapHosts: ["127.0.0.1:17934"]/' "$work/config/development.yaml"
    status=0
    timeout 15 docker run --rm --name "$container" --network host --cpuset-cpus "$server_cpus" \
        --memory 896m --memory-swap 896m --pids-limit 2048 --user "$(id -u):$(id -g)" \
        -e CADENCE_COLOCATED_HISTORY=1 -e CADENCE_LOCAL_HISTORY=1 \
        -v "$binaries:/binaries:ro" -v "$work:/work" -w /work \
        --entrypoint /binaries/cadence-server cadence-local-history-ci \
        --root /work --env development --zone sqlite start --services frontend,matching,history \
        > "$cell/startup.log" 2>&1 || status=$?
    echo "$status" > "$cell/startup.exit"
    test "$status" = 1
    grep -q 'requires its advertised TChannel address as the only bootstrap host' "$cell/startup.log"

    for opt_in in 0 1; do
        cell=$out/metadata-$opt_in
        work=$data/metadata-$opt_in
        mkdir -p "$cell"
        create_schema
        start_cluster "$opt_in" initial
        register > "$cell/domain.log" 2>&1
        check_databases > "$cell/db-before.txt"
        if (( opt_in )); then report_calls initial before; fi
        timeout 45 taskset -c "$driver_cpus" "$binaries/history-metadata" > "$cell/results.jsonl"
        if (( opt_in )); then report_calls initial after; fi
        check_databases > "$cell/db-after.txt"
        cmp "$cell/db-before.txt" "$cell/db-after.txt"
        python3 - "$work/cadence.db" "$cell/results.jsonl" <<'PY_PROBE'
import json
import sqlite3
import sys
from pathlib import Path

with sqlite3.connect(Path(sys.argv[1]).as_uri() + "?mode=ro", uri=True) as db:
    for row in map(json.loads, Path(sys.argv[2]).read_text().splitlines()):
        expected = int(bool(row["run_id"]))
        for table in ("executions", "current_executions"):
            count, run_id = db.execute(
                f"select count(*), lower(hex(run_id)) from {table} where workflow_id = ?",
                (row["workflow_id"],),
            ).fetchone()
            assert count == expected, (table, row, count)
            if expected:
                assert run_id == row["run_id"].replace("-", ""), (table, row, run_id)
        print(f"case={row['case']} persisted_runs={expected}")
PY_PROBE
        pid=$(cat "$cell/initial-cadence-server.pid")
        docker exec "$container" /bin/bash -c 'kill -TERM "$1"' stop "$pid"
        test "$(timeout 90 docker wait "$container")" = 0
        matching_stopped=$(grep -nm1 'Matching runtime shutdown complete ok=true' "$cell/initial-cadence-server.log" | cut -d: -f1)
        history_stopped=$(grep -nm1 'History shutdown complete' "$cell/initial-cadence-server.log" | cut -d: -f1)
        (( matching_stopped < history_stopped ))
        printf 'matching_stopped_line=%s history_stopped_line=%s\n' "$matching_stopped" "$history_stopped" > "$cell/graceful-stop.txt"
        docker rm "$container"
    done
    jq -sS 'map({case, error_type, error_code, committed: (.run_id != "")})' "$out/metadata-0/results.jsonl" > "$out/wire.json"
    jq -sS 'map({case, error_type, error_code, committed: (.run_id != "")})' "$out/metadata-1/results.jsonl" > "$out/selected.json"
    diff -u "$out/wire.json" "$out/selected.json"
    jq -e 'map(.committed) == [true, true, true, true, false, false, true]
        and (map(select(.error_code == "deadline-exceeded")) | length) == 2' "$out/selected.json"
    read -r before after < <(awk '$2 == "method=StartWorkflowExecution" { print substr($3,7) }' "$out/metadata-1/"{before,after}-local-calls.txt | xargs)
    test "$((after - before))" = 3
    exit 0
fi

run_profiler() {
    local cell=$1 prefix=$2
    local pid
    pid=$(awk '$2 == "/binaries/cadence-server" { print $1 }' "$cell/initial-processes.txt")
    test -n "$pid"
    until [[ -e "$prefix.start" || -e "$prefix.end" ]]; do sleep 0.1; done
    # Explicitly signal both attached recorders at the SDK end marker.
    # With both a PID and a command, perf may continue waiting on the PID
    # after the command exits on hosted kernels.
    sudo bash -euc '
        pid=$1 data=$2 stat_output=$3 end=$4
        export LC_ALL=C
        perf record -q -F 199 -e cpu-clock -p "$pid" --call-graph fp -o "$data" &
        recorder=$!
        perf stat -e task-clock,context-switches,cpu-migrations -p "$pid" -o "$stat_output" &
        statistics=$!
        stop_recorders() {
            kill -INT "$recorder" "$statistics" 2>/dev/null || true
            for child in "$recorder" "$statistics"; do
                status=0
                wait "$child" || status=$?
                if (( status != 0 && status != 130 )); then return "$status"; fi
            done
        }
        trap stop_recorders EXIT
        limit=$((SECONDS + 120))
        while [[ ! -e "$end" ]] && (( SECONDS < limit )); do sleep 0.1; done
        test -e "$end"
    ' profiler "$pid" "$data/perf.data" "$cell/perf-stat.txt" "$prefix.end"
    sudo perf report --stdio --no-children -i "$data/perf.data" > "$cell/perf.txt"
    sudo perf script -i "$data/perf.data" | gzip > "$cell/perf-stacks.txt.gz"
    sudo rm -f "$data/perf.data"
}

number=0
modes=(network local local network)
requests=6000
warmup=200
if [[ "$shape" == activities ]]; then
    requests=1500
    warmup=100
fi
if (( profile )); then
    modes=(network local)
    requests=2000
    warmup=100
    command -v perf
fi
for mode in "${modes[@]}"; do
    number=$((number + 1))
    cell=$out/$number-$mode
    work=$data/$number
    mkdir -p "$cell"
    opt_in=0
    if [[ "$mode" == local ]]; then opt_in=1; fi
    create_schema
    start_cluster "$opt_in" initial
    register > "$cell/domain.log" 2>&1
    check_databases > "$cell/db-before.txt"
    prefix=$cell/measurement
    taskset -c "$driver_cpus" python3 "$root/evals/benchmark/paired/collect_resources.py" \
        --start-event "$prefix.start" --end-event "$prefix.end" --ready-event "$prefix.ready" \
        --event-timeout 900 --interval 0.05 --output "$cell/resources.json" \
        --extra-output "$cell/cgroups.json" --containers "$container" > "$cell/resources.log" 2>&1 &
    sampler=$!
    if (( profile )); then
        run_profiler "$cell" "$prefix" > "$cell/perf.log" 2>&1 &
        profiler=$!
    fi
    run_sdk -shape "$shape" -label "$mode" -requests "$requests" -warmup "$warmup" -concurrency 128 \
        -measurement-start-file "$prefix.start" -measurement-end-file "$prefix.end" \
        -collector-ready-file "$prefix.ready" -output "$cell/sdk.json" > "$cell/sdk.log" 2>&1
    wait "$sampler"
    sampler=
    if (( profile )); then wait "$profiler"; fi
    jq -e --argjson expected "$requests" '.successful == $expected and .failed == 0 and (.errors | length == 0)' "$cell/sdk.json"
    if [[ "$opt_in" == 1 ]]; then
        report_calls initial
        awk -v minimum="$requests" '$2 !~ /RecordActivityTaskStarted/ && substr($3,7)+0 < minimum * 0.95 { exit 1 }' "$cell/initial-local-calls.txt"
    else
        ! grep -q '^local_history_calls ' "$cell/initial-cadence-server.log"
    fi
    check_databases > "$cell/db-after.txt"
    cmp "$cell/db-before.txt" "$cell/db-after.txt"
    test "$(docker inspect --format '{{.State.Running}} {{.State.OOMKilled}} {{.RestartCount}}' "$container")" = "true false 0"
    docker rm -f "$container"
done

python3 - "$out" <<'PY' | tee "$out/report.md"
import json
import sys
from pathlib import Path

out = Path(sys.argv[1])
print("| Cell | Full workflows/s | Middle-half workflows/s | p95 ms | p99 ms | CPU ms/success | Peak cgroup MiB | Errors |")
print("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
for path in sorted(out.glob("[1-4]-*")):
    sdk = json.loads((path / "sdk.json").read_text())
    resources = json.loads((path / "resources.json").read_text())["containers"]["cadence-local-history"]
    latencies = sdk["latency_ms"]
    cpu = resources["cpu_seconds"] * 1000 / sdk["successful"]
    memory = resources["peak_cgroup_memory_bytes"] / 2**20
    samples = json.loads((path / "sdk-samples.json").read_text())
    completion = sorted(row["start_unix_nano"] + row["latency_ms"] * 1e6 for row in samples)
    lo, hi = len(completion) // 4, len(completion) * 3 // 4
    middle = (hi - lo) * 1e9 / (completion[hi] - completion[lo])
    print(f"| {path.name} | {sdk['successful_workflows_per_second']:.2f} | {middle:.2f} | {latencies['p95']:.1f} | "
          f"{latencies['p99']:.1f} | {cpu:.3f} | {memory:.2f} | {sdk['failed']} |")
PY

if [[ "$shape" != echo ]] || (( profile )); then exit 0; fi

cell=$out/recovery
domain=cadence-samples
work=$data/recovery
mkdir -p "$cell"
create_schema
start_cluster 1 initial
register > "$cell/domain.log" 2>&1
sdk() (
    cd "$RUNNER_TEMP/samples"
    exec taskset -c "$driver_cpus" "$out/signalcounter" "$@"
)
start_sdk_worker() {
    (
        cd "$RUNNER_TEMP/samples"
        exec taskset -c "$driver_cpus" "$out/signalcounter" -m worker
    ) > "$cell/$1.log" 2>&1 &
    sdk_pid=$!
}
start_sdk_worker sdk-worker
sdk -m trigger > "$cell/trigger.log" 2>&1
[[ $(cat "$cell/trigger.log") =~ signal_counter_[0-9a-f-]+ ]]
workflow_id=${BASH_REMATCH[0]}
run_id=$(sed -nE 's/.*"RunID"[[:space:]]*:[[:space:]]*"([[:xdigit:]-]+)".*/\1/p' "$cell/trigger.log")
[[ "$run_id" =~ ^[[:xdigit:]-]{36}$ ]]
history() { cli workflow show -w "$workflow_id" -r "$run_id"; }
for ((attempt = 0; attempt < 30; attempt++)); do
    if history > "$cell/history-ready.txt" 2>&1 && grep -qi DecisionTaskCompleted "$cell/history-ready.txt"; then break; fi
    sleep 2
done
grep -qi DecisionTaskCompleted "$cell/history-ready.txt"
kill "$sdk_pid"
wait "$sdk_pid" || true
sdk_pid=
sdk -m signal -w "$workflow_id" -sig 3 > "$cell/signal.log" 2>&1
history > "$cell/history-before.txt"
grep -qi WorkflowExecutionSignaled "$cell/history-before.txt"
before=$(grep -ci DecisionTaskCompleted "$cell/history-before.txt")
test "$before" = "$(grep -ci DecisionTaskCompleted "$cell/history-ready.txt")"
test "$(grep -ci DecisionTaskScheduled "$cell/history-before.txt")" -gt "$before"
check_databases > "$cell/db-before.txt"
report_calls initial
docker kill --signal KILL "$container"
test "$(docker inspect --format '{{.State.ExitCode}} {{.State.OOMKilled}}' "$container")" = '137 false'
docker rm "$container"
start_cluster 1 restarted
check_databases > "$cell/db-after.txt"
cmp "$cell/db-before.txt" "$cell/db-after.txt"
start_sdk_worker sdk-worker-restarted
after=0
for ((attempt = 0; attempt < 30; attempt++)); do
    if history > "$cell/history-after.txt" 2>&1; then
        after=$(grep -ci DecisionTaskCompleted "$cell/history-after.txt" || true)
        if (( after > before )); then break; fi
    fi
    sleep 2
done
test "$after" -gt "$before"
printf 'Workflow %s run %s completed decisions %s -> %s after SIGKILL\n' \
    "$workflow_id" "$run_id" "$before" "$after" | tee "$cell/result.txt"
run_sdk -shape echo -label restarted -requests 20 -warmup 5 -concurrency 4 -output "$cell/sdk.json" > "$cell/sdk.log" 2>&1
jq -e '.successful == 20 and .failed == 0' "$cell/sdk.json"
report_calls restarted
