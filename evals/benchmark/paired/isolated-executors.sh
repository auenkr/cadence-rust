#!/usr/bin/env bash
set -euo pipefail
root=$(git rev-parse --show-toplevel)
out=$root/out
binaries=$RUNNER_TEMP/local-history-bin/release
container=cadence-runtime-scheduling
peer=cadence-isolated-go-history
data=$(mktemp -d "$RUNNER_TEMP/cadence-runtime-scheduling.XXXXXX")
cell=$out
sampler=
prefix=
sdk_pid=
binder=
domain=benchmark
shape=${1:?workflow shape required}
order=${2:?cell order required}
pace=${3:?pace required}
cohort=${4:?cohort required}
cleanup() {
    status=$?
    if [[ -n "$sampler" ]]; then
        touch "$prefix.end"
        kill "$sampler" 2>/dev/null || true
    fi
    if [[ -n "$sdk_pid" ]]; then kill "$sdk_pid" 2>/dev/null || true; fi
    if [[ -n "$binder" ]]; then kill "$binder" 2>/dev/null || true; fi
    if (( status != 0 )); then
        docker logs --tail 80 "$container" > "$cell/container.log" 2>&1 || true
        tail -n 40 "$cell"/*.log || true
    fi
    docker rm -f "$container" "$peer" >/dev/null 2>&1 || true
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
    # Keep both service links on their normal gRPC transport.
    printf '\nsystem.enableGRPCOutbound:\n  - value: true\n' >> "$work/config/dynamicconfig/development.yaml"
    if [[ "$cohort" == mixed ]]; then
        sed -i 's/^  numHistoryShards:.*/  numHistoryShards: 16/' "$work/config/development.yaml"
    fi
    cp "$work/config/dynamicconfig/development.yaml" "$cell/dynamicconfig.yaml"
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
    identity = path.stat()
    print(name, identity.st_dev, identity.st_ino, journal, schema)
PY
}

start_cluster() {
    local mode=$1 phase=$2
    docker run -d --name "$container" --network host --cpuset-cpus "$server_cpus" \
        --memory 896m --memory-swap 896m --pids-limit 2048 --user "$(id -u):$(id -g)" \
        -e TOKIO_WORKER_THREADS=2 -e "PROBE_LAYOUT=$mode" -e "COHORT=$cohort" \
        -e RUST_LOG=warn,cadence_history::launcher=info \
        -v "$binaries:/binaries:ro" -v "$work:/work" -v "$cell:/evidence" -w /work \
        --entrypoint /bin/bash cadence-runtime-scheduling-ci -euc '
            phase=$1
            common=(--root /work --env development --zone sqlite start --services)
            wait_port() {
                for ((attempt = 0; attempt < 60; attempt++)); do
                    kill -0 "$2"
                    if (echo > "/dev/tcp/127.0.0.1/$1") 2>/dev/null; then return; fi
                    sleep 1
                done
                return 1
            }
            start_role() {
                local role=$1 binary=$2 services=$3 port=$4 layout=${5:-}
                if [[ -n "$layout" ]]; then
                    CADENCE_RUNTIME_LAYOUT="$layout" "/binaries/$binary" "${common[@]}" "$services" > "/evidence/$phase-$role.log" 2>&1 &
                else
                    "/binaries/$binary" "${common[@]}" "$services" > "/evidence/$phase-$role.log" 2>&1 &
                fi
                local pid=$!
                printf "%s\n" "$pid" > "/evidence/$phase-$role.pid"
                wait_port "$port" "$pid"
                printf "%s  %s  %s\n" "$(sha256sum "/proc/$pid/exe" | cut -d" " -f1)" "$binary" "$role"
            }
            if [[ "$COHORT" == allocator ]]; then
                arenas=2
                if [[ "$PROBE_LAYOUT" == split-one-arena ]]; then arenas=1; fi
                export _RJEM_MALLOC_CONF="confirm_conf:true,narenas:$arenas"
            fi
            {
                case "$PROBE_LAYOUT" in
                    split|split-one-arena)
                        start_role history cadence-server history 7834 split-history
                        start_role matching cadence-server matching 7835 split-matching
                        start_role frontend cadence-server frontend 7833
                        ;;
                    isolated)
                        start_role server cadence-server frontend,matching,history 7833 isolated
                        ;;
                    stock|stock-wide-pool)
                        if [[ "$PROBE_LAYOUT" == stock-wide-pool ]]; then
                            CADENCE_HISTORY_MAX_BLOCKING_THREADS=512 start_role history cadence-history history 7834
                        else
                            start_role history cadence-history history 7834
                        fi
                        start_role matching cadence-server matching 7835
                        start_role frontend cadence-server frontend 7833
                        ;;
                    *) exit 2 ;;
                esac
                unset _RJEM_MALLOC_CONF
                start_role worker cadence-worker worker 7939
            } > "/evidence/$phase-binaries.partial"
            mv "/evidence/$phase-binaries.partial" "/evidence/$phase-binaries.sha256"
            wait -n
        ' launch "$phase" > "$cell/$phase-container-id.txt"
    for ((attempt = 0; attempt < 75; attempt++)); do
        test "$(docker inspect --format '{{.State.Running}}' "$container")" = true
        if [[ -s "$cell/$phase-binaries.sha256" ]]; then break; fi
        sleep 1
    done
    local expected="$out/rust-binaries.sha256"
    if [[ "$mode" == stock || "$mode" == stock-wide-pool ]]; then
        expected="$out/stock-live-expected.sha256"
    fi
    diff -u <(sort "$expected") <(cut -d' ' -f1-3 "$cell/$phase-binaries.sha256" | sort -u)
    docker top "$container" -eo pid,args > "$cell/$phase-processes.txt"
    docker inspect --format '{{json .HostConfig}}' "$container" > "$cell/$phase-container-config.json"
    jq -e --arg cpus "$server_cpus" '.CpusetCpus == $cpus and .Memory == 939524096 and .MemorySwap == .Memory and .NanoCpus == 0' \
        "$cell/$phase-container-config.json" > /dev/null
    grep -q 'outbound transport to History/Matching: Grpc' "$cell/$phase-"*.log
    if [[ "$cohort" == stock-policy ]]; then
        local pid configured_cap
        pid=$(cat "$cell/$phase-history.pid")
        configured_cap=$(
            docker exec "$container" cat "/proc/$pid/environ" \
                | tr '\0' '\n' \
                | sed -n 's/^CADENCE_HISTORY_MAX_BLOCKING_THREADS=//p'
        )
        if [[ "$mode" == stock-wide-pool ]]; then
            test "$configured_cap" = 512
        else
            test -z "$configured_cap"
        fi
        printf '%s\n' "${configured_cap:-64 (default)}" > "$cell/$phase-history-cap.txt"
    fi
    if [[ "$cohort" == allocator ]]; then
        local arenas=2
        if [[ "$mode" == split-one-arena ]]; then arenas=1; fi
        for role in history matching frontend; do
            grep -F '<jemalloc>: -- Set conf value: narenas:' "$cell/$phase-$role.log" \
                | tail -1 > "$cell/$phase-$role-arena.txt"
            grep -Fxq "<jemalloc>: -- Set conf value: narenas:$arenas" "$cell/$phase-$role-arena.txt"
        done
    fi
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

run_mixed() {
    cell=$out/mixed
    work=$data/mixed
    mkdir -p "$cell"
    create_schema
    start_cluster isolated initial
    register > "$cell/domain.log" 2>&1
    check_databases > "$cell/db-before.txt"
    local requests=800 remote=127.0.0.1:17934 local_addr=127.0.0.1:7934
    local first_container second_container
    start_go_history() {
        local phase=$1
        docker run -d --name "$peer" --network host --cpuset-cpus "$server_cpus" \
            --memory 512m --memory-swap 512m --pids-limit 2048 --user "$(id -u):$(id -g)" \
            -e HISTORY_PORT=17934 -e HISTORY_PORT_GRPC=17834 -e HISTORY_PORT_PPROF=17937 \
            -v "$binaries:/binaries:ro" -v "$work:/work" -w /work \
            --entrypoint /binaries/cadence-go-server cadence-runtime-scheduling-ci \
            --root /work --env development --zone sqlite start --services history \
            > "$cell/$phase-go-history-container.txt"
        for ((attempt = 0; attempt < 90; attempt++)); do
            test "$(docker inspect --format '{{.State.Running}}' "$peer")" = true
            if (echo > /dev/tcp/127.0.0.1/17834) 2>/dev/null; then break; fi
            sleep 1
        done
        docker exec "$peer" sha256sum /proc/1/exe > "$cell/$phase-go-history.sha256"
        test "$(cut -d ' ' -f1 "$cell/$phase-go-history.sha256")" = "$(cut -d ' ' -f1 "$out/go-history-built.sha256")"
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
    run_phase() {
        local phase=$1
        shift
        run_sdk -shape echo -label "$phase" -requests "$requests" -warmup 0 -concurrency 16 \
            -output "$cell/$phase-sdk.json" > "$cell/$phase-sdk.log" 2>&1
        jq -e --argjson requests "$requests" '.successful == $requests and .failed == 0' "$cell/$phase-sdk.json"
        "$binaries/isolated-executor-shards" "$cell/$phase-sdk-samples.json" "$@" > "$cell/$phase-coverage.json"
        jq -e --argjson requests "$requests" '([.[]] | add) == $requests' "$cell/$phase-coverage.json"
    }

    start_go_history initial
    first_container=$(cat "$cell/initial-go-history-container.txt")
    wait_split initial
    run_phase with-go-history "$cell/"{go,rust}-owner-initial.json
    docker logs "$peer" > "$cell/initial-go-history.log" 2>&1
    docker kill --signal KILL "$peer"
    test "$(docker inspect --format '{{.State.ExitCode}} {{.State.OOMKilled}}' "$peer")" = '137 false'
    docker rm "$peer"
    # Ringpop must remove the dead remote owner before the local-only arm.
    for ((attempt = 0; attempt < 65; attempt++)); do
        if cli admin history_host describe --had "$local_addr" --pf > "$cell/rust-owner-promoted.json" 2>&1 &&
            jq -e '(.shardIDs | sort) == [range(16)]' "$cell/rust-owner-promoted.json" >/dev/null; then
            break
        fi
        sleep 2
    done
    jq -e '(.shardIDs | sort) == [range(16)]' "$cell/rust-owner-promoted.json"
    run_phase local-after-go-kill "$cell/rust-owner-promoted.json"
    start_go_history restarted
    second_container=$(cat "$cell/restarted-go-history-container.txt")
    test "$first_container" != "$second_container"
    wait_split restarted
    run_phase with-go-history-restarted "$cell/"{go,rust}-owner-restarted.json
    check_databases > "$cell/db-after.txt"
    cmp "$cell/db-before.txt" "$cell/db-after.txt"
    docker logs "$peer" > "$cell/restarted-go-history.log" 2>&1
    docker rm -f "$peer" "$container"
}

if [[ "$cohort" == mixed ]]; then
    run_mixed
    exit 0
fi

measure_cells() {
    local number=0 concurrency=128 requests warmup rate
    local -a modes pace_args=()
    case "$order:$cohort" in
        forward:placement|forward:diagnostic|forward:fixed-echo) modes=(split isolated isolated split) ;;
        reverse:placement|reverse:fixed-echo) modes=(isolated split split isolated) ;;
        forward:allocator) modes=(split split-one-arena split-one-arena split) ;;
        forward:stock-policy) modes=(stock stock-wide-pool stock-wide-pool stock) ;;
        forward:stock) modes=(stock split isolated isolated split stock) ;;
        reverse:stock) modes=(isolated split stock stock split isolated) ;;
        *) exit 2 ;;
    esac
    case "$shape" in
        echo)
            requests=6000; warmup=200; rate=120
            if [[ "$cohort" == fixed-echo || "$cohort" == stock ]]; then rate=80; fi
            ;;
        activities) requests=1500; warmup=100; rate=12 ;;
        *) exit 2 ;;
    esac
    case "$pace" in
        fixed) pace_args=(-target-rate "$rate") ;;
        saturated) ;;
        *) exit 2 ;;
    esac
    printf 'shape=%s
order=%s
pace=%s
cohort=%s
' "$shape" "$order" "$pace" "$cohort" > "$out/design.txt"
    for mode in "${modes[@]}"; do
        number=$((number + 1))
        cell=$out/$number-$mode
        work=$data/$number
        mkdir -p "$cell"
        create_schema
        start_cluster "$mode" initial
        register > "$cell/domain.log" 2>&1
        check_databases > "$cell/db-before.txt"
        prefix=$cell/measurement
        # The sampler checks the SDK process's own thread affinity via this PID.
        taskset -c "$driver_cpus" "$out/sdk" -endpoint 127.0.0.1:7933 -domain "$domain" -payload-bytes 1024 \
            -shape "$shape" -label "$mode" -requests "$requests" -warmup "$warmup" -concurrency "$concurrency" \
            "${pace_args[@]}" -measurement-start-file "$prefix.start" -measurement-end-file "$prefix.end" \
            -collector-ready-file "$prefix.ready" -output "$cell/sdk.json" > "$cell/sdk.log" 2>&1 &
        sdk_pid=$!
        taskset -c "$driver_cpus" python3 "$root/evals/benchmark/paired/isolated-executors.py" \
            "$container" "$server_cpus" "$driver_cpus" "$sdk_pid" "$cell" > "$cell/resources.log" 2>&1 &
        sampler=$!
        wait -n -p finished "$sdk_pid" "$sampler"
        if [[ "$finished" == "$sdk_pid" ]]; then
            wait "$sampler"
        else
            wait "$sdk_pid"
        fi
        sdk_pid=
        sampler=
        jq -e --argjson expected "$requests" '.successful == $expected and .failed == 0 and (.errors | length == 0)' "$cell/sdk.json"
        check_databases > "$cell/db-after.txt"
        cmp "$cell/db-before.txt" "$cell/db-after.txt"
        test "$(docker inspect --format '{{.State.Running}} {{.State.OOMKilled}} {{.RestartCount}}' "$container")" = "true false 0"
        docker rm -f "$container"
    done

    python3 "$root/evals/benchmark/paired/isolated-executors.py" "$out" | tee "$out/report.md"

}

if [[ "$pace" != recovery ]]; then
    measure_cells
    exit 0
fi

recover() {
    local mode=$1 restart=$2
    cell=$out/recovery-$mode-$restart
    domain=cadence-samples
    work=$data/recovery-$mode-$restart
    mkdir -p "$cell"
    create_schema
    start_cluster "$mode" initial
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
    stat -c '%n %s' "$work/cadence.db-wal" > "$cell/queued-wal.txt"
    test -s "$work/cadence.db-wal"
    if [[ "$restart" == crash ]]; then
        docker kill --signal KILL "$container"
        test "$(docker inspect --format '{{.State.ExitCode}} {{.State.OOMKilled}}' "$container")" = '137 false'
        docker rm "$container"
    else
        # Keep the container supervisor and Worker alive while the service drains.
        pid=$(cat "$cell/initial-server.pid")
        docker exec "$container" kill -TERM "$pid"
        status=$(timeout 120 docker wait "$container")
        test "$status" = 0
        grep -q 'History shutdown complete' "$cell/initial-server.log"
        docker rm "$container"
    fi
    start_cluster "$mode" restarted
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
    printf 'Workflow %s run %s completed decisions %s -> %s after restart\n' \
        "$workflow_id" "$run_id" "$before" "$after" | tee "$cell/result.txt"
    run_sdk -shape echo -label restarted -requests 20 -warmup 5 -concurrency 4 -output "$cell/sdk.json" > "$cell/sdk.log" 2>&1
    jq -e '.successful == 20 and .failed == 0' "$cell/sdk.json"
    docker rm -f "$container"
}
check_startup_failure() {
    cell=$out/isolated-startup-failure
    work=$data/startup-failure
    mkdir -p "$cell"
    create_schema
    taskset -c "$driver_cpus" python3 -u -c '
import socket
import time
with socket.socket() as listener:
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("0.0.0.0", 7835))
    listener.listen()
    print("ready", flush=True)
    time.sleep(120)
' > "$cell/port-blocker.log" 2>&1 &
    binder=$!
    for ((attempt = 0; attempt < 30; attempt++)); do
        kill -0 "$binder"
        if grep -qx ready "$cell/port-blocker.log"; then break; fi
        sleep 0.1
    done
    grep -qx ready "$cell/port-blocker.log"
    local status=0
    timeout 90 docker run --rm --name "$container" --network host --cpuset-cpus "$server_cpus" \
        --memory 896m --memory-swap 896m --pids-limit 2048 --user "$(id -u):$(id -g)" \
        -e TOKIO_WORKER_THREADS=2 -e CADENCE_RUNTIME_LAYOUT=isolated \
        -e RUST_LOG=warn,cadence_history::launcher=info \
        -v "$binaries:/binaries:ro" -v "$work:/work" -w /work \
        --entrypoint /binaries/cadence-server cadence-runtime-scheduling-ci \
        --root /work --env development --zone sqlite start --services frontend,matching,history \
        > "$cell/startup.log" 2>&1 || status=$?
    echo "$status" > "$cell/startup.exit"
    test "$status" = 1
    grep -q 'Matching failed' "$cell/startup.log"
    grep -qi 'address already in use' "$cell/startup.log"
    grep -q 'History shutdown complete' "$cell/startup.log"
    kill "$binder"
    wait "$binder" || true
    binder=
}

recover split crash
recover isolated crash
recover isolated graceful
check_startup_failure
