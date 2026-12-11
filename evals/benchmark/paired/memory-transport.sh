#!/usr/bin/env bash
set -euo pipefail
root=$(git rev-parse --show-toplevel)
out=$root/out
binaries=$RUNNER_TEMP/memory-transport-bin
container=cadence-memory-transport
data=$(mktemp -d "$RUNNER_TEMP/cadence-memory-transport.XXXXXX")
cell=$out
sampler=
prefix=
sdk_pid=
domain=benchmark
shape=${1:?workflow shape required}
cleanup() {
    status=$?
    if [[ -n "$sampler" ]]; then
        touch "$prefix.end"
        kill "$sampler" 2>/dev/null || true
    fi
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
    # Keep both service links on their normal gRPC transport.
    printf '\nsystem.enableGRPCOutbound:\n  - value: true\n' >> "$work/config/dynamicconfig/development.yaml"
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
    assert journal == "wal" and schema == "0.1", (name, journal, schema)
    identity = path.stat()
    print(name, identity.st_dev, identity.st_ino, journal, schema)
PY
}

start_cluster() {
    local mode=$1 phase=$2
    docker run -d --name "$container" --network host --cpuset-cpus "$server_cpus" \
        --memory 896m --memory-swap 896m --pids-limit 2048 --user "$(id -u):$(id -g)" \
        -e TOKIO_WORKER_THREADS=2 -e "TRANSPORT=$mode" \
        -e RUST_LOG=warn,cadence_history::launcher=info \
        -v "$binaries:/binaries:ro" -v "$work:/work" -v "$cell:/evidence" -w /work \
        --entrypoint /bin/bash cadence-memory-transport-ci -euc '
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
            {
                if [[ "$TRANSPORT" == memory ]]; then
                    export CADENCE_MEMORY_GRPC_PEERS=127.0.0.1:7834,127.0.0.1:7835
                fi
                export CADENCE_MEMORY_GRPC_SNAPSHOT=/evidence/transport-live.tsv
                start_role server cadence-server frontend,matching,history 7833 shared
                unset CADENCE_MEMORY_GRPC_SNAPSHOT CADENCE_MEMORY_GRPC_PEERS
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
    diff -u <(sort "$out/rust-binaries.sha256") <(cut -d' ' -f1-3 "$cell/$phase-binaries.sha256" | sort -u)
    docker top "$container" -eo pid,args > "$cell/$phase-processes.txt"
    docker inspect --format '{{json .HostConfig}}' "$container" > "$cell/$phase-container-config.json"
    jq -e --arg cpus "$server_cpus" '.CpusetCpus == $cpus and .Memory == 939524096 and .MemorySwap == .Memory and .NanoCpus == 0' \
        "$cell/$phase-container-config.json" > /dev/null
    grep -q 'outbound transport to History/Matching: Grpc' "$cell/$phase-"*.log
}

register() {
    for ((attempt = 0; attempt < 30; attempt++)); do
        if cli domain register --rd 1 || cli domain describe; then break; fi
        sleep 2
    done
    cli domain describe
}

measure_cells() {
    number=0
    concurrency=128
    modes=(tcp memory memory tcp)
    if [[ "${REVERSE:-false}" == true ]]; then modes=(memory tcp tcp memory); fi
    requests=6000
    warmup=200
    if [[ "$shape" == activities ]]; then
        requests=1500
        warmup=100
    fi
    if [[ "$shape" == smoke ]]; then
        shape=echo
        requests=80
        warmup=10
        concurrency=4
        modes=(tcp memory)
    fi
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
        taskset -c "$driver_cpus" "$out/sdk" -endpoint 127.0.0.1:7933 -domain "$domain" -payload-bytes 1024 \
            -shape "$shape" -label "$mode" -requests "$requests" -warmup "$warmup" -concurrency "$concurrency" \
            -measurement-start-file "$prefix.start" -measurement-end-file "$prefix.end" \
            -collector-ready-file "$prefix.ready" -output "$cell/sdk.json" > "$cell/sdk.log" 2>&1 &
        sdk_pid=$!
        taskset -c "$driver_cpus" python3 "$root/evals/benchmark/paired/memory-transport.py" \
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

    python3 "$root/evals/benchmark/paired/memory-transport.py" "$out" | tee "$out/report.md"
}

measure_cells
