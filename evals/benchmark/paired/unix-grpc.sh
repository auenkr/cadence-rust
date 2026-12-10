#!/usr/bin/env bash
set -euo pipefail
root=$(git rev-parse --show-toplevel)
out=$root/out
binaries=$RUNNER_TEMP/release
container=cadence-unix-grpc
shape=${1:?shape required}
order=${2:?order required}
data=$(mktemp -d "$RUNNER_TEMP/cadence-unix-grpc.XXXXXX")
cell=$out
sdk_pid=
sampler=

cleanup() {
    status=$?
    if [[ -n "$sdk_pid" ]]; then kill "$sdk_pid" 2>/dev/null || true; fi
    if [[ -n "$sampler" ]]; then kill "$sampler" 2>/dev/null || true; fi
    if (( status != 0 )); then
        docker logs --tail 80 "$container" > "$cell/container.log" 2>&1 || true
        for log in "$cell"/*.log; do
            printf '\n%s\n' "$log"
            tail -20 "$log" || true
        done
    fi
    docker rm -f "$container" >/dev/null 2>&1 || true
    rm -rf "$data"
}
trap cleanup EXIT

read -r server_cpus driver_cpus < <(python3 - <<'PY'
import os

cpus = sorted(os.sched_getaffinity(0))
assert len(cpus) >= 3, cpus
print(",".join(map(str, cpus[:2])), ",".join(map(str, cpus[2:])))
PY
)
printf 'server=%s\ndriver=%s\n' "$server_cpus" "$driver_cpus" > "$out/cpu-affinity.txt"

case "$shape" in
    echo) requests=6000; warmup=200 ;;
    activities) requests=1500; warmup=100 ;;
    *) exit 2 ;;
esac
case "$order" in
    forward) modes=(tcp unix unix tcp) ;;
    reverse) modes=(unix tcp tcp unix) ;;
    *) exit 2 ;;
esac
concurrency=128
if [[ "${BENCH_SMOKE:-false}" == true ]]; then
    modes=(tcp unix)
    requests=80
    warmup=40
    concurrency=16
fi
printf 'shape=%s\norder=%s\nrequests=%s\nwarmup=%s\nconcurrency=%s\n' \
    "$shape" "$order" "$requests" "$warmup" "$concurrency" > "$out/design.txt"

create_schema() {
    cp -r "$root/go/config" "$work/config"
    sed -i 's/^  bootstrapHosts:.*/  bootstrapHosts: ["127.0.0.1:7934"]/' "$work/config/development.yaml"
    printf '\nsystem.enableGRPCOutbound:\n  - value: true\n' >> "$work/config/dynamicconfig/development.yaml"
    (
        cd "$work"
        for schema in cadence visibility; do
            db=cadence.db
            if [[ "$schema" == visibility ]]; then db=cadence_visibility.db; fi
            "$binaries/cadence-sql-tool" -pl sqlite --db "$db" setup -v 0.0
            "$binaries/cadence-sql-tool" -pl sqlite --db "$db" update-schema -d "$root/go/schema/sqlite/$schema/versioned"
        done
    ) > "$cell/schema.log" 2>&1
}

check_databases() {
    python3 - "$work" <<'PY'
import sqlite3
import sys
from contextlib import closing
from pathlib import Path

for name in ("cadence.db", "cadence_visibility.db"):
    path = Path(sys.argv[1]) / name
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        journal = db.execute("pragma journal_mode").fetchone()[0]
        schema = db.execute("select curr_version from schema_version").fetchone()[0]
    assert journal == "wal" and schema != "0.0", (name, journal, schema)
    stat = path.stat()
    print(name, stat.st_dev, stat.st_ino, journal, schema)
PY
}

start_cluster() {
    docker run -d --name "$container" --network host --cpuset-cpus "$server_cpus" \
        --memory 896m --memory-swap 896m --pids-limit 2048 --user "$(id -u):$(id -g)" \
        -e TOKIO_WORKER_THREADS=2 -e "BENCH_TRANSPORT=$mode" \
        -e RUST_LOG=warn,cadence_service_core::grpc_tls=info \
        -v "$binaries:/binaries:ro" -v "$work:/work" -v "$cell:/evidence" -w /work \
        --entrypoint /bin/bash cadence-unix-grpc-ci -euc '
            common=(--root /work --env development --zone sqlite start --services)
            mkdir -m 700 /work/peers
            if [[ "$BENCH_TRANSPORT" == unix ]]; then
                export CADENCE_EXPERIMENT_UNIX_GRPC_PEERS=
                CADENCE_EXPERIMENT_UNIX_GRPC_PEERS="{\"127.0.0.1:7834\":\"/work/peers/history.sock\",\"127.0.0.1:7835\":\"/work/peers/matching.sock\"}"
            fi
            wait_port() {
                for ((attempt = 0; attempt < 60; attempt++)); do
                    kill -0 "$2"
                    if (echo > "/dev/tcp/127.0.0.1/$1") 2>/dev/null; then return; fi
                    sleep 1
                done
                return 1
            }
            start_role() {
                local role=$1 binary=$2 port=$3
                "/binaries/$binary" "${common[@]}" "$role" > "/evidence/$role.log" 2>&1 &
                local pid=$!
                wait_port "$port" "$pid"
                printf "%s  %s  %s\n" "$(sha256sum "/proc/$pid/exe" | cut -d" " -f1)" "$binary" "$role"
            }
            {
                start_role history cadence-history 7834
                start_role matching cadence-server 7835
                start_role frontend cadence-server 7833
                unset CADENCE_EXPERIMENT_UNIX_GRPC_PEERS
                start_role worker cadence-worker 7939
            } > /evidence/live-binaries.partial
            mv /evidence/live-binaries.partial /evidence/live-binaries.sha256
            wait -n
        ' > "$cell/container-id.txt"
    for ((attempt = 0; attempt < 75; attempt++)); do
        test "$(docker inspect --format '{{.State.Running}}' "$container")" = true
        if [[ -s "$cell/live-binaries.sha256" ]]; then break; fi
        sleep 1
    done
    test "$(wc -l < "$cell/live-binaries.sha256")" = 4
    diff -u <(grep -E '  cadence-(server|history|worker)$' "$out/sha256sums.txt" | sort) \
        <(awk '{print $1 "  " $2}' "$cell/live-binaries.sha256" | sort -u)
    grep -q 'outbound transport to History/Matching: Grpc' "$cell/frontend.log"
}

cli() {
    timeout 15 taskset -c "$driver_cpus" "$binaries/cadence-cli" \
        --address 127.0.0.1:7833 --transport grpc --domain benchmark "$@"
}

register() {
    for ((attempt = 0; attempt < 30; attempt++)); do
        if cli domain register --rd 1 || cli domain describe; then break; fi
        sleep 2
    done
    cli domain describe
}

number=0
for mode in "${modes[@]}"; do
    number=$((number + 1))
    cell=$out/$number-$mode
    work=$data/$number
    mkdir -p "$cell" "$work"
    create_schema
    start_cluster
    register > "$cell/domain.log" 2>&1
    check_databases > "$cell/db-before.txt"
    prefix=$cell/measurement
    taskset -c "$driver_cpus" "$binaries/sdk" -endpoint 127.0.0.1:7933 -domain benchmark -payload-bytes 1024 \
        -shape "$shape" -label "$mode" -requests "$requests" -warmup "$warmup" -concurrency "$concurrency" \
        -measurement-start-file "$prefix.start" -measurement-end-file "$prefix.end" \
        -collector-ready-file "$prefix.ready" -output "$cell/sdk.json" > "$cell/sdk.log" 2>&1 &
    sdk_pid=$!
    taskset -c "$driver_cpus" python3 "$root/evals/benchmark/paired/unix-grpc.py" collect \
        "$container" "$server_cpus" "$driver_cpus" "$sdk_pid" "$cell" "$mode" > "$cell/resources.log" 2>&1 &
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
    rm -rf "$work"
done

python3 "$root/evals/benchmark/paired/unix-grpc.py" report "$out" "${#modes[@]}" | tee "$out/report.md"
