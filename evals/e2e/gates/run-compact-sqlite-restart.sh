#!/usr/bin/env bash
# Exercise the three archive launch names natively against the existing Go SQLite schema.
set -euo pipefail

root=$(git rev-parse --show-toplevel)
binaries=$1
work=$2
samples=$3
out="$root/out"
domain=cadence-samples
pids=()
sdk_pid=

stop_cluster() {
    if [ "${#pids[@]}" -gt 0 ]; then
        kill -KILL "${pids[@]}" 2>/dev/null || true
        wait "${pids[@]}" 2>/dev/null || true
        pids=()
    fi
}

cleanup() {
    if [ -n "$sdk_pid" ]; then
        kill "$sdk_pid" 2>/dev/null || true
        wait "$sdk_pid" 2>/dev/null || true
    fi
    stop_cluster
}
trap cleanup EXIT

check_journals() {
    python3 - <<'PY'
import sqlite3

for database in ("cadence.db", "cadence_visibility.db"):
    with sqlite3.connect(f"file:{database}?mode=ro", uri=True) as connection:
        mode = connection.execute("PRAGMA journal_mode").fetchone()[0]
        print(f"{database}: journal_mode={mode}", flush=True)
        assert mode == "wal", (database, mode)
PY
}

check_visibility() {
    python3 - "$workflow_id" "$run_id" <<'PY_VISIBILITY'
import sqlite3
import sys
import time

workflow_id, run_id = sys.argv[1:]
with sqlite3.connect("file:cadence_visibility.db?mode=ro", uri=True) as connection:
    for attempt in range(30):
        row = connection.execute(
            "SELECT workflow_id, run_id, close_status FROM executions_visibility "
            "WHERE workflow_id = ? AND run_id = ?",
            (workflow_id, run_id),
        ).fetchone()
        if row is not None:
            assert row == (workflow_id, run_id, None), row
            print(*row)
            break
        time.sleep(2)
    else:
        raise SystemExit(f"missing open visibility row for {workflow_id}/{run_id}")
PY_VISIBILITY
}

cli() {
    "$out/cadence-cli" --address 127.0.0.1:7833 --transport grpc --domain "$domain" "$@"
}

start_cluster() {
    local phase=$1 role binary port pid
    for role in history matching frontend worker; do
        case "$role" in
            history) binary=cadence-history; port=7934 ;;
            matching) binary=cadence-server-real; port=7935 ;;
            frontend) binary=cadence-server-real; port=7833 ;;
            worker) binary=cadence-worker; port=7939 ;;
        esac
        "$binaries/$binary" --root "$work" --env development --zone sqlite start --services "$role" \
            > "$out/$phase-$role.log" 2>&1 &
        pid=$!
        pids+=("$pid")
        for attempt in {1..60}; do
            kill -0 "$pid"
            if (echo > "/dev/tcp/127.0.0.1/$port") 2>/dev/null; then break; fi
            sleep 2
        done
        (echo > "/dev/tcp/127.0.0.1/$port") 2>/dev/null
        printf '%s  /proc/%s/exe\n' "$COMPACT_ELF_SHA" "$pid" | sha256sum -c \
            > "$out/$phase-$role-executable.txt"
    done
}

sdk() (
    cd "$samples"
    exec "$out/signalcounter" "$@"
)

start_sdk() {
    (cd "$samples" && exec "$out/signalcounter" -m worker) > "$out/$1-sdk-worker.log" 2>&1 &
    sdk_pid=$!
}

mkdir -p "$work"
cp -r "$root/go/config" "$work/config"
cd "$work"
for schema in cadence visibility; do
    db=cadence.db
    [ "$schema" = cadence ] || db=cadence_visibility.db
    "$out/cadence-sql-tool" -pl sqlite --db "$db" setup -v 0.0
    "$out/cadence-sql-tool" -pl sqlite --db "$db" update-schema -d "$root/go/schema/sqlite/$schema/versioned"
done > "$out/schema.log" 2>&1
start_cluster initial
check_journals | tee "$out/initial-journals.txt"

for attempt in {1..30}; do
    if cli domain register --rd 1 || cli domain describe; then break; fi
    sleep 2
done > "$out/domain-registration.log" 2>&1
cli domain describe > "$out/domain.txt"

start_sdk initial
sdk -m trigger > "$out/sdk-trigger.log" 2>&1
[[ $(cat "$out/sdk-trigger.log") =~ signal_counter_[0-9a-f-]+ ]]
workflow_id=${BASH_REMATCH[0]}
run_id=$(sed -nE 's/.*"RunID"[[:space:]]*:[[:space:]]*"([[:xdigit:]-]+)".*/\1/p' "$out/sdk-trigger.log")
[[ "$run_id" =~ ^[[:xdigit:]-]{36}$ ]]
printf '%s %s\n' "$workflow_id" "$run_id" > "$out/workflow-run.txt"

for attempt in {1..30}; do
    if cli workflow show -w "$workflow_id" -r "$run_id" > "$out/history-initial.txt" 2>&1 &&
        grep -qi DecisionTaskCompleted "$out/history-initial.txt"; then break; fi
    sleep 2
done
grep -qi DecisionTaskCompleted "$out/history-initial.txt"
kill "$sdk_pid"
wait "$sdk_pid" || true
sdk_pid=

sdk -m signal -w "$workflow_id" -sig 3 > "$out/sdk-signal.log" 2>&1
cli workflow show -w "$workflow_id" -r "$run_id" > "$out/history-before.txt"
grep -qi WorkflowExecutionSignaled "$out/history-before.txt"
before=$(grep -ci DecisionTaskCompleted "$out/history-before.txt")
check_visibility | tee "$out/visibility-before.txt"
stat -c '%n %i' cadence.db cadence_visibility.db > "$out/db-before.txt"
stop_cluster

start_cluster restarted
check_journals | tee "$out/restarted-journals.txt"
stat -c '%n %i' cadence.db cadence_visibility.db > "$out/db-after.txt"
cmp "$out/db-before.txt" "$out/db-after.txt"
check_visibility | tee "$out/visibility-after.txt"
cmp "$out/visibility-before.txt" "$out/visibility-after.txt"
start_sdk restarted
after=0
for attempt in {1..30}; do
    if cli workflow show -w "$workflow_id" -r "$run_id" > "$out/history-after.txt" 2>&1; then
        after=$(grep -ci DecisionTaskCompleted "$out/history-after.txt" || true)
        if [ "$after" -gt "$before" ]; then break; fi
    fi
    sleep 2
done
test "$after" -gt "$before"
printf '%s %s resumed after all four Rust processes were killed. DecisionTaskCompleted count %s -> %s.\n' \
    "$workflow_id" "$run_id" "$before" "$after" | tee "$out/recovery-result.txt"

"$out/cadence-benchmark" -endpoint 127.0.0.1:7933 -domain "$domain" -label restarted \
    -shape echo -concurrency 4 -requests 20 -warmup 5 -output "$out/echo-after.json" > "$out/echo-after.log" 2>&1
jq -e '.transport == "tchannel" and .successful == 20 and .failed == 0 and (.errors | length == 0)' "$out/echo-after.json"
