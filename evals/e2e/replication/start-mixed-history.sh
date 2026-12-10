#!/usr/bin/env bash
set -euo pipefail

# The Go services apply the pinned Cassandra schema before accepting RPCs.
SERVICES=frontend,matching,worker /start-cadence.sh &
go_pid=$!
history_pid=
cleanup() {
  kill "$go_pid" ${history_pid:+"$history_pid"} 2>/dev/null || true
  wait || true
}
trap cleanup EXIT
trap 'exit 143' TERM INT

for attempt in $(seq 1 300); do
  if (echo > /dev/tcp/127.0.0.1/7833) 2>/dev/null; then break; fi
  kill -0 "$go_pid"
  if [[ "$attempt" == 300 ]]; then
    echo 'Go Frontend did not open its gRPC port' >&2
    exit 1
  fi
  sleep 1
done

CADENCE_AUTO_SETUP=false cadence-history --root "$CADENCE_HOME" --env docker --config config start --services=history &
history_pid=$!
printf '%s\n' "$history_pid" > /tmp/cadence-rust-history.pid
wait -n "$go_pid" "$history_pid"
