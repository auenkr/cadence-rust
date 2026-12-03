#!/bin/bash
# All-in-one start for auenkr/server:<tag>-auto-setup (drop-in for ubercadence/server:<tag>-auto-setup).
# Go runs every service in one process; the Rust services are separate binaries, so start one process
# per group from the same generated config:
#   history            -> cadence-history (Rust)      (runs --auto-setup schema setup first)
#   matching, frontend -> cadence-server-real (Rust), one process each
#   worker             -> CADENCE_WORKER_IMPL: auto|rust|go (see rust/docker/Dockerfile.auto-setup);
#                         Rust cadence-worker when present, else the Go cadence-server-go
# The container exits when any process exits, so Docker's restart policy can restart it.
set -eu

if [ -n "${CADENCE_CONFIG_FILE:-}" ]; then
  cp "$CADENCE_CONFIG_FILE" /etc/cadence/config/docker.yaml
else
  dockerize -template "${CONFIG_TEMPLATE_PATH:-/etc/cadence/config_template.yaml}:/etc/cadence/config/docker.yaml"
fi

ARGS=(--root "$CADENCE_HOME" --env docker --config config start)
want() { case ",${SERVICES}," in *,"$1",*) return 0 ;; esac; return 1; }
pids=()

if want history; then
  cadence-history "${ARGS[@]}" --services=history &
  pids+=($!)
  # Schema setup runs inside history; the other services start once it is serving.
  for _ in $(seq 1 300); do
    (echo > "/dev/tcp/${HOST_IP:-127.0.0.1}/7934") 2>/dev/null && break
    kill -0 "${pids[0]}" 2>/dev/null || { wait "${pids[0]}"; exit $?; }
    sleep 1
  done
fi
export CADENCE_AUTO_SETUP=false

# One process per Rust service: Frontend and Matching in one process deadlock in Ringpop startup.
for svc in matching frontend; do
  if want "$svc"; then
    cadence-server-real "${ARGS[@]}" --services="$svc" &
    pids+=($!)
  fi
done
if want worker; then
  case "${CADENCE_WORKER_IMPL:-auto}" in
    rust) worker_bin=cadence-worker ;;
    go) worker_bin=cadence-server-go ;;
    *) if command -v cadence-worker >/dev/null 2>&1; then worker_bin=cadence-worker; else worker_bin=cadence-server-go; fi ;;
  esac
  echo "worker implementation: $worker_bin" >&2
  "$worker_bin" "${ARGS[@]}" --services=worker &
  pids+=($!)
fi

trap 'kill "${pids[@]}" 2>/dev/null' TERM INT
wait -n
code=$?
kill "${pids[@]}" 2>/dev/null || true
wait || true
exit "$code"
