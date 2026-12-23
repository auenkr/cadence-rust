#!/usr/bin/env bash
set -euo pipefail

# A reachable Frontend can precede the Worker's last domain registration.
# A concurrent canary registration can then lose the Cassandra metadata CAS
# or cause the Go Worker to exit during startup (run 51293901274).
deadline=$((SECONDS + 600))
while (( SECONDS < deadline )); do
  if [[ $(docker inspect -f '{{.State.Running}}' cadence) != true ]]; then
    echo "Cadence exited before canary startup" >&2
    exit 1
  fi
  if out/cadence-cli --address 127.0.0.1:7833 --transport grpc \
       --domain default domain describe >out/domain-ready.txt 2>&1 &&
     out/cadence-cli --address 127.0.0.1:7833 --transport grpc \
       --domain cadence-batcher domain describe >>out/domain-ready.txt 2>&1; then
    exit 0
  fi
  sleep 5
done
cat out/domain-ready.txt >&2
echo "Timed out waiting for the Worker to register cadence-batcher" >&2
exit 1
