#!/usr/bin/env bash
set -euo pipefail
probe=evals/benchmark/durable-io
evidence="$RUNNER_TEMP/durable-io-evidence"
data="$RUNNER_TEMP/durable-io-data"
binary="$RUNNER_TEMP/durable-io-replay"
mkdir -p "$evidence" "$data"
gofmt -d "$probe"/*.go > "$evidence/gofmt.diff"
CGO_ENABLED=0 go vet "$probe"/*.go
CGO_ENABLED=0 go build -trimpath -o "$binary" "$probe"/*.go
sha256sum "$binary" "$probe"/* > "$evidence/sha256.txt"
cpus=$(python3 -c 'import os; print(",".join(map(str, sorted(os.sched_getaffinity(0))[:2])))')
[[ "$cpus" == *,* ]]
{
  git rev-parse HEAD HEAD:rust HEAD:go
  go version
  uname -a
  lscpu
  findmnt -n -T "$data"
  lsblk -o NAME,MAJ:MIN,TYPE,FSTYPE,ROTA,SIZE,MOUNTPOINTS
  printf 'Probe CPU IDs: %s\n' "$cpus"
} > "$evidence/source.txt"
