#!/usr/bin/env bash
set -euo pipefail

source_file="$GITHUB_WORKSPACE/evals/benchmark/durable-io/probe/uring-probe.c"
evidence="$RUNNER_TEMP/uring-feasibility"
data=$(mktemp -d "$RUNNER_TEMP/uring-data.XXXXXX")
trap 'rm -rf -- "$data"' EXIT
mkdir -p "$evidence"
exec > >(tee "$evidence/probe.txt") 2>&1

git -C "$GITHUB_WORKSPACE" rev-parse HEAD
printf 'Runner image: %s %s\n' "${ImageOS:-unknown}" "${ImageVersion:-unknown}"
uname -a
findmnt -n -T "$data"
for setting in /proc/sys/kernel/io_uring_disabled /proc/sys/kernel/io_uring_group; do
  if [[ -r "$setting" ]]; then
    printf '%s: ' "$setting"
    cat "$setting"
  fi
done
awk '/^(Seccomp|NoNewPrivs|Cpus_allowed_list):/' /proc/self/status
# Intersect with the inherited affinity and use its first two logical CPUs.
cpus=$(python3 -c 'import os; cpus = sorted(os.sched_getaffinity(0)); assert len(cpus) >= 2; print(",".join(map(str, cpus[:2])))')
printf 'Probe CPU IDs: %s\n' "$cpus"

cd "$data"
cc -std=c11 -Wall -Wextra -Werror "$source_file" -o setup
sha256sum setup
if taskset -c "$cpus" ./setup; then
  if ! pkg-config --exists liburing; then
    sudo apt-get update
    sudo apt-get install -y liburing-dev
  fi
  cc -std=c11 -Wall -Wextra -Werror -DCHECK_DURABLE_WRITES \
    "$source_file" -o probe $(pkg-config --cflags --libs liburing)
  sha256sum probe
  taskset -c "$cpus" timeout 30s ./probe || status=$?
else
  status=$?
fi

case "${status:-0}" in
  0) echo 'RESULT=available'; echo 'available=true' >> "$GITHUB_OUTPUT" ;;
  77) echo 'RESULT=unavailable' ;;
  *) echo 'RESULT=probe_failed'; exit "$status" ;;
esac
