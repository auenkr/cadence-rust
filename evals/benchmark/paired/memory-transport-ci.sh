#!/usr/bin/env bash
set -euo pipefail
for name in cadence-sql-tool cadence-cli sdk; do
    ln -s "$RUNNER_TEMP/memory-transport-bin/$name" "out/$name"
done
lscpu > out/cpu.txt
findmnt -T "$RUNNER_TEMP" -o TARGET,SOURCE,FSTYPE,OPTIONS > out/filesystem.txt
test "$(findmnt -T "$RUNNER_TEMP" -n -o FSTYPE)" != tmpfs
test "$(findmnt -T "$RUNNER_TEMP" -n -o FSTYPE)" != ramfs
docker build -t cadence-memory-transport-ci - <<'DOCKER'
FROM ubuntu:24.04
RUN apt-get update && apt-get install -y --no-install-recommends libssl3t64 && rm -rf /var/lib/apt/lists/*
DOCKER
docker image inspect cadence-memory-transport-ci --format '{{.Id}}' > out/image.txt
if sudo -n perf stat -e task-clock,context-switches,cpu-migrations -- true > out/perf-preflight.log 2>&1; then
    export RUNTIME_SCHEDULING_PERF=1
fi
status=0
bash evals/benchmark/paired/memory-transport.sh "$1" > out/runner.log 2>&1 || status=$?
echo "$status" > out/runner.exit
tail -80 out/runner.log
if test -f out/report.md; then cat out/report.md >> "$GITHUB_STEP_SUMMARY"; fi
rm -- out/{cadence-sql-tool,cadence-cli,sdk}
test "$status" = 0
