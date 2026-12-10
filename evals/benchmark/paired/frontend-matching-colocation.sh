#!/usr/bin/env bash
set -euo pipefail

output=${1:?usage: frontend-matching-colocation.sh OUTPUT_DIR}
mkdir -p "$output"
output=$(realpath "$output")
read -r stack_cpus client_cpus < <(python3 - <<'PY'
import os

cpus = sorted(os.sched_getaffinity(0))
assert len(cpus) >= 3
print(",".join(map(str, cpus[:2])), ",".join(map(str, cpus[2:])))
PY
)
printf 'stack_cpus=%s\nclient_cpus=%s\n' "$stack_cpus" "$client_cpus" > "$output/cpus.txt"

(cd evals/e2e/frontend-gate && go build -mod=readonly -trimpath -p 2 -o "$output/sdk" ./benchmark)
sha256sum "$output/sdk" > "$output/driver.sha256"
network=cadence-colocation-benchmark
sampler_pid=
current_cell=$output
cleanup() {
  status=$?
  if [[ -n "$sampler_pid" ]]; then
    kill "$sampler_pid" 2>/dev/null || true
    wait "$sampler_pid" 2>/dev/null || true
  fi
  if (( status != 0 )); then
    docker logs --tail 200 cadence > "$current_cell/cadence.log" 2>&1 || true
    docker logs --tail 100 db > "$current_cell/mysql.log" 2>&1 || true
  fi
  docker rm -f cadence db >/dev/null 2>&1 || true
  docker network rm "$network" >/dev/null 2>&1 || true
  rm -f "$output/sdk"
}
trap cleanup EXIT
docker network create "$network"
common=(--network "$network" --cpuset-cpus "$stack_cpus" --pids-limit 2048)

cell=0
for layout in separate combined combined separate; do
  cell=$((cell + 1))
  current_cell="$output/$cell-$layout"
  mkdir "$current_cell"
  docker run -d --name db "${common[@]}" --memory=1024m --memory-swap=1024m --cpus=1.5 \
    -e MYSQL_ROOT_PASSWORD=root mysql:8.0
  docker run -d --name cadence "${common[@]}" --memory=896m --memory-swap=896m --cpus=2 \
    -p 127.0.0.1:7933:7933 -e DB=mysql -e MYSQL_SEEDS=db -e MYSQL_USER=root -e MYSQL_PWD=root \
    -e DYNAMIC_CONFIG_FILE_PATH=dynamicconfig/development.yaml "cadence-colocation:$layout"
  cli=(docker exec cadence cadence --address cadence:7833 --transport grpc --domain benchmark)
  for ((attempt = 0; attempt < 45; attempt++)); do
    if timeout 10 "${cli[@]}" domain register --rd 1 || timeout 10 "${cli[@]}" domain describe; then
      break
    fi
    test "$(docker inspect --format '{{.State.Running}}' cadence)" = true
    sleep 3
  done
  timeout 10 "${cli[@]}" domain describe >/dev/null
  docker top cadence -eo pid,args > "$current_cell/processes.txt"
  if [[ "$layout" == combined ]]; then
    grep -E -- '--services=frontend,matching$' "$current_cell/processes.txt"
  else
    grep -E -- '--services=frontend$' "$current_cell/processes.txt"
    grep -E -- '--services=matching$' "$current_cell/processes.txt"
  fi
  docker exec -e MYSQL_PWD=root db mysql -uroot -NBe \
    'SELECT @@innodb_flush_log_at_trx_commit, @@sync_binlog, @@log_bin' > "$current_cell/durability.tsv"
  test "$(xargs < "$current_cell/durability.tsv")" = '1 1 1'

  prefix="$current_cell/measure"
  taskset -c "$client_cpus" python3 evals/benchmark/paired/collect_resources.py \
    --start-event "$prefix.start" --end-event "$prefix.end" --ready-event "$prefix.ready" \
    --event-timeout 1200 --interval 0.05 --output "$current_cell/resources.json" \
    --extra-output "$current_cell/cgroups.json" --containers cadence db > "$current_cell/sampler.log" 2>&1 &
  sampler_pid=$!
  timeout 1200 taskset -c "$client_cpus" "$output/sdk" -label "$layout" -domain benchmark \
    -requests 6000 -warmup 200 -concurrency 128 -payload-bytes 1024 -shape echo \
    -measurement-start-file "$prefix.start" -measurement-end-file "$prefix.end" \
    -collector-ready-file "$prefix.ready" -output "$current_cell/sdk.json"
  wait "$sampler_pid"
  sampler_pid=
  jq -e '.successful == 6000 and .failed == 0' "$current_cell/sdk.json"
  docker inspect --format '{{json .HostConfig}} {{json .State}}' cadence db > "$current_cell/containers.jsonl"
  docker inspect --format '{{.State.OOMKilled}} {{.RestartCount}}' cadence db | diff -u <(printf 'false 0\nfalse 0\n') -
  docker rm -f cadence db
done
