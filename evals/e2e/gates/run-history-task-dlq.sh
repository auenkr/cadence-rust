#!/usr/bin/env bash
set -euo pipefail

evidence=${1:?evidence directory required}
mkdir -p "$evidence"
git rev-parse HEAD > "$evidence/head-sha.txt"
git -C go rev-parse HEAD > "$evidence/go-head-sha.txt"
test ! -e "${CARGO_TARGET_DIR:?fresh target directory required}"
gofmt -w evals/compat/history-task-dlq-oracle.go
git diff --binary -- evals/compat/history-task-dlq-oracle.go > "$evidence/go-format.patch"

run() {
  local label=$1 status=0
  shift
  "$@" > "$evidence/$label.log" 2>&1 || status=$?
  echo "$status" > "$evidence/$label.exit"
  tail -60 "$evidence/$label.log"
  return "$status"
}

run go-build bash -c 'cd go && go build -p 2 -o "$RUNNER_TEMP/history-task-dlq-oracle" ../evals/compat/history-task-dlq-oracle.go'
run clippy cargo clippy --locked --manifest-path rust/Cargo.toml -p cadence-history --all-targets -- -D warnings
status=0
cargo test --locked --manifest-path rust/Cargo.toml -p cadence-history --lib --no-run --message-format=json \
  > "$RUNNER_TEMP/history-task-dlq-test-build.jsonl" 2> "$evidence/test-build.log" || status=$?
echo "$status" > "$evidence/test-build.exit"
tail -60 "$evidence/test-build.log"
if [[ "$status" != 0 ]]; then exit "$status"; fi
rust_test=$(jq -r 'select(.reason == "compiler-artifact" and .profile.test and .target.name == "cadence_history" and .executable != null) | .executable' "$RUNNER_TEMP/history-task-dlq-test-build.jsonl")
test -x "$rust_test"
sha256sum "$rust_test" > "$evidence/rust-binary.sha256"

container="cadence-history-task-dlq-$GITHUB_RUN_ID"
cleanup() {
  docker logs "$container" > "$evidence/cassandra.log" 2>&1 || true
  docker rm --force "$container" > "$evidence/cleanup.log" 2>&1 || true
}
trap cleanup EXIT
docker run --detach --name "$container" --publish 127.0.0.1:9042:9042 \
  --memory 1800m --memory-swap 1800m --cpus 1.5 --pids-limit 2048 \
  --env MAX_HEAP_SIZE=1G --env HEAP_NEWSIZE=256M cassandra:4.1.7 > "$evidence/container.txt"
for attempt in $(seq 1 60); do
  if docker exec "$container" cqlsh -e 'DESCRIBE CLUSTER' >/dev/null 2>&1; then
    break
  fi
  if [[ "$attempt" == 60 ]]; then exit 1; fi
  sleep 5
done
docker exec "$container" cqlsh -e "CREATE KEYSPACE cadence WITH replication = {'class':'SimpleStrategy','replication_factor':1}"
docker exec -i "$container" cqlsh -k cadence < go/schema/cassandra/cadence/versioned/v0.49/history_task_dlq.cql
run go-seed "$RUNNER_TEMP/history-task-dlq-oracle" seed
run cassandra-rust-test "$rust_test" --ignored --exact wiring::persistence::task_dlq::tests::cassandra_go_round_trip
grep -Fx 'test wiring::persistence::task_dlq::tests::cassandra_go_round_trip ... ok' "$evidence/cassandra-rust-test.log"
run go-verify "$RUNNER_TEMP/history-task-dlq-oracle" verify
