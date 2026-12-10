#!/usr/bin/env bash
# Cassandra lane: Rust Matching + Go Frontend/History/Worker on Go's Cassandra schema.
# Usage: evals/e2e/gates/run-cassandra-lane.sh ARTIFACTS_DIR RUST_MATCHING_BINARY [extra harness args]
# Starts a uniquely named, labelled cassandra container, applies Go's schema.cql for
# both keyspaces, runs the harness with --cassandra, then removes ONLY that container.
# It never touches any other container (e.g. local-postgres, cadence-mysql-gate).
set -uo pipefail
ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
ARTIFACTS=${1:?artifacts dir}; BINARY=${2:?cadence-matching binary}; shift 2
IMAGE=${CADENCE_CASSANDRA_IMAGE:-cassandra:4.1.7}
PORT=${CADENCE_CASSANDRA_PORT:-9042}
KEYSPACE=${CADENCE_CASSANDRA_KEYSPACE:-cadence}
VISIBILITY_KEYSPACE=${CADENCE_CASSANDRA_VISIBILITY_KEYSPACE:-cadence_visibility}
RUN_ID="cassandra-lane-$(date -u +%Y%m%dT%H%M%S)-$$"
CONTAINER="cadence-rust-gate-$RUN_ID"
mkdir -p "$ARTIFACTS"
[[ "$KEYSPACE" =~ ^[A-Za-z][A-Za-z0-9_]*$ && "$VISIBILITY_KEYSPACE" =~ ^[A-Za-z][A-Za-z0-9_]*$ ]] || { echo "bad keyspace name" >&2; exit 2; }
STARTED=0
cleanup() {
  local status=$?
  trap - EXIT INT TERM
  if (( STARTED )); then
    docker logs "$CONTAINER" > "$ARTIFACTS/cassandra-container.log" 2>&1 || true
    docker rm --force "$CONTAINER" > "$ARTIFACTS/cassandra-container-cleanup.txt" 2>&1 || true
  fi
  exit "$status"
}
trap cleanup EXIT INT TERM
uptime; free -h
docker run --detach --name "$CONTAINER" --label "cadence-rust-gate-run=$RUN_ID" \
  --memory 1800m --memory-swap 1800m --cpus 1.5 --pids-limit 2048 \
  --publish "127.0.0.1:${PORT}:9042" --env MAX_HEAP_SIZE=1G --env HEAP_NEWSIZE=256M \
  "$IMAGE" > "$ARTIFACTS/cassandra-container-id.txt" || exit 3
STARTED=1
for attempt in $(seq 1 120); do
  docker exec "$CONTAINER" cqlsh -e 'DESCRIBE CLUSTER' >/dev/null 2>&1 && break
  (( attempt == 120 )) && { echo "Cassandra not ready after 10 minutes" >&2; exit 4; }
  sleep 5
done
for ks in "$KEYSPACE" "$VISIBILITY_KEYSPACE"; do
  echo "CREATE KEYSPACE IF NOT EXISTS $ks WITH replication = {'class':'SimpleStrategy','replication_factor':1};" | docker exec -i "$CONTAINER" cqlsh || exit 5
done
# Tables are created by Go --auto-setup in the harness (it applies schema.cql itself and
# records schema_version; pre-applying here made it fail with "type shard already exists").
python3 "$ROOT/evals/e2e/matching/run-go-service-baseline.py" --rust-services matching --cassandra \
  --cassandra-port "$PORT" --cassandra-keyspace "$KEYSPACE" --cassandra-visibility-keyspace "$VISIBILITY_KEYSPACE" \
  --rust-production-binary "$BINARY" --artifacts-dir "$ARTIFACTS/run" "$@"
status=$?
# This opt-in CI probe reuses the database after the SDK gate has exited.
if (( status == 0 )) && [[ "${CADENCE_TEST_SEMAPHORE_WAITERS:-false}" == true && "${GITHUB_ACTIONS:-false}" == true ]]; then
  CADENCE_CASSANDRA_PORT="$PORT" CADENCE_CASSANDRA_KEYSPACE="$KEYSPACE" \
    cargo test --manifest-path "$ROOT/rust/Cargo.toml" --locked -p cadence-persistence --lib -j2 \
      semaphore_tasks::tests::cassandra_waiters_persist_across_bucket_takeover -- --ignored --exact \
      > "$ARTIFACTS/semaphore-waiters.log" 2>&1
  status=$?
  echo "$status" > "$ARTIFACTS/semaphore-waiters.exit"
fi
echo "$status" > "$ARTIFACTS/lane.exit"
exit "$status"
