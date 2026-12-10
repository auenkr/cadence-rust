#!/usr/bin/env bash
# Frontend MySQL lane: Rust Matching + Rust Frontend + Go History/Worker on Go's MySQL schema.
# Usage: evals/e2e/gates/run-frontend-mysql-lane.sh ARTIFACTS_DIR [run-frontend-gate.py args]
# Starts a uniquely named, labelled mysql container (limits per AGENTS.md), creates the two
# empty databases (Go --auto-setup applies the schema), runs the harness with --mysql, then
# Includes SDK child/backfill/API assertions and a real IPv6 gRPC probe.
# removes ONLY that container. It never touches any other container.
set -uo pipefail
ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
ARTIFACTS=${1:?artifacts dir}; shift
IMAGE=${CADENCE_MYSQL_IMAGE:-mysql:8.0.36}
PORT=${CADENCE_MYSQL_PORT:-3306}
PASSWORD=${CADENCE_MYSQL_PASSWORD:-cadence}
RUN_ID="mysql-lane-$(date -u +%Y%m%dT%H%M%S)-$$"
CONTAINER="cadence-rust-gate-$RUN_ID"
mkdir -p "$ARTIFACTS"
STARTED=0
MYSQL_ARGS=()
MYSQL_COMMAND=()
DATA_VOLUME=""
KAFKA_CONTAINER=""
KAFKA_JAAS_FILE=""
KAFKA_TLS_DIR=""
KAFKA_PORT=${CADENCE_KAFKA_PORT:-19092}
KAFKA_IMAGE=${CADENCE_KAFKA_IMAGE:-apache/kafka:3.8.0}
KAFKA_TOPIC=${CADENCE_KAFKA_TOPIC:-cadence-async-gate}
source "$ROOT/evals/e2e/gates/lib-es.sh"
source "$ROOT/evals/e2e/gates/lib-s3.sh"
source "$ROOT/evals/e2e/gates/lib-gcs.sh"
source "$ROOT/evals/e2e/gates/lib-pinot.sh"
cleanup() {
  local status=$?
  trap - EXIT INT TERM
  es_cleanup
  s3_cleanup
  gcs_cleanup
  pinot_cleanup
  if [[ -n "$KAFKA_CONTAINER" ]]; then
    docker logs "$KAFKA_CONTAINER" > "$ARTIFACTS/kafka-container.log" 2>&1 || true
    docker rm --force "$KAFKA_CONTAINER" > "$ARTIFACTS/kafka-container-cleanup.txt" 2>&1 || true
  fi
  if [[ -n "$KAFKA_JAAS_FILE" ]]; then rm -f "$KAFKA_JAAS_FILE"; fi
  if [[ -n "$KAFKA_TLS_DIR" ]]; then rm -rf "$KAFKA_TLS_DIR"; fi
  if (( STARTED )); then
    docker exec "$CONTAINER" mysql -uroot -p"$PASSWORD" -h127.0.0.1 --force -e \
      "SELECT shard_id, HEX(id) id_hex, name, is_global, data_encoding, LENGTH(data) data_len, HEX(LEFT(data,24)) data_head FROM cadence.domains; SELECT * FROM cadence.domain_metadata; SELECT HEX(domain_id) d, name, task_type, range_id FROM cadence.task_lists; SELECT HEX(domain_id) d, task_list_name, task_type, task_id FROM cadence.tasks LIMIT 50; SELECT shard_id, HEX(domain_id) d, workflow_id, HEX(run_id) r FROM cadence.executions LIMIT 20; SELECT shard_id, task_id, LENGTH(data) FROM cadence.transfer_tasks LIMIT 30; SELECT shard_id, HEX(tree_id) t, HEX(branch_id) b, node_id, txn_id FROM cadence.history_node LIMIT 40; SELECT workflow_id, close_status FROM cadence_visibility.executions_visibility LIMIT 20;" \
      > "$ARTIFACTS/mysql-domains-dump.txt" 2>&1 || true
    docker logs "$CONTAINER" > "$ARTIFACTS/mysql-container.log" 2>&1 || true
    docker rm --force "$CONTAINER" > "$ARTIFACTS/mysql-container-cleanup.txt" 2>&1 || true
  fi
  if [[ -n "$DATA_VOLUME" ]]; then
    docker volume rm "$DATA_VOLUME" > "$ARTIFACTS/mysql-volume-cleanup.txt" 2>&1 || true
  fi
  exit "$status"
}
trap cleanup EXIT INT TERM
uptime; free -h
if [[ -n "${CADENCE_GATE_MYSQL_SOCKET_DIR:-}" ]]; then
  # MySQL owns the separate socket directory. The runner group can traverse
  # it but only MySQL can create, replace or remove files in it.
  mysql_uid=$(docker run --rm --memory 128m --memory-swap 128m --cpus 0.5 --pids-limit 64 \
    --entrypoint id "$IMAGE" -u mysql) || exit 3
  sudo install -d -m 2750 -o "$mysql_uid" -g "$(id -g)" "$CADENCE_GATE_MYSQL_SOCKET_DIR" || exit 3
  DATA_VOLUME="${CONTAINER}-data"
  docker volume create "$DATA_VOLUME" >/dev/null || exit 3
  MYSQL_ARGS=(
    --mount "type=bind,source=$CADENCE_GATE_MYSQL_SOCKET_DIR,target=/cadence-mysql-server"
    --mount "type=volume,source=$DATA_VOLUME,target=/var/lib/mysql"
  )
  MYSQL_COMMAND=(--socket=/cadence-mysql-server/mysql.sock)
fi
docker run --detach --name "$CONTAINER" --label "cadence-rust-gate-run=$RUN_ID" \
  --memory 1800m --memory-swap 1800m --cpus 1.5 --pids-limit 2048 \
  --publish "127.0.0.1:${PORT}:3306" --env MYSQL_ROOT_PASSWORD="$PASSWORD" \
  "${MYSQL_ARGS[@]}" "$IMAGE" "${MYSQL_COMMAND[@]}" > "$ARTIFACTS/mysql-container-id.txt" || exit 3
STARTED=1
for attempt in $(seq 1 60); do
  docker exec "$CONTAINER" mysql -uroot -p"$PASSWORD" -h127.0.0.1 -e 'SELECT 1' >/dev/null 2>&1 && break
  (( attempt == 60 )) && { echo "MySQL not ready after 5 minutes" >&2; exit 4; }
  sleep 5
done
docker exec "$CONTAINER" mysql -uroot -p"$PASSWORD" -h127.0.0.1 \
  -e 'CREATE DATABASE IF NOT EXISTS cadence; CREATE DATABASE IF NOT EXISTS cadence_visibility;' || exit 5
KAFKA_ARGS=()
if [[ "${CADENCE_GATE_KAFKA:-}" == "true" || "${CADENCE_GATE_KAFKA:-}" == "1" ]]; then
  # Single-node KRaft broker. The authenticated lane exposes SASL/PLAIN externally
  # while keeping the broker's internal listener plaintext for admin/topic setup.
  KAFKA_CONTAINER="cadence-rust-gate-kafka-$RUN_ID"
  if [[ "${CADENCE_GATE_KAFKA_TLS:-false}" == "true" ]]; then
    KAFKA_LISTENERS="SSL://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093,INTERNAL://0.0.0.0:9094"
    KAFKA_ADVERTISED="SSL://127.0.0.1:${KAFKA_PORT},INTERNAL://localhost:9094"
    KAFKA_PROTOCOLS="CONTROLLER:PLAINTEXT,SSL:SSL,INTERNAL:PLAINTEXT"
  elif [[ "${CADENCE_GATE_KAFKA_AUTH:-false}" == "true" ]]; then
    KAFKA_LISTENERS="SASL_PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093,INTERNAL://0.0.0.0:9094"
    KAFKA_ADVERTISED="SASL_PLAINTEXT://127.0.0.1:${KAFKA_PORT},INTERNAL://localhost:9094"
    KAFKA_PROTOCOLS="CONTROLLER:PLAINTEXT,SASL_PLAINTEXT:SASL_PLAINTEXT,INTERNAL:PLAINTEXT"
  else
    KAFKA_LISTENERS="PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093,INTERNAL://0.0.0.0:9094"
    KAFKA_ADVERTISED="PLAINTEXT://127.0.0.1:${KAFKA_PORT},INTERNAL://localhost:9094"
    KAFKA_PROTOCOLS="CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,INTERNAL:PLAINTEXT"
  fi
  KAFKA_AUTH_ARGS=()
  if [[ "${CADENCE_GATE_KAFKA_TLS:-false}" == "true" ]]; then
    # Self-signed CA, broker cert (SAN 127.0.0.1/localhost) and client cert; mTLS required.
    KAFKA_TLS_DIR="${CADENCE_KAFKA_TLS_DIR:-$ARTIFACTS/kafka-tls}"
    mkdir -p "$KAFKA_TLS_DIR"
    ( cd "$KAFKA_TLS_DIR"
      openssl req -x509 -newkey rsa:2048 -nodes -keyout ca.key -out ca.pem -days 2 -subj "/CN=cadence-gate-ca" 2>/dev/null
      printf 'subjectAltName=IP:127.0.0.1,DNS:localhost\n' > san.ext
      openssl req -newkey rsa:2048 -nodes -keyout broker.key -out broker.csr -subj "/CN=localhost" 2>/dev/null
      openssl x509 -req -in broker.csr -CA ca.pem -CAkey ca.key -CAcreateserial -out broker.pem -days 2 -extfile san.ext 2>/dev/null
      openssl req -newkey rsa:2048 -nodes -keyout client.key -out client.csr -subj "/CN=cadence-client" 2>/dev/null
      openssl x509 -req -in client.csr -CA ca.pem -CAkey ca.key -CAcreateserial -out client.pem -days 2 2>/dev/null
      openssl pkcs12 -export -in broker.pem -inkey broker.key -certfile ca.pem -name broker -out keystore.p12 -passout pass:changeit
      keytool -importcert -noprompt -alias ca -file ca.pem -keystore truststore.p12 -storetype PKCS12 -storepass changeit
      printf 'changeit' > creds
      chmod 644 *.p12 *.pem *.key creds
    ) || exit 8
    chmod 755 "$KAFKA_TLS_DIR"
    KAFKA_AUTH_ARGS+=(
      --volume "$KAFKA_TLS_DIR:/etc/kafka/secrets:ro"
      --env KAFKA_SSL_KEYSTORE_FILENAME=keystore.p12 --env KAFKA_SSL_KEYSTORE_CREDENTIALS=creds
      --env KAFKA_SSL_KEY_CREDENTIALS=creds --env KAFKA_SSL_KEYSTORE_TYPE=PKCS12
      --env KAFKA_SSL_TRUSTSTORE_FILENAME=truststore.p12 --env KAFKA_SSL_TRUSTSTORE_CREDENTIALS=creds
      --env KAFKA_SSL_TRUSTSTORE_TYPE=PKCS12
      --env KAFKA_SSL_CLIENT_AUTH=required
      --env KAFKA_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM=
    )
  fi
  if [[ "${CADENCE_GATE_KAFKA_AUTH:-false}" == "true" ]]; then
    KAFKA_JAAS_FILE=$(mktemp)
    cat > "$KAFKA_JAAS_FILE" <<'JAAS'
KafkaServer {
  org.apache.kafka.common.security.plain.PlainLoginModule required
  username="cadence"
  password="cadence-password"
  user_cadence="cadence-password";
};
JAAS
    chmod 644 "$KAFKA_JAAS_FILE"
    KAFKA_AUTH_ARGS+=(
      --volume "$KAFKA_JAAS_FILE:/etc/kafka/kafka_server_jaas.conf:ro"
      --env KAFKA_OPTS=-Djava.security.auth.login.config=/etc/kafka/kafka_server_jaas.conf
      --env KAFKA_SASL_ENABLED_MECHANISMS=PLAIN
      --env KAFKA_LISTENER_NAME_SASL_PLAINTEXT_SASL_ENABLED_MECHANISMS=PLAIN
    )
  fi
  docker run --detach --name "$KAFKA_CONTAINER" --label "cadence-rust-gate-run=$RUN_ID" \
    --memory 1g --memory-swap 1g --cpus 1 --pids-limit 2048 \
    --publish "127.0.0.1:${KAFKA_PORT}:9092" \
    --env KAFKA_NODE_ID=1 --env KAFKA_PROCESS_ROLES=broker,controller \
    --env KAFKA_LISTENERS="$KAFKA_LISTENERS" \
    --env KAFKA_ADVERTISED_LISTENERS="$KAFKA_ADVERTISED" \
    --env KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
    --env KAFKA_LISTENER_SECURITY_PROTOCOL_MAP="$KAFKA_PROTOCOLS" \
    --env KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL \
    --env KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
    "${KAFKA_AUTH_ARGS[@]}" \
    --env KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 --env KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
    --env KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 --env KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
    --env KAFKA_AUTO_CREATE_TOPICS_ENABLE=false --env KAFKA_HEAP_OPTS="-Xms512m -Xmx512m" \
    "$KAFKA_IMAGE" > "$ARTIFACTS/kafka-container-id.txt" || exit 6
  for attempt in $(seq 1 40); do
    docker exec "$KAFKA_CONTAINER" /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9094 \
      --create --if-not-exists --topic "$KAFKA_TOPIC" --partitions 3 --replication-factor 1 \
      > "$ARTIFACTS/kafka-topic-create.txt" 2>&1 && break
    (( attempt == 40 )) && { echo "Kafka not ready / topic create failed" >&2; cat "$ARTIFACTS/kafka-topic-create.txt" >&2; exit 7; }
    sleep 5
  done
  KAFKA_ARGS=(--kafka-broker "127.0.0.1:${KAFKA_PORT}" --kafka-container "$KAFKA_CONTAINER" --kafka-topic "$KAFKA_TOPIC")
fi
if [[ "${CADENCE_GATE_PINOT:-}" == true ]]; then
  [[ -n "$KAFKA_CONTAINER" ]] && pinot_start || exit 9
  KAFKA_ARGS+=(--pinot-parity)
fi
es_start
s3_start
gcs_start
export CADENCE_MYSQL_ADDR="127.0.0.1:${PORT}" CADENCE_MYSQL_PASSWORD="$PASSWORD" CADENCE_MYSQL_DOCKER_CONTAINER="$CONTAINER"
if [[ "${CADENCE_GATE_TWO_HISTORY:-}" == "true" ]]; then KAFKA_ARGS+=(--two-history); fi
python3 "$ROOT/evals/e2e/gates/${CADENCE_GATE_SCRIPT:-run-frontend-gate.py}" --out "$ARTIFACTS/run" "${KAFKA_ARGS[@]}" "${ES_ARGS[@]}" "${S3_ARGS[@]}" "${GCS_ARGS[@]}" "$@"
status=$?
echo "$status" > "$ARTIFACTS/lane.exit"
exit "$status"
