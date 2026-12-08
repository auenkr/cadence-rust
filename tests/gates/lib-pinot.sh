# Sourced by the MySQL lane on GitHub Actions. Match the pinned Go schema
# and wire format, changing only the Kafka address for host networking.
PINOT_CONTAINERS=()

pinot_cleanup() {
  for name in "${PINOT_CONTAINERS[@]}"; do
    docker logs --tail 500 "$name" > "$ARTIFACTS/$name.log" 2>&1 || true
    docker rm -f "$name" >/dev/null 2>&1 || true
  done
}

pinot_start() {
  local prefix="pinot-$RUN_ID" component attempt
  local limits=(--network host --memory 1600m --memory-swap 1600m --cpus 1 --pids-limit 2048)
  local pinot=(docker run -d "${limits[@]}" --hostname localhost -e 'JAVA_OPTS=-Dplugins.dir=/opt/pinot/plugins -Xms128m -Xmx768m')
  local controller=http://127.0.0.1:9001 broker=http://127.0.0.1:8099
  local schema="$ROOT/go/schema/pinot"
  docker run -d "${limits[@]}" --name "$prefix-zk" -e ZOO_HEAP_SIZE=256 zookeeper:3.8 || return
  PINOT_CONTAINERS+=("$prefix-zk")
  for attempt in $(seq 1 30); do
    if docker exec "$prefix-zk" zkServer.sh status >/dev/null 2>&1; then break; fi
    if (( attempt == 30 )); then echo 'ZooKeeper did not become ready' >&2; return 1; fi
    sleep 2
  done
  docker exec "$KAFKA_CONTAINER" /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9094 \
    --create --topic cadence-visibility-pinot --partitions 1 --replication-factor 1 || return
  docker exec "$KAFKA_CONTAINER" /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9094 \
    --create --topic cadence-visibility-pinot-dlq --partitions 1 --replication-factor 1 || return
  for component in Controller Broker Server; do
    local name="$prefix-${component,,}" opts=()
    if [[ "$component" == Controller ]]; then opts=(-controllerPort 9001); fi
    "${pinot[@]}" --name "$name" apachepinot/pinot:1.4.0 "Start$component" \
      -zkAddress 127.0.0.1:2181 "${opts[@]}" || return
    PINOT_CONTAINERS=("$name" "${PINOT_CONTAINERS[@]}")
  done
  for attempt in $(seq 1 60); do
    if curl -fsS --max-time 5 "$controller/instances" | jq -e \
      '.instances | any(startswith("Server_")) and any(startswith("Broker_"))' >/dev/null; then break; fi
    if (( attempt == 60 )); then echo 'Pinot instances did not register' >&2; return 1; fi
    sleep 3
  done
  jq --arg broker "127.0.0.1:$KAFKA_PORT" \
    '.tableIndexConfig.streamConfigs["stream.kafka.broker.list"] = $broker' \
    "$schema/cadence-visibility-config.json" > "$ARTIFACTS/pinot-table.json" || return
  curl -fsS --max-time 30 -F "schema=@$schema/cadence-visibility-schema.json" "$controller/schemas" || return
  curl -fsS --max-time 30 -H 'Content-Type: application/json' \
    --data-binary "@$ARTIFACTS/pinot-table.json" "$controller/tables" || return
  for attempt in $(seq 1 60); do
    if curl -fsS --max-time 5 -H 'Content-Type: application/json' \
      --data '{"sql":"SELECT COUNT(*) FROM cadence_visibility_pinot"}' "$broker/query/sql" \
      > "$ARTIFACTS/pinot-ready.json" && jq -e \
      '.numServersResponded > 0 and .exceptions == [] and .resultTable.rows == [[0]]' \
      "$ARTIFACTS/pinot-ready.json" >/dev/null; then return 0; fi
    sleep 3
  done
  echo 'Pinot did not serve the Kafka realtime table' >&2
  return 1
}
