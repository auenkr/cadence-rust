#!/usr/bin/env bash
set -euo pipefail

image=${1:?usage: run-release-image-smoke.sh IMAGE}
evidence=${RELEASE_SMOKE_OUTPUT:-}
mysql_requests=${RELEASE_SMOKE_MYSQL_REQUESTS:-1}
mysql_only=${RELEASE_SMOKE_MYSQL_ONLY:-0}
work=$(mktemp -d)
cleanup() {
  status=$?
  if (( status != 0 )); then
    docker logs --tail 200 cadence || true
    docker logs --tail 80 db || true
  fi
  docker rm -f cadence db >/dev/null 2>&1 || true
  docker network rm release-smoke >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT

(cd tests/frontend-gate && go build -mod=readonly -p 2 -o "$work/sdk" ./benchmark)
docker network create release-smoke

smoke() {
  local backend=$1
  local processes service pid requests=1 warmup=1 concurrency=1
  shift
  docker run -d --name cadence --network release-smoke \
    --memory=1800m --memory-swap=1800m --cpus=1.5 --pids-limit=2048 \
    -p 127.0.0.1:7933:7933 \
    -e DYNAMIC_CONFIG_FILE_PATH=dynamicconfig/development.yaml "$@" "$image"
  cli() {
    timeout 10 docker exec cadence cadence --address cadence:7833 --transport grpc --domain release-smoke "$@"
  }
  for ((attempt = 0; attempt < 45; attempt++)); do
    if cli domain register --rd 1 || cli domain describe; then break; fi
    test "$(docker inspect --format '{{.State.Running}}' cadence)" = true
    sleep 3
  done
  cli domain describe
  # Docker identifies the container's processes by the PID column in this host ps output.
  processes=$(docker top cadence -eo pid,args)
  printf '%s\n' "$processes"
  for service in frontend matching history worker; do
    grep -Fq -- "--services=$service" <<< "$processes"
  done
  if [[ -n "$evidence" ]]; then
    mkdir -p "$evidence"
    for service in frontend matching history worker; do
      pid=$(awk -v service="--services=$service" 'index($0, service) { print $1; exit }' <<< "$processes")
      awk -v service="$service" '/^VmRSS:/ { print service, $2 }' "/proc/$pid/status"
    done > "$evidence/$backend-startup-rss-kib.txt"
  fi
  if [[ "$backend" = MySQL && "$mysql_requests" != 1 ]]; then
    requests=$mysql_requests
    warmup=100
    concurrency=16
  fi
  timeout 180 "$work/sdk" -label "$backend" -domain release-smoke -requests "$requests" -warmup "$warmup" -concurrency "$concurrency" \
    -output "$work/$backend.json"
  jq -e --argjson requests "$requests" '.successful == $requests and .failed == 0' "$work/$backend.json"
  if [[ -n "$evidence" ]]; then
    jq 'del(.successful_latency_samples_ms)' "$work/$backend.json" > "$evidence/$backend.json"
  fi
  printf -- '- %s release image passed %s Go SDK echo workflow(s).\n' "$backend" "$requests" >> "$GITHUB_STEP_SUMMARY"
  docker rm -f cadence db
}

echo '### Packaged SDK smoke' >> "$GITHUB_STEP_SUMMARY"
docker run -d --name db --network release-smoke \
  --memory=1800m --memory-swap=1800m --cpus=1.5 --pids-limit=2048 \
  -e MYSQL_ROOT_PASSWORD=root mysql:8.0
smoke MySQL -e DB=mysql -e MYSQL_SEEDS=db -e MYSQL_USER=root -e MYSQL_PWD=root
if [[ "$mysql_only" = 1 ]]; then
  exit 0
fi

# Use the usual template for listeners and membership, and substitute the native datastore.
{
  sed -n '1,/^persistence:/p' go/docker/config_template.yaml
  cat <<'YAML'
    numHistoryShards: 4
    defaultStore: dynamodb-workflow
    visibilityStore: dynamodb-workflow
    datastores:
        dynamodb-workflow:
            nosql:
                pluginName: dynamodb
                keyspace: cadence_workflow
                dynamodbBootstrap: true

YAML
  sed -n '/^ringpop:/,$p' go/docker/config_template.yaml
} > "$work/dynamodb-template.yaml"
chmod 644 "$work/dynamodb-template.yaml"
docker run -d --name db --network release-smoke \
  --memory=1024m --memory-swap=1024m --cpus=1.5 --pids-limit=2048 \
  -p 127.0.0.1:18000:8000 \
  amazon/dynamodb-local:2.6.1@sha256:1856c05cc66a0e49dc1099e483ad2851477eeebe2135250ac11a1d1227db54b1 \
  -Xmx512m -jar DynamoDBLocal.jar -sharedDb -dbPath /tmp
for ((attempt = 0; attempt < 30; attempt++)); do
  # An unsigned response can be HTTP 400 once DynamoDB accepts requests.
  if curl -sS --max-time 3 http://127.0.0.1:18000 >/dev/null 2>&1; then break; fi
  sleep 1
done
curl -sS --max-time 3 http://127.0.0.1:18000 >/dev/null
smoke 'DynamoDB Local' -e CADENCE_AUTO_SETUP=false \
  -v "$work/dynamodb-template.yaml:/tmp/dynamodb-template.yaml:ro" \
  -e CONFIG_TEMPLATE_PATH=/tmp/dynamodb-template.yaml \
  -e AWS_REGION=us-east-1 -e AWS_ACCESS_KEY_ID=localaccess -e AWS_SECRET_ACCESS_KEY=localsecret \
  -e AWS_ENDPOINT_URL_DYNAMODB=http://db:8000 -e AWS_EC2_METADATA_DISABLED=true
