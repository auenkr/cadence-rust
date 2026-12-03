#!/bin/bash
# Rust image replacement for Go `cadence-server start --auto-setup` schema setup.
# Uses the cadence-sql-tool / cadence-cassandra-tool that ship in the Go base image
# (no Go cadence-server binary needed). Driven by the same env as config_template.yaml.
set -eu

DB="$(echo "${DB:-cassandra}" | tr '[:upper:]' '[:lower:]')"
SCHEMA_DIR="${SCHEMA_DIR:-/etc/cadence/schema}"
RF="${CADENCE_SETUP_OPTION_REPLICATION_FACTOR:-${CASSANDRA_REPLICATION_FACTOR:-1}}"

EXISTED=0
retry() { # retry <attempts> cmd...
  local n=$1; shift
  for ((i = 1; i <= n; i++)); do "$@" && return 0; echo "retry $i/$n: $*" >&2; sleep 2; done
  return 1
}

# retry_idem <attempts> cmd...: like retry, but "already exists" counts as success so a container
# restart against an initialized DB behaves like Go's auto-setup (idempotent).
retry_idem() {
  local n=$1 out; shift
  for ((i = 1; i <= n; i++)); do
    if out="$("$@" 2>&1)"; then return 0; fi
    if echo "$out" | grep -qiE 'exists|already'; then echo "already exists, continuing: $*" >&2; EXISTED=1; return 0; fi
    echo "$out" >&2; echo "retry $i/$n: $*" >&2; sleep 2
  done
  return 1
}

case "$DB" in
  cassandra | scylla)
    ep="${CASSANDRA_SEEDS:?CASSANDRA_SEEDS required}"
    port="${CASSANDRA_PORT:-9042}"
    auth=()
    [ -n "${CASSANDRA_USER:-}" ] && auth+=(--user "$CASSANDRA_USER" --password "${CASSANDRA_PASSWORD:-}")
    t() { cadence-cassandra-tool --ep "$ep" -p "$port" --protocol-version "${CASSANDRA_PROTO_VERSION:-4}" "${auth[@]}" "$@"; }
    for pair in "${KEYSPACE:-cadence}:cadence" "${VISIBILITY_KEYSPACE:-cadence_visibility}:visibility"; do
      ks="${pair%%:*}"; kind="${pair##*:}"
      EXISTED=0
      retry_idem 60 t create -k "$ks" --rf "$RF"
      # On restart the schema is already initialized: setup-schema would reset the version to 0.0
      # and update-schema would replay (and fail on) every migration.
      # Cassandra `create` is IF NOT EXISTS (no "exists" error), so also treat a working
      # update-schema (schema_version table present) as an initialized keyspace.
      # Initialize only a confirmed-fresh keyspace (no schema_version table); any other
      # update failure is fatal and leaves the existing schema version untouched.
      if ! out="$(t -k "$ks" update-schema -d "$SCHEMA_DIR/cassandra/$kind/versioned" 2>&1)"; then
        echo "$out" >&2
        echo "$out" | grep -qiE 'schema_version.*(does not exist|unconfigured)|unconfigured table schema_version' || exit 1
        t -k "$ks" setup-schema -v 0.0
        t -k "$ks" update-schema -d "$SCHEMA_DIR/cassandra/$kind/versioned"
      fi
    done
    ;;
  mysql | postgres)
    if [ "$DB" = mysql ]; then
      ep="${MYSQL_SEEDS:?MYSQL_SEEDS required}"; port="${DB_PORT:-3306}"
      user="${MYSQL_USER:-}"; pw="${MYSQL_PWD:-}"; sdir="$SCHEMA_DIR/mysql/v8"
    else
      ep="${POSTGRES_SEEDS:?POSTGRES_SEEDS required}"; port="${DB_PORT:-5432}"
      user="${POSTGRES_USER:-}"; pw="${POSTGRES_PWD:-}"; sdir="$SCHEMA_DIR/postgres"
    fi
    t() { cadence-sql-tool --plugin "$DB" --ep "$ep" -p "$port" -u "$user" --pw "$pw" "$@"; }
    for pair in "${DBNAME:-cadence}:cadence" "${VISIBILITY_DBNAME:-cadence_visibility}:visibility"; do
      name="${pair%%:*}"; kind="${pair##*:}"
      EXISTED=0
      retry_idem 60 t create-database --db "$name"
      [ "$EXISTED" = 1 ] || t --db "$name" setup-schema -v 0.0 || true
      t --db "$name" update-schema -d "$sdir/$kind/versioned"
    done
    ;;
  *) echo "auto-setup: unsupported DB=$DB" >&2; exit 1 ;;
esac

# Go auto-setup also installs the ES visibility index template and creates the index
# (go/common/persistence/elasticsearch/admin.go setupDB.Setup) when advanced visibility is on.
if [ "$(echo "${ENABLE_ES:-false}" | tr '[:upper:]' '[:lower:]')" = true ]; then
  case "${ES_VERSION:-}" in v7) esdir=v7 ;; os2 | opensearch) esdir=os2 ;; *) esdir=v6 ;; esac
  es="http://${ES_SEEDS:?ES_SEEDS required}:${ES_PORT:-9200}"
  esidx="${VISIBILITY_NAME:-cadence-visibility-dev}"
  case "$esidx" in cadence-visibility-*) ;; *) echo "invalid visibility index, must start with cadence-visibility- : $esidx" >&2; exit 1 ;; esac
  escurl() { curl -fsS ${ES_USER:+-u "$ES_USER:${ES_PWD:-}"} "$@"; }
  retry 60 escurl -o /dev/null "$es"
  if ! escurl -o /dev/null -I "$es/$esidx" 2>/dev/null; then
    retry 10 escurl -X PUT "$es/_template/cadence-visibility-template" -H 'Content-Type: application/json' \
      --data-binary "@$SCHEMA_DIR/elasticsearch/$esdir/visibility/index_template.json"
    retry 10 escurl -X PUT "$es/$esidx"
  fi
fi

# Go auto-setup also creates the "default" domain. Register it through the CLI once
# a local Frontend is serving (only when this container runs the frontend service).
case ",${SERVICES:-history,matching,frontend,worker}," in
  *,frontend,*)
    (
      addr="${HOST_IP:-127.0.0.1}:${FRONTEND_GRPC_PORT:-7833}"
      for _ in $(seq 1 120); do
        if cadence --address "$addr" --transport grpc --domain default domain describe >/dev/null 2>&1; then exit 0; fi
        if cadence --address "$addr" --transport grpc --domain default domain register --rd 7 --desc "Example Domain" >/dev/null 2>&1; then exit 0; fi
        sleep 3
      done
    ) >/tmp/default-domain.log 2>&1 &
    ;;
esac
