# Rust server workspace

Use the [published release](../README.md#run-the-published-release) for a local cluster. The [workspace manifest](Cargo.toml) lists the crates. The [image build](Dockerfile) and [startup script](docker/start-cadence-all.sh) describe how they run together.

| Component | Role |
| --- | --- |
| [Frontend](crates/cadence-frontend/) | Handles client API requests |
| [Matching](crates/cadence-matching/) | Dispatches tasks to polling workers |
| [History](crates/cadence-history/) | Processes workflow events and state transitions |
| [Worker](crates/cadence-worker/) | Runs Cadence system workflows and background tasks |
| [Server](crates/cadence-server/) | Provides the shared server executable used for separate Frontend and Matching processes in the image |
| [Persistence](crates/cadence-persistence/) | Implements storage interfaces and database backends |
| [API](crates/cadence-api/), [Thrift](crates/cadence-thrift/) and [protobuf](crates/cadence-proto/) | Define shared types and wire representations |
| [Common](crates/cadence-common/) and [service core](crates/cadence-service-core/) | Provide shared utilities and service infrastructure |

Crate tests and their fixtures live beside the implementation. See the [evaluation guide](../evals/README.md) for workspace CI, mixed clusters and SDK tests.

## Cassandra domain replication queue cleanup

Rust Worker leaves Cassandra outbound cleanup off by default. Leave
`domainReplicationQueueFencing` unset or false while any legacy Go writer or
older Rust writer can enqueue into the same default keyspace. Pinned Go assigns
IDs with separate reads and inserts, so after a range deletion a delayed writer
can reinsert a deleted ID behind the consumer cursor.

To enable cleanup, stop and drain every outbound writer and purger for that
keyspace. Apply [the queue schema extension](sql/cassandra-domain-replication-queue-fence.cql)
to the default keyspace, then configure every Rust Frontend and Worker that
uses it with `domainReplicationQueueFencing: true` under the default store's
`nosql` block. Restart those processes with the setting. Go History, Matching
and standby consumers on separate keyspaces can still interoperate. A Go
Worker on this keyspace runs the legacy purge automatically, so keep it
stopped. To return to legacy writers, stop and drain all writers and purgers.
Clear the static value with `DELETE domain_replication_watermark FROM queue
WHERE queue_type = 1;` so the legacy tail query sees only message rows.
Remove the fence setting before restarting Rust processes and legacy writers.

The guarded writer commits its message and updates the queue's static
watermark in the same Cassandra conditional batch. The Worker fences writes
before deleting IDs strictly below the minimum persisted consumer ack, on the
same five-minute schedule as Go. The watermark survives deletion. The existing
Cassandra delete-consistency dynamic configuration still controls the range
delete.
