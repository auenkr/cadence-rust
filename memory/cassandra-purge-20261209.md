# Cassandra outbound domain replication purge

The pinned Go checkout is `1942827eba428917911824b8b701d0ff9861fb73`. The relevant queue allocator, CQL, Worker purge and Frontend cursor code is identical to the code at `1a6c60a635692bcf024483204b2e339f09aef7be` used for the live failure probe. A delayed writer chooses ID 11 while the tail and ack are 10. Another writer commits IDs 11 and 12 and the consumer acknowledges 12. Go's exclusive range delete removes 11. The delayed writer's `IF NOT EXISTS` then accepts its previously chosen ID 11, and the consumer's strictly increasing cursor skips it. The no-purge control rejected the same write. [Probe and exact CQL](worker-cassandra-queue-purge-probe-20261207.md) · [GitHub Actions probe](https://github.com/auenkr/cadence-rust/actions/runs/47987669163)

Rust Worker keeps the mixed-writer fallback by default. Each source keyspace can opt into the fence after its legacy writers and Go purgers are stopped and drained, the static-column migration has been applied, and every Rust outbound writer and purger has restarted with the permanent `domainReplicationQueueFencing` store setting. This includes Frontend domain and semaphore publishers. Go peers can consume from the guarded source, and their own databases remain on the Go schema. [Deployment and rollback](../rust/README.md)

## How the fence closes the race

- Each guarded allocation reads the watermark before consulting the existing acknowledgment map and tail. Its conditional batch compares and advances the static watermark and inserts the message in a single Paxos operation on the outbound partition. A rejected batch is retried with a fresh ID. An execution error returns to the caller because the prior batch may have committed.
- The purger takes the minimum of the persisted acknowledgments, including negative values. Empty maps and all-`MaxInt64` maps skip deletion. Before deleting IDs strictly below that boundary, it advances the watermark to at least the boundary with a same-partition conditional update. Both the writer and purger use global serial consistency for the fence. The delete itself follows the existing configured consistency and Go's ALL-to-LOCAL_QUORUM fallback on Cassandra unavailable. Static watermarks, ack metadata and the DLQ survive the range delete.
- A delayed guarded writer that started before a relevant watermark change cannot commit even if the originally selected row was deleted. A writer that sees the watermark allocates above it. The first purge still runs after five minutes, independent of the inbound replicator. The existing consumer registration and ack snapshot rules follow the Go queue.
- The regression injects a delay between the production adapter's allocation and conditional insert. It covers both a retained boundary row and a full purge where the ack advances beyond the queue tail. The live parity arms compare Go Frontend and Worker, Rust Frontend and Worker with the fence, and legacy Go Frontend with Rust Worker in fallback mode. Go Worker on standby applies every published domain, and the gate compares retained IDs, persisted acks and DLQ state.

## Verification

```sh
scripts/ci/gh-run.sh dispatch rust-ci.yml t3/cassandra-purge-20261209 clean_target=true
scripts/ci/gh-run.sh dispatch matching-cassandra-mixed-gate.yml t3/cassandra-purge-20261209 worker_cassandra_purge=true
```

- Initial live gate [48186721522](https://github.com/auenkr/cadence-rust/actions/runs/48186721522) on `b5f77c7072ad1da2ed74fb4d7b53f8d997f77074` was dispatched before final formatting, startup schema validation and typed persistence metrics.
