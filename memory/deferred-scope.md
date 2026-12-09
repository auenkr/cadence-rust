# Deferred / out-of-scope items

Items the user has explicitly deferred. Do not work on them unless the user re-opens them.

| Item | Decided | Notes |
|---|---|---|
| Cloud SQL connector IAM/PSC dialer (`cloudsql-mysql` plugin) | 2026-12-08, user: "Leave it for now, add in defer list" | Rust `cadence-persistence/src/cloudsql_mysql.rs` ports only config + DSN; no IAM/PSC dialer like Go's `cloudsqlconn`. IAM-auth deployments will not connect. Revisit later. |
| shard-distributor server | 2026-12-09, user: "If not do not port it" | Default deployments use membership-based ownership. Matching can still use its existing client with an external shard distributor when a namespace is configured and onboarding is enabled. Standalone server port deferred. |
| MongoDB persistence | earlier; RE-OPENED 2026-12-09 | Bidirectional MongoDB cluster-config reads and ThriftRW snapshots passed on `07d847dba`. Pinned Go leaves workflow storage stubbed. A functional Rust workflow backend is in progress. The config-store branch remains separate while its unsupported workflow paths are gated. [MongoDB gate](https://github.com/auenkr/cadence-rust/actions/runs/48191619947) · [Workspace CI](https://github.com/auenkr/cadence-rust/actions/runs/48191647594) |
| DynamoDB persistence | earlier; RE-OPENED 2026-12-09 | Pinned Go has an unregistered stub. Native Rust domain, shard and History adapter restart tests passed. The Matching-only deployment recovered an SDK workflow after Rust Matching and DynamoDB Local restarted, with Go peers on SQLite. The integrated DynamoDB branch remains separate while History service wiring and full SDK coverage are developed. [History adapter gate](https://github.com/auenkr/cadence-rust/actions/runs/48200005726) · [Matching SDK gate](https://github.com/auenkr/cadence-rust/actions/runs/48205473998) |
| Cassandra outbound queue purge | 2026-12-09, opt-in support implemented | Guarded cleanup requires a coordinated upgrade of all writers and purgers sharing the Cassandra keyspace. Legacy-writer keyspaces keep cleanup disabled. [Rollout and live evidence](cassandra-purge-20261209.md) |
