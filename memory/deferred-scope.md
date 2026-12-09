# Deferred / out-of-scope items

Items the user has explicitly deferred. Do not work on them unless the user re-opens them.

| Item | Decided | Notes |
|---|---|---|
| Cloud SQL connector IAM/PSC dialer (`cloudsql-mysql` plugin) | 2026-12-08, user: "Leave it for now, add in defer list" | Rust `cadence-persistence/src/cloudsql_mysql.rs` ports only config + DSN; no IAM/PSC dialer like Go's `cloudsqlconn`. IAM-auth deployments will not connect. Revisit later. |
| shard-distributor server | 2026-12-09, user: "If not do not port it" | Default deployments use membership-based ownership. Matching can still use its existing client with an external shard distributor when a namespace is configured and onboarding is enabled. Standalone server port deferred. |
| MongoDB persistence | 2026-12-09, native workflow storage implemented | The pinned Go plugin supports cluster configuration. Rust also supports workflow storage on a writable replica set. Go config interoperability, native transaction recovery, and an all-Rust service deployment using the existing SDK passed on the integrated commit. Multi-node failover remains unverified. [Deployment and validation](mongodb-workflow-backend-20261209.md#integration-validation) |
| DynamoDB persistence | 2026-12-09, native workflow storage implemented | Pinned Go has an unregistered stub. Rust on `master` passed fresh workspace CI, DynamoDB Local restart, all-Rust Go SDK restart and planned failover between two healthy clusters. Drain legacy History writers and replace pre-catalog Matching writers before activating their indexes. Managed AWS DynamoDB and unplanned failover remain unverified. Garbage collection for committed payloads and indexing for cross-cluster History tasks remain open. [Integration, rollout and final gates](evidence/dynamodb-large-record-integration-20261209.md) · [Recovery gates](evidence/dynamodb-integration-ci-20261209.md) |
| Cassandra outbound queue purge | 2026-12-09, opt-in support implemented | Guarded cleanup requires a coordinated upgrade of all writers and purgers sharing the Cassandra keyspace. Legacy-writer keyspaces keep cleanup disabled. [Rollout and live evidence](cassandra-purge-20261209.md) |
