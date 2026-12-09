# Deferred / out-of-scope items

Items the user has explicitly deferred. Do not work on them unless the user re-opens them.

| Item | Decided | Notes |
|---|---|---|
| Cloud SQL connector IAM/PSC dialer (`cloudsql-mysql` plugin) | 2026-12-08, user: "Leave it for now, add in defer list" | Rust `cadence-persistence/src/cloudsql_mysql.rs` ports only config + DSN; no IAM/PSC dialer like Go's `cloudsqlconn`. IAM-auth deployments will not connect. Revisit later. |
| shard-distributor server | earlier; RE-OPENED 2026-12-09 | User: "Fix these also" — port to Rust. Queued. |
| MongoDB, DynamoDB persistence | earlier; RE-OPENED 2026-12-09 | User: "Fix these also" — port to Rust. Queued. |
| Cassandra outbound queue purge | earlier; RE-OPENED 2026-12-09 | User: "Fix these also" — The live gate verified guarded Rust Worker cleanup after a coordinated writer upgrade. Cleanup remains disabled on Cassandra keyspaces shared with legacy writers. [Deployment and evidence](cassandra-purge-20261209.md). |
