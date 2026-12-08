# Deferred / out-of-scope items

Items the user has explicitly deferred. Do not work on them unless the user re-opens them.

| Item | Decided | Notes |
|---|---|---|
| Cloud SQL connector IAM/PSC dialer (`cloudsql-mysql` plugin) | 2026-12-08, user: "Leave it for now, add in defer list" | Rust `cadence-persistence/src/cloudsql_mysql.rs` ports only config + DSN; no IAM/PSC dialer like Go's `cloudsqlconn`. IAM-auth deployments will not connect. Revisit later. |
| shard-distributor server | earlier | Out of scope. |
| MongoDB, DynamoDB persistence | earlier | Out of scope. |
| Cassandra outbound queue purge | earlier | Disabled on purpose: delayed-writer race in pinned Go. Note in release notes. |
