# Persistence plugins audit (2026-12-04, branch persistence-plugins)

Go server binary (`go/cmd/server/main.go`) links only: nosql `cassandra`;
sql `mysql`, `postgres`, `sqlite`, `cloudsql-mysql`. `mongodb` and `dynamodb`
packages exist but are NOT imported by the server, so a Go server configured
with them fails at startup with `not supported plugin <name>, only supported: ...`
(`common/persistence/nosql/plugin.go:NewNoSQLDB`).

| plugin | Go status | Rust status |
|---|---|---|
| cassandra | real, all ops | real (matching/history/frontend stores) |
| mysql | real | real (`matching_mysql*`, history SQL backend) |
| postgres | real | real (`matching_postgres*`, history SQL backend) |
| sqlite | real (`sqlplugin/sqlite`, mysql-like schema, DSN builder, error checker) | matching tasks + domain metadata real (`matching_sqlite*`, rusqlite bundled). History/visibility SQL backend for sqlite: `open_configured_default_store` returns `history_sql_backend: None` -> history on sqlite NOT supported yet (GAP) |
| cloudsql-mysql | real: cloudsqlconn dialer (IAM authN default, ipType psc default), then identical to mysql | this branch: Go option/DSN/service-account logic ported (`cadence-persistence/src/cloudsql_mysql.rs`, unit tests); matching store factory validates config then bails "requires the Cloud SQL connector dialer, which is not ported yet" (GAP: dialer = Cloud SQL Admin API ephemeral certs + TLS:3307 + IAM token; no Rust crate). Rust cannot probe GCE metadata: empty `user` always -> "missing User" (Go returns that only off-GCE). |
| mongodb | partial: CreateDB, Close, config store (InsertConfig/SelectLatestConfig), error checks, test admin; everything else `panic("TODO")`; not linked into server | rejected at startup like Go (unsupported plugin). Error text differs (Go prints its plugin map). |
| dynamodb | stub: `NewDynamoDB` returns `TODO` error, all ops panic; not linked into server | rejected at startup like Go. |

## Left
- sqlite history/visibility SQL backend (large port: history_sql_backend variant for rusqlite).
- cloudsql connector dialer.
- sqlite real persistence CI test beyond existing matching_sqlite tests.

## CI
- cadence-persistence: https://github.com/auenkr/cadence-rust/actions/runs/47243811968 success (clippy+test; fmt gate 0)
- cadence-matching: https://github.com/auenkr/cadence-rust/actions/runs/47244785279 success
- full workspace: https://github.com/auenkr/cadence-rust/actions/runs/47244790398 (see job result)
