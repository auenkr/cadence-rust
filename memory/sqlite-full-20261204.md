# SQLite full persistence (branch sqlite-full, 2026-12-04)

Done:
- `history_sql_sqlite.rs`: SqlitePool and SqliteTx. This works like Go's sqlite.DB embedding mysql.DB: it rewrites the MySQL SQL
  (drops FOR UPDATE and LOCK IN SHARE MODE, uses INSERT OR IGNORE, turns DELETE..LIMIT into a rowid subquery), binds times in the
  Go `_timefmt` text format, maps errors (constraint → ConditionFailed, busy/locked → Timeout) and starts transactions with BEGIN IMMEDIATE.
- `SqlBackend::Sqlite` (dialect MySql) now carries execution, history v2, queue, transfer and visibility writes.
- `history_sqlite_stores.rs`: SqliteShardStore, and SqliteReadStore (history nodes and visibility, `SqlDialect::Sqlite`).
- Matching `sqlite` config arm wires the history SQL backend, the visibility backend, and the shard/node/visibility stores.
- Config store and domain audit already had sqlite paths.
- Tests: rewrite, datetime, transaction, and shard conformance on go/schema/sqlite.
CI: persistence https://github.com/auenkr/cadence-rust/actions/runs/47247799006 (clippy/test/fmt success);
workspace https://github.com/auenkr/cadence-rust/actions/runs/47248666760 (clippy/test/fmt success).
Left:
- No CI job yet starts the servers on sqlite and runs a workflow end to end.
- Execution/visibility conformance tests on sqlite.
- Text time compares assume UTC writers.
