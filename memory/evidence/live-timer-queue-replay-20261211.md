# Live History timer queue replay

Branch `t3/live-timer-queue-replay` extends the
[lease-fenced transfer replay](live-transfer-queue-replay-20261211.md).
The opt-in fixture stages immediate and scheduled rows together before
publishing either queue. Scheduled rows use an ordered (timestamp,
task ID) key. Reads use the first unread row for the continuation token.
Range completion applies the timestamp bounds independently of task ID
and deletes at most the requested positive batch size.

A test starts two workflows through the real History engine with a shard
handoff between starts. It loads the exact timer rows from the resulting
snapshots into SQLite using the Go schema and production
`SqlHistoryTasks`. It compares ordered keys and page tokens with the
production V2 adapter backed by the in-memory fixture. The tests cover
same-timestamp continuation, the exclusive time bound, bounded deletion,
shard isolation, and create/update fencing from the earlier replay.

## Validation

- [Hosted formatting](https://github.com/auenkr/cadence-rust/actions/runs/48755166875)
  generated the patch at `8d842bd5e`.
- [Fresh History validation](https://github.com/auenkr/cadence-rust/actions/runs/48755289223)
  passed at `24edc65955bc2d5ea20bf8c051ab923af212baf4`.
  Formatting and uncached Clippy passed. All 1,006 History tests passed
  with zero failures and one ignored test, including the new
  SQLite differential case. The separate PostgreSQL contention test
  also passed. [Logs](https://github.com/auenkr/cadence-rust/actions/runs/48755289223/artifacts/16507521216)

## Live integration

The fixture is process-local and test-only. It exercises timer reads
and range completion, not a scheduled processor delivering a timer.
The next live History slice should connect the shard CAS row API to the
same lock as execution mutations, so the real shard factory can load
and renew leases while the production queue processor runs. The
existing `HistoryEnv` already wraps trait objects for the execution,
history branch, history node and raw shard-row stores. Keeping the
replacement at those seams preserves its rate-limit and queue assembly
paths. Frontend would need the same live history-node view, and
Matching would need its native byte-preserving store interface.

[History assembly](../../rust/crates/cadence-history/src/wiring/assembly/env.rs) ·
[Production shard acquisition](../../rust/crates/cadence-history/src/wiring/assembly/shard_factory.rs) ·
[SQLite queue contract](../../rust/crates/cadence-persistence/src/history_task_sql.rs)
