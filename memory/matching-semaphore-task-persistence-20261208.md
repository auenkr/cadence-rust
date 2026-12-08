# Matching semaphore waiter persistence (2026-12-08)

Branch `t3/matching-semaphore-persistence`, parent candidate `553a64252`. Go reference: pinned master `1a6c60a63`.

## Ported
`rust/crates/cadence-persistence/src/semaphore_tasks.rs` (registered in `lib.rs`):
- Go `common/persistence/semaphore_tasks_manager.go` -> `SemaphoreTaskManager` (same validation messages/rules, CreatedTime stamping).
- Go `nosql/nosql_semaphore_tasks_store.go` claim/renew rules -> pure `plan_claim` plus `CassandraSemaphoreTaskStore` (control row insert IF NOT EXISTS, bump fenced on range_id, renewal never takes the bucket back, missing row on renewal is a fence failure).
- Go `nosqlplugin/cassandra/semaphore_tasks{,_cql}.go` -> identical CQL text (`Q_*` constants), control row `type=1, task_id=-12345`, waiter rows `type=0`, fenced LWT task batch (task inserts + `range_id` re-assert), unfenced range delete, count, paged read that skips null/incomplete UDT rows like Go.
- Go `service/matching/semaphore/task_db.go` -> `SemaphoreTaskDb` (serialises conditional writes, carries the claimed range_id).
- SQL backends: `SqlUnsupportedSemaphoreTaskStore` returns `UnsupportedBackend` (Go has no SQL store).

## Tests added
- `cql_matches_go_wire_text` reads Go's `semaphore_tasks_cql.go` and requires every Rust statement to appear in it (catches wire/durability drift with Go hosts).
- `plan_claim`, manager validation, task_db range/created_time behaviour, SQL unsupported.
- No Cassandra integration test yet: needs a CI Cassandra job.

## Remaining wiring (admission stays gated, nothing wired into acquire)
Not ported: `task_reader.go`, `task_writer.go`, `task_granter.go`, `task_gc.go`, `bucket_cache.go`/`semaphore_registry.go` lifecycle (reader/writer callbacks, GC, ack-level advance, deadline expiry), and constructing `CassandraSemaphoreTaskStore` in `cadence-matching/src/matching_task_store.rs` next to `CassandraSemaphorePersistence`. `semaphores.rs` still reports `NoSlot` on a full bucket instead of queueing a waiter. No fake acquire success was added. Cassandra outbound domain replication unchanged.

## Evidence
- Run [47947470599](https://github.com/auenkr/cadence-rust/actions/runs/47947470599) (`cadence-persistence`, head `486f39c15`): fmt and clippy passed; 514 tests passed, 2 failed: my `cql_matches_go_wire_text` (test helper skipped Go lines that start with an identifier; fixed in the next commit) and the pre-existing `history_execution_cassandra_write::...visibility_tasks_use_blob_only_rows_and_reject_other_transfer_types` (`targetDomainID` empty UUID, from parent `f60c7a5c3`, not touched here).
- Run [47949699368](https://github.com/auenkr/cadence-rust/actions/runs/47949699368) (`cadence-persistence`, head `d423bb9a7`): fmt and clippy passed; 515 passed, 1 failed (only the pre-existing visibility-task `targetDomainID` test above, which belongs to the parent candidate and needs a separate fix). All `semaphore_tasks::tests` pass.
- Not yet covered: a Cassandra integration run of `CassandraSemaphoreTaskStore` (LWT result shapes, UDT read) and the UDT/`Row` decoding against a live cluster.
