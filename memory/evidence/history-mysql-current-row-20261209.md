# History MySQL current-row writes, 2026-12-09

Frozen Rust control `4c1c0b72405e9671200f344235df800824bad0fe`.
Go submodule `1942827eba428917911824b8b701d0ff9861fb73` with the frozen tree's
`go-overlay`. Candidate code `c52384d685b9f3c27ac3d9499f9d3df9e165ab94`;
`69babe9f4009f6c768d5f8fa96f744c41e2758a6` adds diagnostic counters, and
`7c9b828bd8e142462f7da03f3a5bb2995e561f42` applies hosted rustfmt to that code.

## SQL attribution

| Statement family | Rust path | Persistence contract |
| --- | --- | --- |
| `INSERT history_node`, `INSERT history_tree` | `EngineExecutionContext::prepare_update` → `SqlHistoryV2Store::append_history_nodes` | Ordinary history append is its own non-retried autocommit; creating a branch inserts both rows in the same transaction. |
| `START TRANSACTION`, `COMMIT` | `SqlBackend::transaction_inner` around `SqlWorkflowStore::update` | The execution and its task and map rows commit atomically. The retry loop handles connectivity loss during transaction start. |
| `SELECT range_id FROM shards ... LOCK IN SHARE MODE` | `SqlWorkflowStore::lock_shard` | The row protects the persisted range until commit. Stale owners fail before any execution changes. |
| `SELECT ... FROM current_executions ... FOR UPDATE` | `SqlWorkflowStore::current_tx`, via `assert_current` | Verifies the active run, preserves missing and wrong-run errors, and holds the row through commit. |
| `UPDATE current_executions` | `SqlWorkflowStore::current_write` | Active updates may change state, close status or versions. Continue-as-new changes the current run. This is the only statement the candidate can omit. |
| `SELECT next_event_id FROM executions ... FOR UPDATE`, then `UPDATE executions` | `SqlWorkflowStore::apply_mutation_tx` → `lock_condition`, `execution_write` | Validates the expected next event ID and commits the new execution data before publishing task visibility. |
| `INSERT transfer_tasks`, `INSERT timer_tasks`, `REPLACE activity_info_maps`, `DELETE activity_info_maps` | `SqlWorkflowStore::tasks`, `SqlHistoryTasks::insert_tx`, `SqlWorkflowStore::maps` | Tasks and map records use the execution transaction. Same-table task and map batches already share a statement. |
| Task-table range `SELECT` | `SqlHistoryTasks::get_page` | Queue reads are separate calls; counts vary with notifications, background polling and runtime. |

The corresponding pinned Go paths are `go/common/persistence/sql/sql_execution_store.go::updateWorkflowExecutionTx` and `sql_execution_store_util.go::assertRunIDAndUpdateCurrentExecution` and `lockNextEventID`. Go takes the same database locks. Rust's `EngineExecutionContext::write_update` also holds the per-shard task write gate across the execution transaction, task notifications and read-level advancement. The candidate saves a client/server request inside that critical section. It makes no claim of eliminating a lock or changing which transaction wins.

The echo fixture executes one activity between two decisions. The activities fixture executes five activities serially and five concurrently. Activity starts, activity completions and decision updates reach the same active mutation path. The number of eligible writes therefore follows the operations that leave the current row unchanged. Workflow closure, run replacement and version or state transitions still take the original write path.

## Prior experiments and scope

- The November autocommit and connection-isolation fix reduced Rust from 32.7 to 7 transaction pairs per workflow in the fixed-arrival echo sample, and approximately 146 to 94 wire round trips per workflow. The events cache addressed extra history reads. The frozen tree already contains those fixes. [Round trips](eff-db-roundtrips.md) · [SELECT attribution](eff-db-selects.md)
- The older c64 History profile attributed 39.3% of sampled CPU to syscalls and I/O, with about 88% of stacks below a SQL call. The more recent profile attributed 30.04% inclusively to the MySQL driver and 32.37% to kernel syscalls at c64. These profiles used different versions and categories. [Earlier profile](perf-history-profile-c64-20261124.md) · [Recent profile](../speed-work-20261208.md)
- Map batching removed roughly 15,400 statements across 22 long-history workflows and was neutral within the A/A spread. The task-write-gate work moved combined-update history appends outside the long critical section. The subsequent cancellation-guard and transport cleanup was neutral at c16. [Map batching](perf-long-history-2-20261130.md) · [Shard gate](perf-shard-write-lock-20261124.md) · [Write overhead](perf-write-overhead-20261130.md)

## Candidate and fault boundaries

For an ordinary MySQL `UpdateCurrent` with no replacement snapshot, compare all six writable current-row fields already returned by the existing exclusive lock. Exact equality allows skipping the update. On the stock Go MySQL schema the original statement would return one matched row via `CLIENT_FOUND_ROWS` and leave the row data identical. Exact Rust string equality includes casing, independently of SQL collation. The focused regression covers independent changes to each field.

The shard range fence, current row lock, lock order, error variants, execution condition, history append scope, durable task and map writes, transaction commit and post-commit queue notifications still use the existing paths. PostgreSQL and SQLite still execute their current-row update. Create, conflict resolution, bypass and continue-as-new retain their SQL operations. A database crash after the row lock still reaches the transaction's existing failure path during the remaining write or commit. Prepared statement count, DB row-lock waits and DB row-lock milliseconds are collected only in the diagnostic benchmark. InnoDB row waits do not measure time awaiting the Rust shard gate.

The execution condition needs the observed `next_event_id` for the conflict error and distinguishes a missing execution from a stale mutation. A guarded update with a follow-up read on zero matched rows would introduce another observation after the guard failed under READ COMMITTED. Combining shard and execution locks in a join would require preserving the lock order and acquisition on missing rows. Moving the history append inside the execution transaction would change the existing commit and retry boundaries. Those alternatives require a separate equivalence argument before benchmarking.

## Hosted validation

| Check | Head | Run | Conclusion |
| --- | --- | --- | --- |
| Uncached workspace fmt, Clippy and tests, initial | `c52384d68` | [48231958958](https://github.com/auenkr/cadence-rust/actions/runs/48231958958) | Hosted fmt flagged one call layout, corrected by `7c9b828bd` |
| Uncached workspace fmt, Clippy and tests | `7c9b828bd` | [48232168083](https://github.com/auenkr/cadence-rust/actions/runs/48232168083) | Success, 4,093 passed, 45 ignored, including the six-column equality regression |
| MySQL mixed SDK gate with two History hosts | `c52384d68` | [48231958891](https://github.com/auenkr/cadence-rust/actions/runs/48231958891) | Success, 434 checks with zero failures |
| MySQL History restart, DB outage and Matching kill | `c52384d68` | [48231958919](https://github.com/auenkr/cadence-rust/actions/runs/48231958919) | Pending |
| Frozen echo SQL attribution | `4c1c0b724` | [48231703935](https://github.com/auenkr/cadence-rust/actions/runs/48231703935) | Pending |
| Echo, Go and two Rust arms, 1/16/64, five repeats, 1,000 workflows, uncached | `69babe9f4` | [48232031554](https://github.com/auenkr/cadence-rust/actions/runs/48232031554) | Pending |
| Activities, same arms, 16/64, three repeats, 200 workflows, uncached | `69babe9f4` | [48232031708](https://github.com/auenkr/cadence-rust/actions/runs/48232031708) | Pending |
| Echo three-arm SQL general log | `69babe9f4` | [48232031555](https://github.com/auenkr/cadence-rust/actions/runs/48232031555) | Pending |
| Activities three-arm SQL general log | `69babe9f4` | [48232031807](https://github.com/auenkr/cadence-rust/actions/runs/48232031807) | Pending |

The unprofiled benchmarks use the MySQL image defaults, closed loop, 1,024-byte payloads, and Rust Frontend, Matching, History and Worker in both Rust arms. Each unprofiled cell warms up 100 workflows. The diagnostic echo cells run 30 warmup and 100 measured workflows, and activities cells run 20 warmup and 50 measured workflows. SQL capture starts before the SDK driver, so normalize statement counts by successful warmup plus measured workflows. Resource counters and latency apply to the marker-bounded measured window. Use the diagnostic runs for statement and lock attribution. General logging and statement consumers perturb throughput. [Diagnostic overhead](mysql-sqltrace-overhead-20261203.md)

The mixed gate covered SDK activity completion, execution reset, termination, retry and cron continue-as-new, and signaling and completing after service restart. Its Rust binary SHA256s were `5e2e4d8eb29d8595502457b7a3ec0f8904f679f961569592353cb28836090597` for History and `1d44d1de8df690605bc931400e5ef4b92aadad43cdcffc46d54d82621d7db431` for the server. [Mixed gate](https://github.com/auenkr/cadence-rust/actions/runs/48231958891)
