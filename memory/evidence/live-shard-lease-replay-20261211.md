# Live History shard lease replay

This test-only increment starts from `7bf934114` on
`t3/live-shard-lease-replay`. The diagnostic follows the real History
start and decision-start handlers through their existing persistence
seams. It exercises the ownership boundary needed by a shard-local
command loop.

The opt-in harness shares an in-memory lease with the execution rows
and task captures. A successor uses the normal `ShardContext::acquire`
path to compare and replace the persisted range. Both execution writes
check that same range while holding the state lock. History node appends
continue through their separate store.

The tests pause a create and an update after the history append but
before the execution write takes the lock. A successor acquires the
shard before each stale write resumes. The assertions cover the
ownership error, previously appended bytes, execution and task state,
and successful execution by the successor. The update path starts
from an existing workflow and a fresh successor cache.

The fixture covers create and update on one shard. The production queue
read and completion paths, process recovery, live SDK throughput, and
package size are outside this slice. Ordinary real-engine tests still
use the no-op harness shard persister.

## Validation

- [Hosted formatting](https://github.com/auenkr/cadence-rust/actions/runs/48746262722)
  passed at `f8c473d41d5ae8f01dfb1a3d8c6e98c9d5977103`.
- [Fresh History Clippy and tests](https://github.com/auenkr/cadence-rust/actions/runs/48746359566)
  passed at `853207deb3d97688a0527fee77ae948f95ee5312` with an uncached
  target. All 1,004 History tests passed, including both new cases. One
  test was ignored. The separate PostgreSQL contention check passed.
  [Validation artifact](https://github.com/auenkr/cadence-rust/actions/runs/48746359566/artifacts/16502411757)

## Queue integration

The next fixture should store the ordered task index under the same
commit lock and exercise it through the production V1 and V2 queue
adapters. Use the SQL implementation as the oracle for inclusive
transfer ID minima, exclusive maxima, timestamp normalization,
same-timestamp task order, lookahead tokens, and range-completion
bounds. Then test that the successor can read and drain the original
committed tasks, and that neither the stale owner's rows nor another
shard's tasks appear in those pages.

[SQL workflow fence](../../rust/crates/cadence-persistence/src/sql_workflow_store.rs) ·
[SQL task contract](../../rust/crates/cadence-persistence/src/history_task_sql.rs) ·
[Production queue adapters](../../rust/crates/cadence-history/src/wiring/persistence/queues.rs)
