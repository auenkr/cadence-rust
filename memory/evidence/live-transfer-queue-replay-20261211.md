# Live History transfer queue replay

Branch `t3/live-transfer-queue-replay` extends the
[shared lease replay](live-shard-lease-replay-20261211.md). The
lease-enabled fixture maintains committed transfer tasks in a task-ID
index under the workflow commit lock. It checks both existing and
staged task IDs before exposing a batch. Create, update, and conflict
resolution share the index. The default engine harness still uses its
original task capture.

The new test runs the real start handler before and after a shard
handoff. The successor reads the original and successor task pages through the production
V2 `SqlExecutionManager`, including decoding their stored workflow and
run IDs, and checks the continuation token. It checks the exclusive
read boundary and shard isolation, then completes the first task and
verifies that a repeated completion leaves the second task available.
The handoff tests still reject stale writes after previously appended
history has become readable.

This diagnostic serves transfer pages and range completion for the
single test shard. Timer and replication queue readers, processor
lifecycle, native Matching delivery, and an end-to-end SDK benchmark
are outside this slice.

## Validation

- [Hosted formatting](https://github.com/auenkr/cadence-rust/actions/runs/48748202878)
  generated the patch at `6040c2540`.
- [First hosted run](https://github.com/auenkr/cadence-rust/actions/runs/48748306702)
  at `3fb552a622916f5f8f0e6610afbf189150d883f8` passed Clippy but
  revealed that a single workflow start can commit several transfer
  rows. The test now pages and compares every row from both snapshots.
- [Fresh History Clippy and tests](https://github.com/auenkr/cadence-rust/actions/runs/48749907788)
  passed at `fe1394b16`. All 1,005 History tests passed, including
  transfer paging and both lease fence cases. One test was ignored.
  The separate PostgreSQL contention check passed.
  [Validation artifact](https://github.com/auenkr/cadence-rust/actions/runs/48749907788/artifacts/16503686262)

[History persistence and queue replay](../../rust/crates/cadence-history/src/wiring/assembly/real_engine_harness.rs) ·
[Production queue adapter](../../rust/crates/cadence-history/src/wiring/persistence/queues.rs)
