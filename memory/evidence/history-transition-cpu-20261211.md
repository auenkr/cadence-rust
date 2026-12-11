# Event-bearing History transitions on two CPUs

Base is origin/master `f2b5fecb85d76ea8afc0813def376f7f4a263dd6`, Rust tree
`2f9ff9347f9490ebfccb294c7ce3fcbc1f46c127`, Go
`1942827eba428917911824b8b701d0ff9861fb73`, Go overlay
`1d104a2efe6ef478c8a9d0f5e9844d57e3195d9d`, and SDK harness tree
`ca0ec6f7d537265aa50349cf03075e7f05963d88`.

The previous Unix-stream comparison peaked at 238.09 durable SDK
echoes/s, with 7.21 stack and 3.79 History CPU-ms per successful workflow.
Its fastest cell spent 0.35 s in full I/O pressure over 25.2 s.
At 3,899/s, the two CPUs allow 0.513 CPU-ms for the entire stack. At
fixed peer costs, eliminating all History CPU would still leave 3.42
CPU-ms per echo, equivalent to at most about 585 echoes/s on two CPUs.
This counterfactual uses one measured cell and assumes unchanged peer CPU
cost. [Exact prior comparison](https://github.com/auenkr/cadence-rust/blob/99e37f3ee/memory/evidence/unix-grpc-streams-20261211.md)

## Hosted measurement

Run `gh workflow run 448757436 --ref t3/history-transition-cpu-attribution`
for stock stacks or add `-f mark_classes=true` for poll-scoped attribution.
The benchmark uses separate release role processes with internal gRPC on
TCP. The four roles share two logical CPUs and an 896 MiB cgroup with no
swap. The SDK and the counter collector run on the remaining CPUs. Each
cell creates fresh disk-backed workflow and visibility files from the
Go SQLite schema. The runner verifies WAL and the bundled FULL default,
and checks both database file identities and the live binary SHA-256s.
Echo c128 runs 6,000 measured workflows following 200 warmups. The
ten-activity workload runs 1,500 measured workflows following 100
warmups. Both use the Go SDK, 1 KiB payloads and disabled stickiness.
Each shape runs one recorder-off and one recorder-on cell. These are
diagnostic cells for estimating overhead and absolute cost.

| Run | Exact head | Scope |
| --- | --- | --- |
| [48681574192](https://github.com/auenkr/cadence-rust/actions/runs/48681574192) | `9f50b2a7b15046946bc4dfd83dd56492a3da712f` | Stock release, Rust frame pointers, stock control and profiled cells |
| [48682090201](https://github.com/auenkr/cadence-rust/actions/runs/48682090201) | `bc5f2cfae4e9a2858448f4184e33021e1da72585` | Tagged release superseded to retain frame pointers in bundled C |
| [48682233404](https://github.com/auenkr/cadence-rust/actions/runs/48682233404) | `19fa8af8457b0093f66eb941daa8270d9fd01ce5` | Tagged release superseded after a local Go-fixture check flagged a Python struct layout mismatch |
| [48682477720](https://github.com/auenkr/cadence-rust/actions/runs/48682477720) | `3ecea5e4ed67000e99eda6fc1e8349240eb21f81` | Tagged release with Rust and C frame pointers and corrected durable ledger |

The overlay runs in the disposable hosted checkout and is archived as a
diff. It tags the detached gRPC handler's poll stack, including the
SQLite calls executed on that stack under `block_in_place`. A
successful completion decision is tagged separately from other decision
completion calls. Post-commit queue execution, subsequent RPCs, and
scheduler samples may occur outside the tagged RPC. Terminal batches
still contain the originating decision-completed event.

The ledger reads SQLite only after the measurement ends. It links the
SDK run IDs to closed executions, verifies their contiguous batch and
event IDs against the committed next event ID, and counts event and
append classes separately. The owner label for a batch with multiple
types uses create, terminal, decision completed, activity completed,
decision started, and activity started in that order. A buffered
activity can have an event in a batch whose owner is another class.
Labels from persistent rows identify append batches, while labels from
the profile identify CPU used by RPC polls. The latter can include
read-only, buffered, or idempotent work. The Python decoder passed the
existing Go nonempty and empty version-0 history fixtures and a
one-workflow fixture with the pinned SQLite schema.

## Go and Rust boundaries

- Go closes mutable state, appends each new history batch, updates the
  accumulated history size and then submits the execution mutation.
  Rust does the corresponding work in `prepare_update` then
  `write_update`. Start appends its new branch before creating the
  execution, and non-start performs a single autocommit history-node
  insert. New branch history-node and history-tree writes share their own
  transaction. The append can succeed before the execution write
  fails. Start keeps its existing error-specific branch cleanup and
  handles ambiguous results separately.
  [Go execution context](../../go/service/history/execution/context.go#L773) ·
  [Go SQL history store](../../go/common/persistence/sql/sql_history_store.go#L71) ·
  [Rust update](../../rust/crates/cadence-history/src/wiring/assembly/engine_cache.rs#L594) ·
  [Rust start](../../rust/crates/cadence-history/src/wiring/assembly/engine_start.rs#L344) ·
  [Rust SQL history store](../../rust/crates/cadence-persistence/src/sql_history_store.rs#L60)
- Go and Rust check the shard range before mutating current execution,
  enforce current-run ownership for an active update, check the
  execution's next event ID, and write its row, tasks and state maps
  together. Go SQLite removes the locking clauses from its shared SQL.
  Rust adapts shared SQL and takes SQLite's writer lock with
  `BEGIN IMMEDIATE`. The last-write version and close status in the
  current row affect reuse and other readers. Go and Rust both publish
  queue work after successful writes and account for ambiguous outcomes.
  [Go SQL execution](../../go/common/persistence/sql/sql_execution_store.go#L433) ·
  [Go SQL mutation](../../go/common/persistence/sql/sql_execution_store_util.go#L38) ·
  [Go SQLite conditions](../../go/common/persistence/sql/sqlplugin/sqlite/execution.go#L31) ·
  [Rust SQL execution](../../rust/crates/cadence-persistence/src/sql_workflow_store.rs#L567) ·
  [Rust SQLite transaction](../../rust/crates/cadence-persistence/src/history_sql_sqlite.rs#L110) ·
  [Rust publication](../../rust/crates/cadence-history/src/wiring/assembly/engine_cache.rs#L780)
- Go puts typed rows through its SQL plugins. Rust already has a typed
  `SqlWorkflowExecutionInfo` and `ExecutionRow`, then builds a generic
  Thrift field tree for the blob and binds the row via shared
  `SqlTx` values. The SQLite adapter already binds borrowed blobs and
  uses the statement cache. Native Matching uses typed rusqlite binds,
  but its tables and error contract have no History mutation entry
  point. Any fast path here would still have to preserve History row
  bytes, condition errors, task row writes and both durability boundaries.
  [Rust execution blob](../../rust/crates/cadence-persistence/src/sql_execution_store.rs#L279) ·
  [SQLite binding](../../rust/crates/cadence-persistence/src/history_sql_sqlite.rs#L232) ·
  [Native Matching](../../rust/crates/cadence-persistence/src/matching_sqlite_native.rs#L34)

## Independent profile cross-check

The older History A/A release profiles at `00ac9d2e4` provide a scale
check while the exact-base runs build. Each line's trailing measurement
weight is counted once per named bucket, ignoring function names inside
Rust generic arguments. Costs use the cell's total History CPU divided
by successful workflows. Inclusive buckets overlap. The measurements
below describe the earlier binary and runners.

| Named scope | Echo CPU-ms/workflow, two cells | Ten activities CPU-ms/workflow, two cells |
| --- | ---: | ---: |
| Whole SQL history append | 0.457–0.471 | 2.667–2.765 |
| SQL execution create/update | 0.809–0.830 | 4.430–4.551 |
| SQLite step or VM | 1.091–1.130 | 4.817–4.995 |
| Shard, current-run and generation checks | 0.098–0.103 | 0.564–0.613 |
| Current-row write | 0.029–0.036 | 0.127–0.161 |
| Execution-row encoding | 0.040–0.044 | 0.319–0.332 |

Both archives matched GitHub's registered digests. The echo SHA-256 was
`e1e5d25fbab5feb6e1bc9a6e9ecca4442a5cd754c8617bc29900880c76891360`
and the activity SHA-256 was
`0d5b0977487f073c0306a2a385b5574e5c9d42462e2507b6bb4776bed101bbb3`.
[Echo archive](https://github.com/auenkr/cadence-rust/actions/runs/48614694145/artifacts/16445168764) ·
[Activity archive](https://github.com/auenkr/cadence-rust/actions/runs/48614694300/artifacts/16446780729) ·
[Earlier A/A and rejected clone/guard candidates](https://github.com/auenkr/cadence-rust/blob/5d210b85d/memory/evidence/history-state-materialization-20261210.md)

Go's SQLite plugin uses the ncruces driver and Go's SQL connection
pool. This study uses Rust's bundled native SQLite and compares
transaction and schema contracts with Go by source. CPU shares apply
to the Rust engine and its native VFS. [Go SQLite DSN](../../go/common/persistence/sql/sqlplugin/sqlite/dsn.go#L60) ·
[Rust SQLite pool](../../rust/crates/cadence-persistence/src/history_sql_sqlite.rs#L28)

## First tagged-run recovery

The first tagged release run `48682477720` failed in the collector
after perf recorded 11,949 echo samples. The collector accepted exit
codes 0 and 130. It now also accepts a subprocess return of
`-SIGINT` and logs the observed result. Profile reduction still
requires a readable stack recording and at least 1,000 samples.
The initial stock run failed at the same check after recording
17,799 samples. Both tagged echo SDK cells reported 6,000 successful
workflows and zero errors. The recorder-off durable ledger verified
36,453 measured history batches and 66,000 events across its 6,000
closed executions. Of the 6,000 activity starts, 5,547 shared their
batch with decision completion and 453 had their own append. Every
terminal append contained decision completion followed by workflow
completion. The tagged recorder-off cell reached 213.87/s on AMD EPYC
9V45. The partial recording did not produce categorized stacks.
The artifact SHA-256 was
`fb55f9b064b6d74716dbebd75c7ff3c012f90f0151c5846400eae3fa05ae6dfc`.
[Initial tagged artifact](https://github.com/auenkr/cadence-rust/actions/runs/48682477720/artifacts/16474910382) ·
[Initial stock artifact](https://github.com/auenkr/cadence-rust/actions/runs/48681574192/artifacts/16472788868)

The stock archive matched SHA-256
`eddb022e97000d7be42f79c95f0caec3d6b0e75677ceeab464d7cb3cf41397c3`.
Its recorder-off echo completed all 6,000 workflows on AMD EPYC 9V74
at 85.80/s. The initial tagged and stock results used different
runners, so their throughput spread does not estimate tag overhead.

The patched collector is running at
`64d8f785e4c2f20677f32a4aca7b0be76ef18111`.
[Tagged rerun](https://github.com/auenkr/cadence-rust/actions/runs/48686033951) ·
[Stock rerun with Rust and C frame pointers](https://github.com/auenkr/cadence-rust/actions/runs/48686038668)
