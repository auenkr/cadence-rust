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
The [archived harness](https://github.com/auenkr/cadence-rust/tree/bb73bb0f4/evals/benchmark/history-transition)
contains the profiler overlay, ledger and reducer.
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

The patched collector ran at `64d8f785e4c2f20677f32a4aca7b0be76ef18111`.
[Tagged rerun](https://github.com/auenkr/cadence-rust/actions/runs/48686033951) ·
[Stock rerun with Rust and C frame pointers](https://github.com/auenkr/cadence-rust/actions/runs/48686038668)

## Stock release results

[Run 48686038668](https://github.com/auenkr/cadence-rust/actions/runs/48686038668)
succeeded at `64d8f785e4c2f20677f32a4aca7b0be76ef18111`.
Its Intel Xeon 6975P-C runner completed all 15,000 measured workflows
with zero SDK errors. The 12,635 echo samples and 13,013 ten-activity
samples folded successfully. The downloaded artifact matched SHA-256
`0fb433266a12ea1b5f66e9beecd4e240cf98bd33ced54a8f826c2dcad4419250`.
[Stock artifact](https://github.com/auenkr/cadence-rust/actions/runs/48686038668/artifacts/16476720740)

| Workload and recorder | Full / middle-half workflows/s | p95 / p99 ms | Stack / History CPU-ms per workflow | Stack peak / History RSS MiB | Full I/O stall, s | Device writes, GiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Echo, off | 215.10 / 209.57 | 1,388 / 1,528 | 7.87 / 4.28 | 429.8 / 200.3 | 0.366 | 5.28 |
| Echo, on | 213.40 / 213.87 | 1,195 / 1,315 | 8.11 / 4.48 | 438.5 / 198.0 | 0.329 | 5.33 |
| Ten activities, off | 49.52 / 49.43 | 4,136 / 4,441 | 34.26 / 16.93 | 405.9 / 198.1 | 0.457 | 4.90 |
| Ten activities, on | 47.58 / 47.57 | 3,520 / 3,815 | 35.76 / 18.18 | 400.8 / 197.5 | 0.387 | 4.92 |

All four cells kept their original file identities. The ledger
matched 36,373 and 36,440 echo appends and 45,010 and 45,094
ten-activity appends respectively to their closed measured executions.
The samples include system CPU. Device bytes are cgroup I/O deltas
for all four service roles. Full I/O stall is the cgroup pressure
counter, and does not measure aggregate fsync waiting time.

| Sampled scope | Echo inclusive / exclusive CPU-ms | Ten activities inclusive / exclusive CPU-ms |
| --- | ---: | ---: |
| Mutable-state apply | 0.185 / 0.185 | 0.672 / 0.669 |
| Mutable-state load | 0.191 / 0.092 | 0.267 / 0.159 |
| History event encoding | 0.024 / 0.024 | 0.162 / 0.162 |
| Whole durable history append | 0.495 / 0.031 | 2.305 / 0.168 |
| Whole SQL execution create/update | 0.841 / 0.057 | 3.894 / 0.256 |
| Execution-row blob encode | 0.041 / 0.041 | 0.239 / 0.239 |
| Conditions | 0.106 / 0.010 | 0.527 / 0.060 |
| Current row write | 0.032 / 0.006 | 0.108 / 0.021 |
| Execution maps | 0.013 / 0.005 | 0.190 / 0.043 |
| Execution task rows | 0.074 / 0.007 | 0.236 / 0.017 |
| Task blob encode | 0.005 / 0.005 | 0.034 / 0.034 |
| SQLite adapter | 1.360 / 0.159 | 5.120 / 0.566 |
| SQLite VM / B-tree / pager | 1.171 / 0.425 | 4.406 / 1.626 |
| SQLite statement preparation | 0.090 / 0.083 | 0.250 / 0.239 |
| VFS sync | 0.315 / 0.315 | 1.264 / 1.264 |
| VFS positioned writes | 0.235 / 0.235 | 0.884 / 0.884 |
| VFS positioned reads | 0.062 / 0.062 | 0.193 / 0.193 |
| VFS locks | 0.082 / 0.082 | 0.348 / 0.348 |
| Notification and wakeup | 0.229 / 0.128 | 1.009 / 0.580 |
| Queue dispatch | 0.508 / 0.342 | 1.854 / 1.289 |
| Named background tasks | 0.035 / 0.035 | 0.183 / 0.183 |
| Transport | 0.973 / 0.827 | 3.859 / 3.596 |
| Scheduler and residual Tokio internals | — / 1.307 | — / 5.493 |

All costs are per successful SDK workflow. Inclusive buckets overlap.
Exclusive values assign each stack to the recognized phase closest to
its leaf, giving recognizable VFS frames precedence over generic
kernel frames. The scheduler remainder includes samples with only
Tokio ancestry at the selected depth, and is an upper estimate of
scheduler work. Profile shares are scaled by History's process CPU
delta. These are on-CPU estimates. They do not include sleeping time
and some inlined work has no separate symbol. The recorded release did
not rebuild with debug information or add a production tracing path.

Stock live executable SHA-256s were:

- History `8d532c182e599f00996bdae6ac1e2c0383f934ee1b366e415f6313784d391210`
- Frontend and Matching `6552214fcb94eed1d85599deea052a9daa1ca9c38a6111b6b6b36547fc8a7067`
- Worker `638a19c976f7203cc0f95af149499dddde6a3d7f54b43af27a62526d5b2cb0e0`
- SDK `12ab3d3bcfe60f5e0d83d243c2c5b997b915983adb663851073f4833a071b5ae`

## Tagged RPC and append attribution

[Run 48686033951](https://github.com/auenkr/cadence-rust/actions/runs/48686033951)
succeeded at `64d8f785e4c2f20677f32a4aca7b0be76ef18111`.
The AMD EPYC 7763 runner completed 15,000 measured workflows with
zero SDK errors and recorded 21,877 echo and 21,778 activity samples.
Both successful runs observed perf return code `-2` after SIGINT.
Each recorder-on cell contained all six poll markers. The probe
matched the Rust demangler's closure-scoped poll symbols and rejected
a tagged profile with a missing class. The artifact matched SHA-256
`b40028f7c28faecef096c6aab76ec9cdd758f0065f6a189e3685909bdb8ca303`.
[Tagged artifact](https://github.com/auenkr/cadence-rust/actions/runs/48686033951/artifacts/16475599599)

| Tagged workload and recorder | Full / middle-half workflows/s | p95 / p99 ms | Stack / History CPU-ms per workflow | Stack peak / History RSS MiB | Full I/O stall, s | Device writes, GiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Echo, off | 128.97 / 126.56 | 1,548 / 2,244 | 13.01 / 7.13 | 462.1 / 192.9 | 1.235 | 2.65 |
| Echo, on | 123.16 / 121.79 | 1,394 / 1,433 | 13.94 / 7.90 | 417.5 / 190.4 | 1.073 | 2.67 |
| Ten activities, off | 28.90 / 28.44 | 6,104 / 6,538 | 57.70 / 28.31 | 393.0 / 190.2 | 1.398 | 2.46 |
| Ten activities, on | 27.56 / 27.61 | 6,337 / 6,976 | 61.08 / 30.98 | 405.4 / 194.1 | 1.336 | 2.46 |

The tagged runner differs from the stock runner. Compare costs
within each cell. Both runners used disk-backed ext4 and SQLite
WAL/FULL. The runner mounts reported `nobarrier`. These results
measure file-backed commits and do not establish physical power-loss
behavior. The full phase matrices, exclusive assignments, device
counters, and executed binary identities are archived in the
[reduced results](history-transition-cpu-20261211.json).

### Echo

| RPC class | Whole CPU-ms/workflow | Durable appends/workflow | State apply, inclusive | History append, inclusive | Execution write, inclusive |
| --- | ---: | ---: | ---: | ---: | ---: |
| create | 0.835 | 1.000 | 0.062 | 0.184 | 0.390 |
| decision started | 1.033 | 2.000 | 0.048 | 0.278 | 0.430 |
| decision completed | 0.600 | 1.000 | 0.040 | 0.152 | 0.223 |
| activity started | 0.042 | 0.076 | 0.004 | 0.010 | 0.017 |
| activity completed | 0.533 | 1.000 | 0.034 | 0.157 | 0.225 |
| terminal | 0.601 | 1.000 | 0.033 | 0.147 | 0.242 |
| outside tagged rpc | 4.256 | — | 0.058 | 0.000 | 0.001 |

### Ten activities

| RPC class | Whole CPU-ms/workflow | Durable appends/workflow | State apply, inclusive | History append, inclusive | Execution write, inclusive |
| --- | ---: | ---: | ---: | ---: | ---: |
| create | 0.792 | 1.000 | 0.051 | 0.185 | 0.394 |
| decision started | 3.723 | 7.376 | 0.161 | 1.024 | 1.488 |
| decision completed | 4.154 | 6.376 | 0.260 | 0.999 | 1.533 |
| activity started | 2.322 | 4.567 | 0.186 | 0.644 | 1.023 |
| activity completed | 5.012 | 9.814 | 0.270 | 1.447 | 2.235 |
| terminal | 0.646 | 1.000 | 0.037 | 0.166 | 0.232 |
| outside tagged rpc | 14.332 | — | 0.073 | 0.000 | 0.007 |

RPC CPU covers tagged polls including class-specific in-memory work,
prerequisite reads, writes, and their immediate publication. It excludes
time between polls and downstream execution on other tasks. The durable
ledger counted 36,454 echo batches and 45,200 activity batches in the
profiled arms. Activity start and completion can share another class's
durable append or persist state without emitting an immediate history
event. This makes append rates a separate denominator from RPC CPU.
The outside-tagged group includes transport and asynchronous queue
work. It includes 1.310/5.858 CPU-ms per echo/activity workflow in
exclusive transport and 0.495/1.994 in exclusive queue dispatch.

Tagged live History SHA-256 was
`597d1438e155cf919e450d2426cc27c9ca508d6d89137949043b07b1615f7981`.
All four role hashes in every cell matched the release manifest
before the SDK measurement. The stock and tagged runs used the same
Go SDK executable. Replay the offline reduction with
`python3 evals/benchmark/history-transition/reduce.py <extracted artifact>/out`.

## Disposition

Stop at attribution. The profiles put the largest named transition
costs in the independent append, the fenced execution transaction, and
their SQLite VM and VFS calls. The Go and Rust paths both require the
append before the execution mutation and publish durable tasks after
the execution write. Folding those two outcomes together would change
the failure and recovery contract. The measured groups give no
evidence for a detachable operation of comparable cost.

On stock echo, all named SQL condition checks together consume 0.106
CPU-ms per completion. Current-row updates consume 0.032 and the
entire execution blob encoder consumes 0.041. Even summing all three
inclusive buckets gives 0.179 CPU-ms, about 2.2% of the 8.11-ms stack
profile. The activity magnitudes are larger but similarly small
relative to their 35.76-ms stack budget. A typed bind or Thrift fast
path would retain the underlying SQL guards, row writes and durable
content, so only a subset of those totals is addressable. The prior
copy-only and guarded-read experiments already measured the effects
of the obvious partial changes. [Earlier prototype and guarded-read results](https://github.com/auenkr/cadence-rust/blob/5d210b85d/memory/evidence/history-state-materialization-20261210.md)

The exact hosted runs establish a whole-transition budget, but no
candidate meets the requested CPU and behavioral evidence. This branch
contains the attribution harness and evidence only. The reverse-order
candidate performance, mixed peer, restart/recovery, and fresh Clippy
plus workspace lanes apply once a qualifying runtime change exists.
