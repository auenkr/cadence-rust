# SQLite statement work in History

The lane uses the already qualified statement-cache and bind adapter from `f23906b28`. The isolated benchmark control is `0848190ecf17134a2773b6f44e109c4aabcbc6aa`. The Go SDK benchmark dependency is `go.uber.org/cadence v1.4.0-rc.3`. The harness installs the Go SQLite schemas and uses fresh disk-backed WAL files, bundled default full synchronization, two shared stack CPUs, and a separate CPU set for the SDK and sampler.

## Existing CPU sample

The archive from run [48509178537](https://github.com/auenkr/cadence-rust/actions/runs/48509178537/artifacts/16391581977) matched SHA256 `0b3426f0fde677a93663b9e3eda52d89964b972bd25b369ad86727175d909ae5`. The control and adapter arms contained 108,760,171,499 and 105,098,709,182 folded perf weight units, respectively. In both files, split each line at the final space, sum the trailing weight for the denominator, and count each stack once per bucket only when it contains `sqlite3_step`. Buckets overlap.

| Stack filter inside `sqlite3_step` | Stock History CPU | History CPU with cached adapter |
| --- | ---: | ---: |
| Any `sqlite3_step` | 18.975% | 20.794% |
| `sqlite3Btree` | 12.543% | 13.076% |
| `sqlite3BtreeCommit`, `vdbeCommit`, `sqlite3PagerCommit`, `walFrames`, or `sqlite3WalFrames` | 8.453% | 9.038% |
| `fsync` or `fdatasync` | 6.396% | 6.887% |
| `SqlTx>::execute` | 10.421% | 10.686% |
| `SqlTx>::query` | 2.958% | 3.630% |
| `SqlWorkflowStore>::assert_current` | 0.343% | 0.635% |

The CPU recorder includes SQLite's commit and filesystem work. Statement VM counters below track opcodes rather than time. A query can execute more opcodes and still cost less CPU than a smaller write that dirties pages.

## Hosted diagnosis

| Workload | Head | Run |
| --- | --- | --- |
| SDK echo, 2,500 measured with 100 warmup | `c8487462a0e4ac4634a663e97e63f84306ddb611` | [48530135294](https://github.com/auenkr/cadence-rust/actions/runs/48530135294) |
| SDK activities, 600 measured with 40 warmup at 15 starts/s | `c8487462a0e4ac4634a663e97e63f84306ddb611` | [48530140840](https://github.com/auenkr/cadence-rust/actions/runs/48530140840) |

Both dispatches used `frontend-matching-benchmark.yml`, `database=sqlite-compare`, `rust_services=all`, `trace_decision=low-end-sql`, `mysql_args=none`, `repetitions=1`, `concurrency=128`, `fresh_build=true`, and the exact control SHA above. The diagnostic branch records `SQLITE_STMTSTATUS_VM_STEP`, `FULLSCAN_STEP`, and `SORT` after statement execution and resets each cached statement's counters. It records affected or returned rows and captures `EXPLAIN QUERY PLAN` for the first occurrence of each SQL template using its real binds on the active fixture connection. SQL templates identify classes. The snapshot is bounded to 128 classes and refreshed every 128 calls. It includes startup and warmup and trails the end-of-cell snapshot by at most 127 counted statement executions. Explicit transaction-control statements are outside these counters. The diagnostic artifacts are for attribution.
