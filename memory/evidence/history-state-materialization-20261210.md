# History execution-state materialization

Branch `t3/history-state-materialization` started at `bb2d5c49caebc2828e37eb9ad77b74f5e62e8370` from origin/master. The goal is 3,899 durable Go SDK workflows per second on two logical CPUs, a budget of 0.513 stack CPU-ms per workflow. This experiment leaves the Go-compatible history append and the fenced execution mutation as separate persistence operations.

## Successful mutation call-count audit

| Path | Stock work per successful mutation | Candidate work |
| --- | --- | --- |
| Hot decision start and completion | Load cached state before the action and again before close. Each hit clones an `Arc`. Each load refreshes bad binaries and resolves current failover version. | Same. The workflow lock serializes engine state access. Domain policy can change independently of the lock. |
| Hot activity start and completion | Updater entry loads state, the retry loop loads before the action, and the context loads before close. These hits reuse the state behind the `Arc`. | Same. The stale-state, error release and cancellation paths still invalidate the cache. A retry's reload can observe a different generation. |
| SQL execution mutation | `close_transaction` produces the owned persistence execution info, then `apply_mutation_tx` clones it into a temporary snapshot and `execution_write` clones that snapshot. The SQL converter copies payloads into the typed SQL struct, then the Thrift struct builder copies them again. | The writer borrows the mutation's execution info and metadata after the same generation check. The SQL struct still owns its values, then transfers them to the Thrift values. Two full info copies and one set of SQL-to-Thrift payload copies removed per SQL mutation. |
| SQL create and reset snapshot | `execution_write` clones the entire snapshot, including maps that the execution-row encoder never reads. It re-parses the already-validated row identity. | The writer borrows the snapshot's execution info only. A create with zero start time still copies that info to insert the generated timestamp. |
| Successful mutation notification | Clones the entire engine execution view for state and close status, then separately locks three times for event IDs and once for version histories. | Reads the five scalars and clones the still-owned version histories in one lock. No copy of the full engine view. |

[Engine cache](../../rust/crates/cadence-history/src/wiring/assembly/engine_cache.rs) · [Decision handlers](../../rust/crates/cadence-history/src/wiring/assembly/engine_decision.rs) · [Mutable-state close](../../rust/crates/cadence-history/src/wiring/assembly/engine_close.rs) · [SQL mutation path](../../rust/crates/cadence-persistence/src/sql_workflow_store.rs) · [Codec](../../rust/crates/cadence-persistence/src/sql_execution_store.rs)

The SQL copy reduction is two complete copies of each nonempty execution-context payload, memo value, search attribute and completion-event blob, plus one copy of each when the typed SQL representation becomes the wire struct. The reduction therefore scales with the execution row's payload. An ordinary mutation with a 1 KiB execution context avoids 3 KiB of copies of that field alone, plus allocations, keys, strings and other payloads. The SDK benchmark's 1 KiB echo argument is a history payload. The call-count reduction does not imply that the execution context in that benchmark is 1 KiB.

The old stock echo profile attributed 19.0% of inclusive History sample weight to SQLite VM frames, 6.47% to VFS and kernel sync, and 1.99% to the union of named encoding and conversion frames. Inlined clones can escape the named buckets. The SQLite contention probe measured about seven History transactions per completion, 3.70–3.86 ms of aggregate explicit COMMIT wall time per completion, and 0.97–1.02 ms across all History query calls. There is no evidence that removing engine-cache reloads can address this gap. The candidate removes identifiable data copies inside the fenced mutation, with no claim that it removes SQLite statements or syncs. [Stock profile and contention probe](sqlite-contention-20261210.md) · [Codec comparison](history-codec-hotpath-20261210.md)

The SQL codec field list and optional emission predicates match the starting source after rewriting ownership expressions. Go's SQL row layout, field order and omission of legacy field 44 remain in the shared encoder. The same SQL conditions, writes and errors run in their original sequence. The request and cached mutable state are retained through append and commit as before. The patch does not use a cached SQL generation to replace a persistence fence.

## Hosted runs

| Run | Head | Parameters | Conclusion |
| --- | --- | --- | --- |
| [48614694145](https://github.com/auenkr/cadence-rust/actions/runs/48614694145) | `00ac9d2e480fe633b44b9b68851e33f2d3a5bc48` | Stock History profile, durable SQLite c128 echo, one 6,000-workflow A/A pair | Pending |
| [48614694300](https://github.com/auenkr/cadence-rust/actions/runs/48614694300) | `00ac9d2e480fe633b44b9b68851e33f2d3a5bc48` | Stock History profile, durable SQLite c128 ten-activity workload, one 1,600-workflow A/A pair | Pending |
| [48615389216](https://github.com/auenkr/cadence-rust/actions/runs/48615389216) | `1989b2719e8d7aab841329997488353c4aff01b6` | Candidate A/B, echo, 2 × 6,000 completions per arm, 200 warmup per cell | Pending |
| [48615389010](https://github.com/auenkr/cadence-rust/actions/runs/48615389010) | `1989b2719e8d7aab841329997488353c4aff01b6` | Candidate A/B, ten activities, 2 × 1,600 completions per arm, 80 warmup per cell | Pending |
| [48615389341](https://github.com/auenkr/cadence-rust/actions/runs/48615389341) | `1989b2719e8d7aab841329997488353c4aff01b6` | Workspace formatting on Ubuntu | Success, empty format patch |

Dispatch `frontend-matching-benchmark.yml` in the public repo with `database=sqlite-compare`, `trace_decision=low-end-sql`, `rust_services=all`, `mysql_args=none`, `concurrency=128`, and the pinned baseline as `control_ref`. Set `profile=history` for stock attribution and `profile=0` for throughput. The harness pins all server roles to the same two CPUs, puts the SDK driver and collector on the other CPUs, and alternates arm order with fresh disk-backed WAL files. Both initial candidate runs pin the built images and hash the executables at their container paths. The follow-up harness hashes `/proc/<pid>/exe` at both sides of the measurement window.
