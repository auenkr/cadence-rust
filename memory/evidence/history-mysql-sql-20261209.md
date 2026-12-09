# History MySQL statement work after idle-pool tuning

Base source is `5d022cca4`. The prior frozen A/A experiment [48296733316](https://github.com/auenkr/cadence-rust/actions/runs/48296733316) at `4528d4d995b0975d0d4a5b07df4e17cb3b2c2dbc` ended cancelled. Its frozen control built successfully and it supplied no paired workload result. The earlier current-row write skip reduced statement count but regressed echo tails. [Release throughput evidence](v051-throughput-20261209.md) · [Idle-cap evidence](mysql-pool-churn-20261209.md)

The diagnostic uses the published amd64 binary and the existing History default-store idle setting of 20. Other pool fields and services use the stock template. The SQL snapshots read default Performance Schema digest totals at the same workload boundaries as stock MySQL status. Digests cover warmup, measurement, follow-up reads and background traffic. Summed statement elapsed time includes concurrent waits. It is separate from cgroup CPU and does not independently time commit fsyncs. Explicit COMMIT totals omit autocommit History node durability.

The paired mode changes only the History image, uses the same config template in both arms and runs control/candidate followed by candidate/control against fresh databases. All other service binaries in both cells come from the control image. MySQL uses stock durability, 1.5 CPU and 1,800 MiB. Each service gets one CPU and 1,400 MiB.

## Initial idle-20 snapshot

[Run 48340396118](https://github.com/auenkr/cadence-rust/actions/runs/48340396118) at `55f361288c8ba2829ce0e92365eab693ef6b0eb8` completed the SDK workload and teardown. Its verifier failed because MySQL 8.0.46's default digest summaries omit native prepared executions. Re-extraction from the [raw artifact](https://github.com/auenkr/cadence-rust/actions/runs/48340396118/artifacts/16303292287) succeeded after correcting the digest assertion. The single diagnostic cell had 2,000 successes and zero errors at c128. It delivered 77.69 full-window and 78.50 middle-half workflows/s, p95 2,193 ms and p99 2,317 ms. MySQL and History used 16.74 and 9.62 CPU-s per 1,000 successes. With 100 warmup starts and follow-up history reads, the server counted 140,910 prepared executions, 2,115 prepares and 17,160 explicit commits. There was one row-lock wait totaling 1 ms. The default-store packet-limit digest had 54 calls. This confirmed the low churn regime and retained durable MySQL settings `1/1/1`. It is a diagnostic cell on one runner.

The paired run adds endpoint snapshots of `prepared_statements_instances`. Count and elapsed-time deltas cover statements still installed at the end. Statements evicted from cache and statements from disconnected sessions are absent. The measurements are lower bounds and include the same warmup and follow-up traffic as the counters. SQL digest COMMIT entries measure summed server elapsed time for explicit commits. All workload rates and cgroup CPU use the SDK's measured window.

## Transaction audit and candidate

The Go and Rust append paths write a non-new branch with one autocommit INSERT, and commit a new branch's node plus tree metadata together in a single explicit transaction. History appends precede the execution mutation that references them. The append reuses the existing duplicate-key mapping and negated transaction ID. A connectivity error after an uncertain autocommit result propagates without a second send. The new-branch transaction can retry its begin before running the write closure, and any connectivity failure during write or commit poisons the connection. [Go append](../../go/common/persistence/sql/sql_history_store.go) · [Rust append](../../rust/crates/cadence-persistence/src/sql_history_store.rs) · [Backend](../../rust/crates/cadence-persistence/src/history_sql_backend.rs)

Execution writes retain the same shared shard-row lock and range comparison, current execution checks and writes, and exclusive next-event lock and condition. The mutation still commits execution, tasks and maps together. Keeping the reads avoids introducing new row-count and diagnostic lookup semantics for a stale condition, missing execution, concurrent update or lost response. The candidate moves already serialized node and execution bytes into the synchronous MySQL driver's owned parameters. The driver's Vec conversion stores the same bytes without a clone. Each execution uses the existing prepare/execute, result-drain and error handling. Postgres and SQLite use their existing borrowed execution method via the default adapter. The benchmark hypothesis is lower client-side copy work on two recurring SQL writes. Prepared execution counts and transaction counts should stay comparable. [Execution transaction](../../rust/crates/cadence-persistence/src/sql_workflow_store.rs) · [Driver adapter](../../rust/crates/cadence-persistence/src/history_sql_backend.rs)

## Hosted runs for the candidate

| Run | Head | Work |
| --- | --- | --- |
| [48342433947](https://github.com/auenkr/cadence-rust/actions/runs/48342433947) | `8c5d6f677915775386957e5ceaa927de987adc2a` | Published image diagnostic with live-prepared snapshots |
| [48342349781](https://github.com/auenkr/cadence-rust/actions/runs/48342349781) | `8c5d6f677915775386957e5ceaa927de987adc2a` | Fresh thin-LTO/16-codegen-unit builds for both arms, control `5d022cca4602d2961c3c402b9270002bf6ee0c7c`, c128, 2 × 3,000 measured workflows per arm, alternating order |
| [48342349604](https://github.com/auenkr/cadence-rust/actions/runs/48342349604) | `8c5d6f677915775386957e5ceaa927de987adc2a` | Uncached two-History MySQL mixed SDK and recovery gate at idle 20 |
| [48342349166](https://github.com/auenkr/cadence-rust/actions/runs/48342349166) | `8c5d6f677915775386957e5ceaa927de987adc2a` | Failed at hosted formatting on one function signature |
| [48342594948](https://github.com/auenkr/cadence-rust/actions/runs/48342594948) | `63b18e6a1d98e25151326f6846aab10d8ccb22e0` | Dedicated uncached Clippy followed by workspace tests. This head applies only the hosted formatting diff to the candidate. |

```sh
gh workflow run frontend-matching-benchmark.yml --ref t3/optimize-history-sql-throughput \
  -f trace_decision=mysql-history-sql -f service=all -f rust_services=frontend,matching,history,worker \
  -f requests=3000 -f warmup=100 -f repetitions=2 -f concurrency=128 -f mysql_args=none \
  -f fresh_build=true -f control_ref=5d022cca4602d2961c3c402b9270002bf6ee0c7c
```

## Verified statement attribution at idle 20

[Run 48342433947](https://github.com/auenkr/cadence-rust/actions/runs/48342433947) passed. The extraction matched the hosted JSON byte for byte, SHA256 `89166f8203e42931c6fa79ec1da4a0fb5885e3a47c2dc1a9f8e2472cc24305b0`. It includes binary and image hashes, exact pool configuration, and resource stats. The published image completed 2,000 of 2,000 measured workflows at c128 with zero errors, 73.55 full-window and 72.76 middle-half workflows/s, p95 2,421 ms and p99 2,494 ms. MySQL and History used 16.92 and 10.08 CPU-s per 1,000 successes. MySQL recorded 139,887 prepared executions, 1,917 prepares and 17,236 explicit commits. [Raw artifact](https://github.com/auenkr/cadence-rust/actions/runs/48342433947/artifacts/16303834461) · [Verified extraction](v051-throughput/history-idle20-sql.json)

| Recurring operation | Calls observed | Summed server elapsed (s) |
| --- | ---: | ---: |
| History node insert | 12,745 | 19.292 |
| Shard range shared read | 12,750 | 1.859 |
| Execution next-event exclusive read | 10,671 | 1.954 |
| Execution update | 10,671 | 2.929 |
| Current execution exclusive read | 10,671 | 2.016 |
| Current execution update | 10,671 | 2.024 |
| History tree insert | 2,074 | 0.394 |
| Default-store explicit COMMIT | 17,222 | 28.311 |

Prepared rows are lower bounds from the selected statements still installed at the ending snapshot. The 2,100 combined measured and warmup starts explain roughly six observed appends and five updates per started workflow. The explicit COMMIT row is a digest count across default-store callers, including other services. The node insert timer combines inserts within new-branch transactions and independent autocommit appends. It does not isolate I/O time inside the statement or the autocommit durability cost. The server reported two row-lock waits totaling 1 ms and no redo log-buffer waits. Appends and execution updates carry the serialized write payloads while the repeated fence reads each have a small parameter set.

## MySQL fault gates

[Mixed gate 48342349604](https://github.com/auenkr/cadence-rust/actions/runs/48342349604) passed all 434 checks at `8c5d6f677915775386957e5ceaa927de987adc2a`. Two Rust History hosts used the idle-20 default-store config with max-open unset. Go Worker and the existing Go SDK driver exercised in-flight decisions, activities, timers and signals through MySQL restart and loss of the primary History host. The built and launched binary hashes match in the [artifact](https://github.com/auenkr/cadence-rust/actions/runs/48342349604/artifacts/16304553037).

| Binary | SHA256 |
| --- | --- |
| History | `2f73aeebd873acc01186e3270ec5ed9b5fb3c57814ff1ac908a1a770946b905c` |
| Frontend/Matching | `b6951a69ea18bd94ccd843abcadd9e4a60794e46cba099eb045ffc078842b4a8` |

[Restart gate 48345509198](https://github.com/auenkr/cadence-rust/actions/runs/48345509198) was dispatched at `a8fecf5e0f1a8770d4516196537dc95cb8d07d9e`, after the mixed gate passed. The Rust source matches the formatting-corrected workspace run. It uses a fresh target and the gate release profile with 900 seconds of SDK starts. Faults include History SIGKILL, graceful History restarts, MySQL pause and Matching SIGKILL.

The restart gate passed all 52 checks. The SDK started and completed all 2,700 workflows, with zero failures or in-flight workflows at drain. End-to-end p95 was 13.10 s and p99 was 38.40 s across the fault window. The MySQL pause lasted 30 seconds. The built and launched hashes match in the [restart artifact](https://github.com/auenkr/cadence-rust/actions/runs/48345509198/artifacts/16310820754).

| Binary | SHA256 |
| --- | --- |
| History | `30d5a9b9c7fbb9907a8873b6a4fbae110e86c42b1a0ada19329c7ed468b1f619` |
| Frontend/Matching | `f1ecc7656b5460b1616f20996dd9e21bdf25c21fb246d60abe8e4d7ecf2b8eba` |

## Workspace CI retry

[Run 48342594948](https://github.com/auenkr/cadence-rust/actions/runs/48342594948) passed hosted formatting and fresh Clippy. The workspace test step was cancelled at the job's 90-minute limit after `mongodb::tests::database_is_required_but_connection_is_lazy` stalled. No assertion failure was logged for that test. [Run 48362096489](https://github.com/auenkr/cadence-rust/actions/runs/48362096489) repeats uncached Clippy and workspace tests at `fbfcf62e4e279706419074d984f0a955b517ee6e` with the same Rust source and no test filters.

Run 48362096489 passed Clippy and proceeded beyond the MongoDB test. Two cadence-matching absent-query tests failed at `matching_query_forward_family_tests.rs:473` after a synthetic poll returned an empty response instead of the expected error. The fixtures use fake History. The test source is identical to the control source. A third unfiltered fresh run [48365279526](https://github.com/auenkr/cadence-rust/actions/runs/48365279526) tests the same Rust tree at `f01ed1a9e`.

## Paired throughput result and decision

[Run 48342349781](https://github.com/auenkr/cadence-rust/actions/runs/48342349781) passed at `8c5d6f677915775386957e5ceaa927de987adc2a`. Both arms used fresh thin-LTO/16-codegen-unit builds. Each cell completed all 3,000 workflows with zero errors. The AMD EPYC 9V45 runner, SDK driver, non-History binaries, MySQL image and resource limits were shared. The four MySQL containers had distinct IDs and all reported durability settings `1/1/1`. The rendered History default-store and visibility pool fields were identical across cells, with idle 20 on the default store and max-open unset. The verified extraction reproduced the hosted summary byte for byte, SHA256 `2883cdb6f1676e8cd3c3907faf0b032b48e41137be283c19ddf1997f48674c88`. [Raw artifact](https://github.com/auenkr/cadence-rust/actions/runs/48342349781/artifacts/16313614055) · [Verified extraction](v051-throughput/history-idle20-paired.json)

| Pair and arm in execution order | Full / middle-half workflows/s | p95 / p99 ms | MySQL / History / total CPU-s per 1,000 | Prepared executes / prepares / explicit commits |
| --- | ---: | ---: | ---: | ---: |
| 1 control | 108.47 / 111.96 | 1,799 / 1,867 | 10.35 / 6.48 / 21.96 | 213,803 / 4,730 / 24,466 |
| 1 candidate | 106.23 / 103.01 | 2,229 / 2,727 | 10.30 / 6.51 / 21.86 | 212,418 / 4,095 / 24,566 |
| 2 candidate | 109.55 / 113.30 | 1,689 / 1,794 | 10.15 / 6.32 / 21.46 | 213,664 / 5,613 / 24,297 |
| 2 control | 112.15 / 110.92 | 1,671 / 1,829 | 10.18 / 6.37 / 21.62 | 214,426 / 5,090 / 24,616 |

| Runtime | SHA256 |
| --- | --- |
| Control History | `48e6a8366b2bbc74146e91dd70e99156a609d195eb81f127b1f53a151c430ca0` |
| Candidate History | `5d555b937271d7258bce9462f6923dbd0a964b8ffe03bade6fd8c499a925f0bb` |
| Shared Frontend/Matching | `b22ff24592ed7026804a4dd88ff88a8f86e351c8d1c2e26c62c9606cd87a8a6c` |
| Shared Worker | `18fa829b7ffdff017c8d30d511aa6c705bf8bc1d1199b89b31b2bb9195c1f4a3` |
| SDK driver | `b230515c78ee4dcacad99ab3c3bba4ea8da29b9d566f80a028a4bff850fe6aa7` |

Full-window throughput fell 2.1% and 2.3%. Middle-half throughput changed by −8.0% and +2.1%, and p99 changed by +46.0% and −1.9%. Total CPU per 1,000 fell less than 1% in both pairs, and History CPU changed direction. The workload completed successfully in all cells and the explicit commit and prepared execution counts stayed close. The paired measurements fail to establish a throughput or tail-latency gain. The experimental Rust change was removed from the branch tip. Its commits remain available for reproduction, and the branch retains the opt-in tooling and evidence. Re-running the original Actions run uses the candidate head shown above.

The retained branch has Rust tree `37bd4dac437960a58e88866b9218adfe3d683a56`, Go gitlink `1942827eba428917911824b8b701d0ff9861fb73` and Go overlay tree `a0e933f966ecb3e995d736b320fccbba5d1fc258`. All three match the control and the already successful fresh Clippy/workspace run [48328388871](https://github.com/auenkr/cadence-rust/actions/runs/48328388871). The retained harness passed its 37 Python unit tests, and the hosted worker verified both the single-arm and paired evidence.

The third candidate run 48365279526 passed Clippy. Its workspace test step was cancelled after the A/B retired the candidate. The experimental source has no successful full-workspace test conclusion. This does not affect the passing evidence for the retained control source.
