# History MySQL current-row writes, 2026-12-09

Frozen Rust control `4c1c0b72405e9671200f344235df800824bad0fe`.
Go submodule `1942827eba428917911824b8b701d0ff9861fb73` with the frozen tree's
`go-overlay`. Candidate code is `c52384d685b9f3c27ac3d9499f9d3df9e165ab94`.
`69babe9f4009f6c768d5f8fa96f744c41e2758a6` adds diagnostic counters, and
`7c9b828bd8e142462f7da03f3a5bb2995e561f42` applies hosted rustfmt to that code.

## SQL attribution

| Statement family | Rust path | Persistence contract |
| --- | --- | --- |
| `INSERT history_node`, `INSERT history_tree` | `EngineExecutionContext::prepare_update` → `SqlHistoryV2Store::append_history_nodes` | Ordinary history append is its own non-retried autocommit. Creating a branch inserts both rows in the same transaction. |
| `START TRANSACTION`, `COMMIT` | `SqlBackend::transaction_inner` around `SqlWorkflowStore::update` | The execution and its task and map rows commit atomically. The retry loop handles connectivity loss during transaction start. |
| `SELECT range_id FROM shards ... LOCK IN SHARE MODE` | `SqlWorkflowStore::lock_shard` | The row protects the persisted range until commit. Stale owners fail before any execution changes. |
| `SELECT ... FROM current_executions ... FOR UPDATE` | `SqlWorkflowStore::current_tx`, via `assert_current` | Verifies the active run, preserves missing and wrong-run errors, and holds the row through commit. |
| `UPDATE current_executions` | `SqlWorkflowStore::current_write` | Active updates may change state, close status or versions. Continue-as-new changes the current run. This is the only statement the candidate can omit. |
| `SELECT next_event_id FROM executions ... FOR UPDATE`, then `UPDATE executions` | `SqlWorkflowStore::apply_mutation_tx` → `lock_condition`, `execution_write` | Validates the expected next event ID and commits the new execution data before publishing task visibility. |
| `INSERT transfer_tasks`, `INSERT timer_tasks`, `REPLACE activity_info_maps`, `DELETE activity_info_maps` | `SqlWorkflowStore::tasks`, `SqlHistoryTasks::insert_tx`, `SqlWorkflowStore::maps` | Tasks and map records use the execution transaction. Same-table task and map batches already share a statement. |
| Task-table range `SELECT` | `SqlHistoryTasks::get_page` | Queue reads are separate calls. Counts vary with notifications, background polling and runtime. |

The corresponding pinned Go paths are `go/common/persistence/sql/sql_execution_store.go::updateWorkflowExecutionTx` and `sql_execution_store_util.go::assertRunIDAndUpdateCurrentExecution` and `lockNextEventID`. Go takes the same database locks. Rust's `EngineExecutionContext::write_update` also holds the per-shard task write gate across the execution transaction, task notifications and read-level advancement. The candidate saves a client/server request inside that critical section. It makes no claim of eliminating a lock or changing which transaction wins.

The echo fixture executes one activity between two decisions. The activities fixture executes five activities serially and five concurrently. Activity starts, activity completions and decision updates reach the same active mutation path. The number of eligible writes therefore follows the operations that leave the current row unchanged. Workflow closure, run replacement and version or state transitions still take the original write path.

## Prior experiments and scope

- The November autocommit and connection-isolation fix reduced Rust from 32.7 to 7 transaction pairs per workflow in the fixed-arrival echo sample, and approximately 146 to 94 wire round trips per workflow. The events cache addressed extra history reads. The frozen tree already contains those fixes. [Round trips](eff-db-roundtrips.md) · [SELECT attribution](eff-db-selects.md)
- The older c64 History profile attributed 39.3% of sampled CPU to syscalls and I/O, with about 88% of stacks below a SQL call. The more recent profile attributed 30.04% inclusively to the MySQL driver and 32.37% to kernel syscalls at c64. These profiles used different versions and categories. [Earlier profile](perf-history-profile-c64-20261124.md) · [Recent profile](../speed-work-20261208.md)
- Map batching removed roughly 15,400 statements across 22 long-history workflows and was neutral within the A/A spread. The task-write-gate work moved combined-update history appends outside the long critical section. The subsequent cancellation-guard and transport cleanup was neutral at c16. [Map batching](perf-long-history-2-20261130.md) · [Shard gate](perf-shard-write-lock-20261124.md) · [Write overhead](perf-write-overhead-20261130.md)

## Candidate and fault boundaries

For an ordinary MySQL `UpdateCurrent` with no replacement snapshot, compare all six writable current-row fields already returned by the existing exclusive lock. Exact equality allows skipping the update. On the stock Go MySQL schema the original statement would return one matched row via `CLIENT_FOUND_ROWS` and leave the row data identical. Exact Rust string equality includes casing, independently of SQL collation. The focused regression covers independent changes to each field.

The shard range fence and current-row lock cover the execution condition, durable task and map writes and transaction commit in the original order. Queue notifications follow commit. A database crash after the row lock propagates through the remaining write or commit. The diagnostic benchmark collects prepared executions, row-lock waits and row-lock milliseconds.

The execution condition needs the observed `next_event_id` for the conflict error and distinguishes a missing execution from a stale mutation. A guarded update with a follow-up read on zero matched rows would introduce another observation after the guard failed under READ COMMITTED. Combining shard and execution locks in a join would require preserving the lock order and acquisition on missing rows. Moving the history append inside the execution transaction would change the existing commit and retry boundaries. Those alternatives require a separate equivalence argument before benchmarking.

## Hosted validation

| Check | Head | Run | Conclusion |
| --- | --- | --- | --- |
| Uncached workspace fmt, Clippy and tests, initial | `c52384d68` | [48231958958](https://github.com/auenkr/cadence-rust/actions/runs/48231958958) | Hosted fmt flagged one call layout, corrected by `7c9b828bd` |
| Uncached workspace fmt, Clippy and tests | `7c9b828bd` | [48232168083](https://github.com/auenkr/cadence-rust/actions/runs/48232168083) | Success, 4,093 passed, 45 ignored, including the six-column equality regression |
| MySQL mixed SDK gate with two History hosts | `c52384d68` | [48231958891](https://github.com/auenkr/cadence-rust/actions/runs/48231958891) | Success, 434 checks with zero failures |
| MySQL History restart, DB outage and Matching kill | `c52384d68` | [48231958919](https://github.com/auenkr/cadence-rust/actions/runs/48231958919) | Success, 52 checks and 4,500 workflows with zero failures |
| Frozen echo SQL attribution | `7eea7c2a` | [48231703935](https://github.com/auenkr/cadence-rust/actions/runs/48231703935) | Success, identical Rust, Go and driver trees to `4c1c0b724` |
| Echo, Go and two Rust arms, 1/16/64, five repeats, 1,000 workflows, uncached | `69babe9f4` | [48232031554](https://github.com/auenkr/cadence-rust/actions/runs/48232031554) | Canceled at the 90-minute job limit after all 45 measurement cells completed |
| Activities, same arms, 16/64, three repeats, 200 workflows, uncached | `69babe9f4` | [48232031708](https://github.com/auenkr/cadence-rust/actions/runs/48232031708) | Success, all 3,600 workflows completed |
| Echo three-arm SQL general log | `69babe9f4` | [48232031555](https://github.com/auenkr/cadence-rust/actions/runs/48232031555) | Success, all nine cells completed |
| Activities three-arm SQL general log | `69babe9f4` | [48232031807](https://github.com/auenkr/cadence-rust/actions/runs/48232031807) | Success, all six cells completed |

The unprofiled benchmarks use the MySQL image defaults, closed loop, 1,024-byte payloads, and Rust Frontend, Matching, History and Worker in both Rust arms. Each unprofiled cell warms up 100 workflows. The diagnostic echo cells run 30 warmup and 100 measured workflows, and activities cells run 20 warmup and 50 measured workflows. SQL capture starts before the SDK driver, so normalize statement counts by successful warmup plus measured workflows. Resource counters and latency apply to the marker-bounded measured window. Use the diagnostic runs for statement and lock attribution. General logging and statement consumers perturb throughput. [Diagnostic overhead](mysql-sqltrace-overhead-20261203.md)

The mixed gate covered SDK activity completion, execution reset, termination, retry and cron continue-as-new, and signaling and completing after service restart. Its Rust binary SHA256s were `5e2e4d8eb29d8595502457b7a3ec0f8904f679f961569592353cb28836090597` for History and `1d44d1de8df690605bc931400e5ef4b92aadad43cdcffc46d54d82621d7db431` for the server. [Mixed gate](https://github.com/auenkr/cadence-rust/actions/runs/48231958891)

The MySQL restart gate completed all 4,500 SDK workflows at three starts per second through the 1,500-second fault schedule, including a 30-second database outage. It reported 7,595 retried calls and zero failed or in-flight workflows at completion. The Rust binary SHA256s were `c00d6e13135dedb32780e368f23d103452d7d09017f9e611439eca447b516d02` for History and `871ca209cdee49fda0bb2af87839d28b45dbef789c280ead87dc41826e3c5d15` for the server. [Restart gate](https://github.com/auenkr/cadence-rust/actions/runs/48231958919)

For each benchmark artifact, verify the source hashes, arm images in `identities-*.json` and zero failed workflows in every `result-*.json`. Compute ratios within each repetition at equal driver concurrency. Use `resources-*.json` for service CPU and `cgroup-extra-*.json` for MySQL CPU and throttling, and normalize CPU by measured successful completions. Use `sqldigest-reset-*.log` and `sqldigest-*.log` to difference cumulative MySQL metrics, and use the full general-log `Execute` statement groups for prepared SQL attribution. The performance-schema statement history is a bounded sample and prepared executes are absent from the digest summary. Shared-background SQL and instrumentation queries are included in the global totals.

## Frozen echo counts

The diagnostic dispatch targeted master shortly after its documentation-only update to `7eea7c2a6ba2248a085e41cef87d9cd833d6e1cc`. The paired workflow uses its checked-out branch head, and GitHub's source comparison shows only `memory/speed-work-20261208.md` changed from the requested frozen SHA. The diagnostic and exact-head c128 runs produced the same Go server and all three Rust binary hashes. All six diagnostic cells completed successfully. [Source comparison](https://github.com/auenkr/cadence-rust/compare/4c1c0b72405e9671200f344235df800824bad0fe...7eea7c2a6ba2248a085e41cef87d9cd833d6e1cc) · [Diagnostic](https://github.com/auenkr/cadence-rust/actions/runs/48231703935)

| Echo SQL per workflow | Go c1 | Rust c1 | Go c16 | Rust c16 | Go c64 | Rust c64 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Prepared statement executions | 61.05 | 60.97 | 64.04 | 63.12 | 64.79 | 63.55 |
| Transaction commits | 7.28 | 7.18 | 8.33 | 7.98 | 8.38 | 7.98 |
| Current-row locks and, separately, updates | 5.00 | 5.00 | 5.09 | 5.08 | 5.19 | 5.11 |
| Execution row locks and, separately, updates | 5.00 | 5.00 | 5.09 | 5.08 | 5.19 | 5.11 |
| Range fence and, separately, history node inserts | 6.01 | 6.01 | 6.09 | 6.08 | 6.19 | 6.11 |
| History node reads | 3.19 | 3.19 | 3.19 | 3.19 | 3.19 | 3.19 |

The current-row update accounts for about 8% of prepared executions in these frozen Rust cells. This is the statement share before applying the equality guard. The candidate must still write transitions such as closing the workflow, so the measured savings will be smaller than that ceiling.

At concurrency 128, run 48231377278 passed artifact verification at the exact frozen head with three repetitions and 1,000 measured workflows per cell. Runner CPU was AMD EPYC 9V74. Go/Rust median throughput was 36.612/55.309 workflows/s, p95 was 5,587.922/4,638.155 ms and p99 was 5,992.912/5,164.379 ms. Go/Rust used 14.472/8.800 History and 21.173/15.089 MySQL CPU-seconds per 1,000 completions. This comparison has no candidate arm. [Frozen c128 benchmark](https://github.com/auenkr/cadence-rust/actions/runs/48231377278)

| Frozen benchmark runtime | SHA256 |
| --- | --- |
| Go server | `1bacf2b3eb8ee224e235deb2f71b2178491f00cdc76cc986ea74e2a598aae98d` |
| Rust Frontend and Matching | `2c8cb7d582386febedb713ddaf72c27154c114a9f0a72d424199ef35a79d1e26` |
| Rust History | `83c9c4b91cd07ff6f7ee1d682ecbe70b18e6a1435def2a878fb70ea1d2628fee` |
| Rust Worker | `b6ffe9cf82241dbcf8034556a6a96789b9162ad42578620ec8a19a12226bf026` |

The other two frozen runs matched these binary hashes and passed artifact verification. Each ran five repetitions with 10 warmup and 1,000 measured workflows per cell, all with zero failures. Rows report Go/Rust medians.

| Runner | Concurrency | Workflows/s | p95 ms | p99 ms | History CPU-s/1,000 | MySQL CPU-s/1,000 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| EPYC 9V45 | 1 | 23.738 / 24.950 | 77.721 / 100.443 | 109.283 / 109.965 | 15.964 / 6.746 | 17.694 / 11.135 |
| EPYC 9V45 | 16 | 53.498 / 77.074 | 410.619 / 297.583 | 466.970 / 325.635 | 14.204 / 8.743 | 20.583 / 18.655 |
| EPYC 9V45 | 64 | 21.278 / 73.608 | 4,282.193 / 1,316.776 | 5,251.247 / 1,393.213 | 44.358 / 9.345 | 26.914 / 19.877 |
| EPYC 9V74 | 1 | 17.801 / 22.538 | 129.972 / 117.148 | 244.575 / 210.602 | 17.818 / 6.238 | 19.976 / 11.605 |
| EPYC 9V74 | 16 | 29.027 / 57.963 | 1,189.250 / 525.087 | 1,696.591 / 834.734 | 16.803 / 9.667 | 24.105 / 16.151 |
| EPYC 9V74 | 64 | 19.321 / 54.704 | 5,414.311 / 2,266.113 | 6,386.521 / 2,937.709 | 34.685 / 10.674 | 27.255 / 16.713 |

Identical Rust binaries measured 54.704 and 73.608 workflows/s at c64, a 34.6% difference between runner samples. The c64 Rust History CPU quota throttled for a median 0.008 and 0.027 seconds per 1,000 completions, versus 25.785 and 10.754 for Go on the respective runners. Same-run candidate/control comparisons are needed to resolve the much smaller expected effect of omitting current-row writes. [EPYC 9V45](https://github.com/auenkr/cadence-rust/actions/runs/48231368648) · [EPYC 9V74](https://github.com/auenkr/cadence-rust/actions/runs/48231372680)

## Activities performance

Run 48232031708 used AMD EPYC 9V45. The exact frozen control and Go hashes matched the frozen benchmark above. The candidate hashes were `87cba345c91f0fc6695d4bea938701a00ecda9ac82139f68c5c7f68b10d41e08` for Frontend/Matching, `10a0bee82784630ca22068c5174287fca877e2cfa522516e8d4939c907dc4241` for History, and `b916b75620a2b8cf4f1a10712d4ca2cd07fafd4d55ce7f17576035ece16fee17` for Worker. The table reports Go / frozen Rust / candidate medians. [Activities benchmark](https://github.com/auenkr/cadence-rust/actions/runs/48232031708)

| Concurrency | Workflows/s | p95 ms | p99 ms | History CPU-s/1,000 | MySQL CPU-s/1,000 | Cluster + DB CPU-s/1,000 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 | 15.297 / 21.070 / 23.257 | 1,415 / 961 / 912 | 1,549 / 1,047 / 1,001 | 44.642 / 27.855 / 28.436 | 65.260 / 48.043 / 47.921 | 140.020 / 97.261 / 98.760 |
| 64 | 16.299 / 21.980 / 23.880 | 5,275 / 3,588 / 3,438 | 5,674 / 3,921 / 3,963 | 44.569 / 30.492 / 29.518 | 64.815 / 50.334 / 48.718 | 138.717 / 103.023 / 100.950 |

Relative to the paired Rust control, median throughput increased 10.37% at c16 and 8.64% at c64, with ranges of +0.17% to +10.38% and +1.39% to +10.77%. Median paired p95 decreased 5.10% and 4.41%, with all six pairs improving. Paired p99 ranges crossed zero at both levels. MySQL CPU per 1,000 was lower in all six pairs, with median paired changes of −1.89% and −3.24%. History CPU per 1,000 fell a median 1.67% at c64, with all three pairs improving. At c16, History and total CPU changes were mixed across repetitions. These three pairs per concurrency came from one runner.

The activities SQL diagnostic used a separate AMD EPYC 9V74 runner and matched all unprofiled binary hashes. Each of the six cells completed 50 measured and 20 warmup workflows. All 12 SQL reset and snapshot commands succeeded. Rows report Go / frozen Rust / candidate counts per completed workflow. [Activities diagnostic](https://github.com/auenkr/cadence-rust/actions/runs/48232031807)

| Statement or counter | c16 | c64 |
| --- | ---: | ---: |
| Current-row updates | 31.03 / 30.79 / 1.00 | 31.27 / 30.79 / 1.00 |
| Current-row locks | 31.03 / 30.79 / 30.53 | 31.27 / 30.79 / 30.79 |
| Execution locks and, separately, execution updates | 31.03 / 30.79 / 30.53 | 31.27 / 30.79 / 30.79 |
| Shard range fences | 32.04 / 31.80 / 31.54 | 32.27 / 31.79 / 31.79 |
| Transfer task inserts | 11.27 / 10.96 / 11.00 | 11.44 / 11.03 / 11.10 |
| Timer task inserts | 20.73 / 21.17 / 20.76 | 20.67 / 21.10 / 20.97 |
| Activity map deletes | 10.00 / 10.00 / 10.00 | 10.00 / 10.00 / 10.00 |
| Transaction starts and, separately, commits | 40.06 / 38.84 / 38.70 | 39.74 / 37.59 / 38.23 |
| Prepared statement executions | 290.40 / 287.89 / 256.16 | 289.31 / 284.54 / 256.37 |

The candidate kept one current-row update per completed workflow and removed 29.53 to 29.79 writes per completion relative to its own locked rows. Total prepared execution counts fell 11.0% at c16 and 9.9% at c64 versus frozen Rust. InnoDB recorded zero row-lock waits and zero row-lock milliseconds in all arms at both levels. Transaction starts equaled commits and the rollback counters stayed at zero. The removed work was statement traffic on the critical path. In-process shard-gate wait time requires separate instrumentation.

## Echo candidate SQL counts

The echo diagnostic used AMD EPYC 7763 and matched the activity benchmark's runtime hashes. Each of the nine cells completed 100 measured and 30 warmup workflows. Rows report Go / frozen Rust / candidate counts per completed workflow. [Echo diagnostic](https://github.com/auenkr/cadence-rust/actions/runs/48232031555)

| Statement or counter | c1 | c16 | c64 |
| --- | ---: | ---: | ---: |
| Current-row updates | 5.00 / 5.00 / 1.00 | 5.10 / 5.09 / 1.00 | 5.11 / 5.11 / 1.00 |
| Current-row locks | 5.00 / 5.00 / 5.00 | 5.10 / 5.09 / 5.06 | 5.11 / 5.11 / 5.13 |
| Execution locks and, separately, execution updates | 5.00 / 5.00 / 5.00 | 5.10 / 5.09 / 5.06 | 5.11 / 5.11 / 5.13 |
| Shard range fences and, separately, history node inserts | 6.01 / 6.01 / 6.01 | 6.10 / 6.09 / 6.06 | 6.11 / 6.11 / 6.13 |
| Transfer task inserts | 3.01 / 3.01 / 3.01 | 3.10 / 3.09 / 3.06 | 3.11 / 3.11 / 3.13 |
| Timer task inserts | 5.01 / 5.01 / 5.01 | 5.10 / 5.09 / 5.06 | 5.11 / 5.11 / 5.13 |
| Transaction starts and, separately, commits | 7.16 / 7.12 / 7.05 | 8.67 / 8.33 / 8.38 | 8.60 / 8.17 / 8.17 |
| Prepared statement executions | 60.42 / 60.59 / 56.31 | 65.17 / 64.04 / 60.02 | 65.01 / 64.23 / 60.22 |

The echo candidate removed 4.00 to 4.13 writes per workflow relative to its own locked rows. Prepared executions fell 7.1%, 6.3% and 6.2% versus frozen Rust at c1, c16 and c64. All arms again reported zero InnoDB row-lock waits, zero row-lock milliseconds and zero rollbacks. Starts equaled commits. Current-row and execution-row lock counts matched within every cell, and the task and history row counts followed the same mutation traffic.

## Echo performance

The unprofiled three-arm echo job on AMD EPYC 9V74 reached the 90-minute limit after the last measurement and before writing the aggregate report or exit marker. The uploaded artifact contains all 45 result files, resource samples and cgroup deltas. All 45 driver commands and all 45 resource collectors exited zero, and the 45,000 measured workflows completed with zero failures. The arm identity files showed the correct images and the binary hashes matched the activities comparison. All three-arm experiments used MySQL image `sha256:7dcddc01f13bab2f15cde676d44d01f61fc9f99fe7785e86196dfc07d358ae2b` with a 1.5 CPU quota. Rows report Go / frozen Rust / candidate medians reconstructed from the individual cells. [Echo benchmark](https://github.com/auenkr/cadence-rust/actions/runs/48232031554)

| Concurrency | Workflows/s | p95 ms | p99 ms | History CPU-s/1,000 | MySQL CPU-s/1,000 | Cluster + DB CPU-s/1,000 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 15.902 / 20.881 / 21.668 | 188 / 134 / 143 | 365 / 310 / 227 | 16.803 / 6.478 / 6.545 | 19.290 / 11.267 / 11.214 | 46.277 / 22.775 / 22.909 |
| 16 | 30.235 / 65.518 / 55.977 | 1,000 / 486 / 618 | 1,403 / 787 / 1,307 | 16.711 / 9.250 / 10.015 | 22.869 / 16.866 / 15.537 | 48.385 / 32.148 / 30.883 |
| 64 | 21.633 / 53.425 / 44.965 | 5,446 / 2,127 / 2,948 | 6,595 / 2,466 / 4,237 | 31.584 / 10.276 / 11.018 | 26.737 / 16.244 / 16.041 | 67.343 / 32.359 / 32.422 |

| Concurrency | Paired throughput change, median [min, max] | Paired p95 change | Paired p99 change | Paired History CPU/1,000 change | Paired MySQL CPU/1,000 change |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | +4.03% [−22.54%, +16.83%] | +0.20% | −27.62% | +0.88% | −1.49% |
| 16 | −5.77% [−51.90%, +26.39%] | +23.38% | +36.85% | −2.96% | −3.47% |
| 64 | −20.02% [−38.32%, +18.68%] | +71.40% | +80.18% | +3.49% | −0.29% |

All throughput ranges crossed zero. Echo p99 worsened in five of five pairs at c16, by 18.3% to 249.0%, and four of five pairs at c64. The candidate beat Go median throughput across all sampled points. The frozen Rust comparison exposed a tail-latency regression in this echo sample alongside the throughput benefit in the separately measured activity workload. The candidate stays on its branch pending replication of the workload-dependent result. A follow-up echo run can use 600 measured workflows per cell, 100 warmup, c16/64 and five rotated repetitions including a same-binary A/A arm to quantify variance while allowing time for cleanup within the 90-minute limit.
