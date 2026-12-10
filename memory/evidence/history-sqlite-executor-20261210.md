# History SQLite mutable-state read executor experiment

Worktree base is origin/master `6953aabcc37219bb776c3fd33bbffe830d2301cf`. The existing History profiling reported around 108 Linux context switches and 9.5 Tokio worker-core transfers per successful echo at SDK concurrency 128. The SQLite recorder reported 22.57–22.72 History autocommit closures and 7.01–7.11 explicit transactions per success. A single closure can execute several SQL statements. The scheduler trace below counts closure call sites and separately measures actual Tokio transfers and context switches. [Prior contention evidence](sqlite-contention-20261210.md) · [Prior scheduler evidence](https://github.com/auenkr/cadence-rust/blob/f9d42e120/memory/evidence/history-scheduler-handoff-20261210.md)

## Prototype and invariants

Only History's SQLite execution store enables the worker. Its mutable-state load sends one owned closure to a dedicated thread. The existing load reads the five maps, buffered events, requested signals and execution row, with a subsequent shard-range check when the state carries a checksum. Each original autocommit still acquires and releases the same mutex. The whole logical load has the same statement order and checksum/error behavior. It can still interleave with writers between statements. The patch introduces no read transaction, extra connection, SQL edits, or pragma changes. Other backends keep the existing path. Mixed SQLite validation therefore exercises the executor; a Go-peer gate on MySQL would exercise only its fallback.

A single admission permit covers queued and running work. A task cancelled while waiting for admission drops its closure. An admitted task checks whether its receiver still exists before starting. A read already in progress can finish with owned data and the original pool handle. The worker owns no executor reference through its job, so dropping the last executor closes admission to new jobs, disconnects the channel and joins the worker. SQLite errors still pass through the original adapter. A panic goes back to the async task so the worker is reusable. The new permit can serialize concurrent loads at a different stage than the original connection mutex and can add head-of-line delay. This is a measured tradeoff of the prototype.

A similar change to write closures needs an ownership design above persistence. The History execution context appends events, persists the execution mutation and completes the mutable-state transition. The write side also holds a shard task-write guard while allocating task IDs and advancing the read watermark. The commit result drives transfer and timer notification, shard closure on ownership loss, range renewal on an unknown write outcome, and finalization of the cached transaction. A durable background transaction can still finish when its async caller is cancelled. In that case dropping the caller early can discard commit-dependent state or release the write guard. Joining the SQL call in the persistence future's destructor alone cannot execute the caller's acknowledgement logic. This prototype confines the added cancellation point to a read. [History write and acknowledgement](../../rust/crates/cadence-history/src/wiring/assembly/engine_cache.rs#L665) · [SQLite busy and transaction behavior](../../rust/crates/cadence-persistence/src/history_sql_sqlite.rs#L104)

A write executor would also change when `ensure_min_timeout` can observe an expired deadline. An inline SQLite call already executing can finish in the same task poll. A separately scheduled future can return a timeout while the worker is still in `BEGIN IMMEDIATE`, running statements, or syncing COMMIT. The shard currently treats that timeout as an unknown outcome. `WriteCancelGuard` emits an ambiguous queue notification on drop, but it does not hold the shard gate until the job resolves or run the normal committed-watermark, history notification and cache completion path. Cancellation before admission, after admission, and after durable commit therefore need distinct ownership. A single-store closure may preserve SQL statement order and still change when a retry, shard reader or ownership renewal can observe that write. [Write deadline](../../rust/crates/cadence-history/src/min_timeout.rs#L62) · [Cancellation guard](../../rust/crates/cadence-history/src/wiring/assembly/engine_cache.rs#L180) · [Commit-time queue read level](../../rust/crates/cadence-history/src/queuev2/queue_base.rs#L306)

## Selected path in the archived on-CPU samples

The previous durable echo profile ran on two CPUs at concurrency 128, with 6,000 successes in each arm. I verified the archive SHA-256 `0b3426f0fde677a93663b9e3eda52d89964b972bd25b369ad86727175d909ae5` and reduced each folded file using named SQL call paths and the prior kernel/Tokio scheduler criteria. History cost 6.664 and 6.332 CPU-ms per success. [Hosted profile](https://github.com/auenkr/cadence-rust/actions/runs/48509178537/artifacts/16391581977) · [Reduction](../../evals/benchmark/history-scheduler/folded.py) · [Exact weights](history-sqlite-executor-20261210/prior-folded-attribution.json)

| Named SQL path | Share of History samples, control / adapter | Share of History samples in scheduler frames, control / adapter | Attributed scheduler CPU-ms per success, control / adapter |
| --- | ---: | ---: | ---: |
| Mutable-state load | 5.08% / 2.63% | 0.64% / 0.51% | 0.042 / 0.032 |
| Execution create/update | 17.54% / 16.46% | 1.25% / 1.31% | 0.084 / 0.083 |
| History append | 9.65% / 9.20% | 2.04% / 2.11% | 0.136 / 0.134 |

Only 0.30–0.38% of stack CPU was directly attributed to scheduler frames under mutable-state-load symbols. These shares describe visible ancestry. Work scheduled on the replacement thread may carry no initiating SQL frame, and inlining can hide some symbols. The exact handoff counts provide the independent estimate of how many Tokio transfers the executor removes. The earlier WAL study measured 4.85 ms of History workflow WAL sync wall time per completion in each probed cell. The executor leaves that serialized durability work intact. [WAL measurements](sqlite-contention-20261210.md)

## Hosted runs

| Experiment | Head | Run | Conclusion |
| --- | --- | --- | --- |
| Baseline SQL-site counts and Tokio/Linux handoffs, alternating byte-identical arms | `789c94381721c928dc07a853b519d8da04cf7e8f` | [48566440511](https://github.com/auenkr/cadence-rust/actions/runs/48566440511) | Success |
| Unprofiled durable echo and ten-activity workload, exact control binaries for all peers | `d9c2d058bcab7890dc2a8ac4245290db5f22138e` | [48567706330](https://github.com/auenkr/cadence-rust/actions/runs/48567706330) | Echo passed. Job time limit during third activity pair |
| Initial unprofiled comparison before limiting the candidate image to History | `f485c6075e65bb714ff210320bf16fbd162e8593` | [48567274250](https://github.com/auenkr/cadence-rust/actions/runs/48567274250) | Cancelled before measurement |
| Shorter unprofiled fallback, same exact control and candidate Rust tree | `a942893fecbea042cdbf96c11d1af6537d19c6b1` | [48585003235](https://github.com/auenkr/cadence-rust/actions/runs/48585003235) | Cancelled after recovering completed full-size pairs |
| Same-binary direct vs. executor SQL call-site counts, Tokio handoffs, and Linux context switches | `e783a1a4fcd6c3c175083249408465b8db247bbd` | [48567511513](https://github.com/auenkr/cadence-rust/actions/runs/48567511513) | Success |
| Fresh target Clippy, then workspace tests | `f485c6075e65bb714ff210320bf16fbd162e8593` | [48567274329](https://github.com/auenkr/cadence-rust/actions/runs/48567274329) | Success |
| Focused queued/running read cancellation test on the archived candidate | `e4d48df4018c7e76541d50ef0d3c756f37bcade6` | [48586246332](https://github.com/auenkr/cadence-rust/actions/runs/48586246332) | Success |
| Same-file all-Rust SQLite SIGKILL recovery | `f485c6075e65bb714ff210320bf16fbd162e8593` | [48567274037](https://github.com/auenkr/cadence-rust/actions/runs/48567274037) | Success |
| Existing v0.5.0 SQLite files reopen | `f485c6075e65bb714ff210320bf16fbd162e8593` | [48567274268](https://github.com/auenkr/cadence-rust/actions/runs/48567274268) | Success |
| Rust History SIGKILL with original Go peers and original Go SDK | `f485c6075e65bb714ff210320bf16fbd162e8593` | [48567274034](https://github.com/auenkr/cadence-rust/actions/runs/48567274034) | Success |

The all-Rust SIGKILL gate killed all four Rust processes, preserved the nonempty workflow WAL, reopened the same device/inode pairs, and processed the SDK signal in run `17d2d123-0486-43cd-bd37-9b9c594add2c`. Its archive verified against SHA-256 `ba6dd68c695e6ccb44289565bab3dbad977f22e3a6728e1957b9cde021964d3b`. [Hosted archive](https://github.com/auenkr/cadence-rust/actions/runs/48567274037/artifacts/16415812706) · [Retained proof](history-sqlite-executor-20261210/sigkill/)

The mixed gate killed the sole Rust History while original Go Frontend, Matching and Worker stayed in their original process. The replacement History reopened the same SQLite files and processed the persisted signal in SDK run `127b545a-c1dc-4fa0-a17f-2f28816f9a1e`. The live History executable before and after restart matched the all-Rust gate build SHA-256 `9f67c3c7e9d315382cc0b1b5e2bf80740bf489681560b91580753824f2726ae2`. The archive verified against SHA-256 `df3c97b9862f6ad00a1392f294e7812364dc5476c15e75b103d96396a4f79189`. [Hosted archive](https://github.com/auenkr/cadence-rust/actions/runs/48567274034/artifacts/16417700280) · [Retained proof](history-sqlite-executor-20261210/mixed/)

The v0.5.0 gate reopened the workflow and visibility files from the pinned v0.5.0 image with matching inode numbers and completed a further decision on the original SDK run `5d003639-50af-435b-99e2-19528259a065`. History matched the same debug build SHA-256. The archive verified against SHA-256 `67066cd0771fed5d5668896e8efb85c0ac05004317f3c1ad2d0e2ee159bdfbbe`. [Hosted archive](https://github.com/auenkr/cadence-rust/actions/runs/48567274268/artifacts/16415004788) · [Retained proof](history-sqlite-executor-20261210/upgrade/)

Workspace formatting passed. Clippy used the fresh runner target with the cache step skipped and completed before workspace tests. The 59 suites reported 4,093 passed, zero failed and 45 ignored. The archived Clippy and test exit statuses were both zero, and the logs matched SHA-256 `0996ef1948d9cfb76d19546ded3711739e8388738bd8e0f9e0e30533e0786ae2`. [Hosted logs](https://github.com/auenkr/cadence-rust/actions/runs/48567274329/artifacts/16416777707) · [Retained test and step order](history-sqlite-executor-20261210/workspace/)

## Baseline call-site counts

The AMD EPYC 9V45 diagnostic runner completed 19,200 SDK echoes across eight cells, zero failed. Both arms used the same History SHA-256 `85addcd872703c860a6ac61701189c78eeee9a8ef07b9df299f530ba530c56f0`. The probe-on arm enabled the SQL-site counter and Tokio offered/reclaimed counters. A cgroup software-PMU observer ran in both arms. The archive matched SHA-256 `48b963411644cff9b2914f82c4cb9c994531717c8230484a0f6f3e1346be0651`. [Hosted archive](https://github.com/auenkr/cadence-rust/actions/runs/48566440511/artifacts/16422040657) · [Retained counts, CPU, resource and identity data](history-sqlite-executor-20261210/baseline/)

| SQL backend call site | Calls per success at concurrency 1 | Calls per success at concurrency 128 |
| --- | ---: | ---: |
| Mutable-state map query, five calls per load | 6.98–7.01 | 8.85–9.31 |
| Mutable-state buffered events, requested signals and execution row, combined | 4.19–4.21 | 5.31–5.59 |
| Existing-branch history append | 5.00 | 5.13–5.15 |
| Workflow execution update transaction | 5.00 | 5.13–5.15 |
| New-branch history append transaction | 1.00 | 0.99–1.00 |
| Workflow execution create transaction | 1.00 | 1.00–1.04 |
| Visibility start and close calls, combined | 2.00 | 2.00–2.05 |
| All instrumented History SQL closures | 25.18–25.24 | 28.42–29.29 |

The mutable-state calls correspond to 1.40 loads per success at concurrency 1 and 1.77–1.86 at concurrency 128. These loads account for about half of the measured SQLite closures at concurrency 128. Individual SQLite queries within the workflow write transactions add statements but do not initiate separate Tokio blocking calls. The instrumented arms saw 8.42 Tokio worker-core transfers per success at concurrency 1 and 10.34–10.50 at concurrency 128. The cgroup counted 100.61–101.02 Linux context switches per success at concurrency 1 and 112.27–113.28 at concurrency 128 across both arms. At concurrency 128, enabling the recorder changed full rate by −0.97% and −3.14% relative to the adjacent byte-identical arm. Each rate normalizes the interval used by its own collector. [Baseline SQL source](https://github.com/auenkr/cadence-rust/blob/789c94381721c928dc07a853b519d8da04cf7e8f/rust/crates/cadence-persistence/src/sql_workflow_store.rs#L726)

## Same-binary executor handoff measurement

The direct and executor arms ran on one AMD EPYC 9V74 runner using the same instrumented History binary SHA-256 `764f5dde9c304d0fe8706b23694b5580a7584808dc2e75d72b616dcd8b18b697` and stock FULL WAL. Both arms recorded scheduler events and closure locations. All 20,000 echoes completed with zero SDK errors. The archive matched SHA-256 `24eae35c6acdeafc277fbda2bdb7ed94583b099bbac2b3366a3cf2de12cbe3ea`. [Hosted archive](https://github.com/auenkr/cadence-rust/actions/runs/48567511513/artifacts/16421801709) · [Retained summary and context-switch counters](history-sqlite-executor-20261210/diagnostic/)

| Pair and arm | Core offers/success | Core transfers/success | Linux switches/success | History CPU-ms/success | Stack CPU-ms/success | Full / middle wf/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 direct | 14.78 | 10.05 | 121.78 | 7.345 | 12.957 | 59.75 / 54.42 |
| 1 executor | 12.95 | 8.59 | 126.95 | 8.147 | 13.991 | 57.35 / 60.65 |
| 2 executor | 12.78 | 8.52 | 117.99 | 7.328 | 13.124 | 58.28 / 54.45 |
| 2 direct | 15.08 | 10.29 | 126.49 | 7.774 | 13.359 | 62.68 / 60.66 |

The executor removed 1.46 and 1.77 Tokio worker-core transfers per successful echo, or 14.5% and 17.2%. Linux context switches increased 4.2% in pair 1 and decreased 6.7% in pair 2. History CPU per success moved +10.9% and −5.7%. The same 8 read phases still ran for each mutable-state load, and the direct and executor arms recorded 1.62–1.64 and 1.65–1.73 loads per success, respectively. The change in Tokio transfers is smaller than the 13–14 selected SQL closures per echo in these cells. Some baseline calls run outside a Tokio worker core, and the remaining calls can reclaim their offered core. The new handoff also wakes a dedicated thread and wakes the awaiting task on completion. These measurements establish fewer Tokio transfers under the probe, while the uninstrumented comparison measures the resulting throughput and tail behavior.

For the unprofiled comparison dispatch `frontend-matching-benchmark.yml` with the candidate ref, `service=history`, `database=sqlite-compare`, `rust_services=all`, `mysql_args=none`, `shape=echo`, `requests=6000`, `warmup=200`, `concurrency=128`, `repetitions=4`, `trace_decision=sqlite-executor-ab`, `profile=0`, and `fresh_build=true`. The control input is `7145ea38b799f15e95ba13acb9a31379068cedd0+run:48541881023`. Its Rust, Go, and Go-overlay objects match the base. Use the same SHA without the run suffix to rebuild after retention expires. The control image supplies Frontend, Matching and Worker in both arms. Each live service binary is checked by role. The same runner and binaries then do three alternating pairs of ten-activity workflows at 15 starts/s, 1,500 requests and 80 warmups per arm.

For the baseline trace dispatch the same benchmark with `control_ref=6953aabcc37219bb776c3fd33bbffe830d2301cf`, `trace_decision=history-scheduler`, `requests=2400`, `warmup=150`, `concurrency=1,128`, and `repetitions=2`. The trace is enabled for candidate History only. For direct vs. executor handoff diagnostics use `trace_decision=sqlite-executor-probe` and a control ref with the exact candidate Rust tree. That mode enables counters in both arms of one diagnostic binary and toggles only the executor. The reducer reports SQL call counts over complete one-second snapshots and uses successes from that same interval. Linux software PMU measurement uses SDK start and end markers.

For the qualification runs dispatch `rust-ci.yml` with `clean_target=true` and no package filter. Dispatch `sqlite-e2e.yml` separately with `sqlite_sigkill_restart=true`, `sqlite_v050_upgrade=true`, and both `mixed_go_peers=true` and `sqlite_sigkill_restart=true`. The mixed SQLite step compares the Go process identity across restart and records `/proc/<pid>/exe` SHA-256 for both History processes. All Cargo commands and live SDK runs execute on GitHub Actions `ubuntu-latest`.

The shorter retry uses the same unprofiled dispatch with `requests=2800` and `repetitions=3`. The activity phase uses 700 requests per arm, three alternating pairs, 80 warmups, and the same 15 starts/s. The full-size run remains separate with 1,500 activity requests per arm.

## Unprofiled durable workloads

The AMD EPYC 7763 runner used two CPUs for the Cadence services, separate CPUs for the SDK and sampler, SQLite on ext4 with FULL WAL sync, and fresh database files per cell. All four 6,000-request echo pairs and two 1,500-request ten-activity pairs passed the workload and runtime checks. The 48,000 measured echoes and 6,000 measured ten-activity workflows had zero SDK errors. The 89-minute job limit stopped the third activity pair before its control arm produced a result. The archived activities data was reduced with the harness's existing `sql_backend_pair.write_summary` using the two completed pairs. The partial third pair is excluded. The shorter fallback was cancelled once sufficient planned-load pairs were recovered. [Hosted archive](https://github.com/auenkr/cadence-rust/actions/runs/48567706330/artifacts/16425181276) · [Retained benchmark results and per-cell binary hashes](history-sqlite-executor-20261210/unprofiled/)

The archive matched SHA-256 `ec9e7bd73babd6f88d23c7057e837ced4b6cc2198d8f11457862742ac8cbd323`. The candidate History SHA-256 was `b81ea714fdac732aefd0555901b138afdde02584fcaf7edc7c4ccc4cd0759612` and the control History SHA-256 was `a59248a81692d4b3a1d8b9619e9e6d40eacfc99ec05b7fc3c80ae40e9584d962`. Each completed cell verified that Frontend and Matching used `bb3d040a9bcfa092c55f60629b8f8002f441fd91cdde85ae0698c4863b0562aa` and Worker used `f36250ef188ca6b120417406befea0dfefed38a7086cafafaa8379c466c3a11a`. Both workloads used Go SDK driver SHA-256 `82c24d811f95644ca5680f2c615ef6058f505449da447d3ba8c666102b237277`.

### Echo

| Pair and arm | Full wf/s | Middle wf/s | History CPU-ms/success | Stack CPU-ms/success | p95 ms | p99 ms | Peak stack MiB | History peak RSS MiB | SDK successes / errors |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 control | 111.72 | 110.75 | 7.92 | 14.75 | 1866.31 | 1969.70 | 355.88 | 175.00 | 6000 / 0 |
| 1 candidate | 112.29 | 110.74 | 8.01 | 14.93 | 1996.86 | 2116.61 | 354.60 | 175.51 | 6000 / 0 |
| 2 candidate | 114.21 | 112.76 | 7.85 | 14.63 | 1754.58 | 1825.80 | 356.38 | 177.52 | 6000 / 0 |
| 2 control | 111.01 | 108.18 | 8.09 | 15.14 | 1718.76 | 1783.21 | 358.45 | 178.25 | 6000 / 0 |
| 3 control | 114.06 | 113.29 | 7.89 | 14.72 | 1886.44 | 1947.41 | 359.07 | 179.48 | 6000 / 0 |
| 3 candidate | 114.62 | 112.29 | 7.80 | 14.54 | 1917.98 | 2292.76 | 356.96 | 174.54 | 6000 / 0 |
| 4 candidate | 113.84 | 113.85 | 7.89 | 14.69 | 1826.20 | 1916.22 | 355.16 | 176.42 | 6000 / 0 |
| 4 control | 113.75 | 112.28 | 7.89 | 14.64 | 1936.92 | 2109.62 | 358.05 | 177.75 | 6000 / 0 |

### Ten activities at 15 offered starts/s

| Pair and arm | Full wf/s | Middle wf/s | History CPU-ms/success | Stack CPU-ms/success | p95 ms | p99 ms | Peak stack MiB | History peak RSS MiB | SDK successes / errors |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 control | 14.94 | 15.03 | 30.70 | 63.46 | 469.44 | 506.97 | 313.46 | 144.21 | 1500 / 0 |
| 1 candidate | 14.96 | 15.06 | 31.76 | 65.69 | 477.91 | 525.91 | 316.04 | 147.59 | 1500 / 0 |
| 2 candidate | 14.95 | 15.02 | 33.64 | 69.79 | 458.89 | 502.17 | 321.84 | 147.68 | 1500 / 0 |
| 2 control | 14.94 | 14.96 | 33.91 | 70.28 | 461.42 | 503.18 | 314.61 | 145.52 | 1500 / 0 |

Across the four echo pairs, the median change was +0.50% full throughput, +0.70% middle throughput, −0.64% History CPU and −0.46% stack CPU per success. Echo p95 rose 1.88% and p99 rose 4.92% at the paired median. At the fixed offered activity rate, the median changes were +0.07% full throughput, +0.26% middle throughput, +1.33% History CPU and +1.40% stack CPU per success, +0.63% p95 and +1.77% p99. The activity cases used 1.56% more stack peak memory and 1.92% more History peak RSS at the paired median.

The asynchronous handoff reliably removed Tokio core transfers under instrumentation. The unprofiled sample showed little change in throughput and no consistent CPU or tail improvement across the two workloads. The added thread, admission queue, cancellation point and shutdown join do not justify retaining the performance patch. The tested implementation is archived at `f485c6075e65bb714ff210320bf16fbd162e8593`. The branch tip restores the original Rust tree.

The archived cancellation test confirmed that aborting an in-flight read retains admission until the worker finishes, dropping a waiting read leaves it unexecuted, and the worker accepts a later read. Fresh persistence Clippy and tests passed at `e4d48df4018c7e76541d50ef0d3c756f37bcade6`. The initial test-only CI dispatch [48585387372](https://github.com/auenkr/cadence-rust/actions/runs/48585387372) flagged one rustfmt layout difference, corrected in that passing head. The downloaded archive matched SHA-256 `1b3048b54c00196b3463bfc17841212e5eb077af1018120387d6f0181109c596`. [Hosted logs](https://github.com/auenkr/cadence-rust/actions/runs/48586246332/artifacts/16424167259) · [Retained result](history-sqlite-executor-20261210/workspace/cancellation-test.txt)
