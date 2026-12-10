# Serialized History SQLite adapter

The control is `f60a9e220`. The previous hosted capacity run measured 184.85 and 185.75 workflows/s on two logical CPUs with disk-backed SQLite. In those windows History consumed 5.01 and 5.03 CPU-seconds per 1,000 completions, or about 55% of stack CPU. The current experiment compares two Rust builds with the same SQLite setup and SDK workload. [Prior capacity evidence](low-end-sqlite-capacity-20261210.md)

History's execution store acquires the shard range fence inside the SQLite pool's `BEGIN IMMEDIATE` transaction. The connection mutex remains held through statement execution and commit. On every statement the original adapter allocated the intermediate strings for three SQL replacements, built a vector of owned bind values, and copied each blob and string into that vector before SQLite copied it. The stock rusqlite 0.41.1 statement cache holds 16 entries per connection.

The candidate borrows unchanged SQL and text/blob binds and sets the per-connection prepared statement cache to 64 entries. The shared SQL dialect, bind storage classes, DATETIME format, connection mutex, transaction, and fencing code retain their original semantics. SQLite still owns the bound data while statements execute. The adapter regression test exercises embedded NULs, empty BLOB and TEXT values, and rebinding against a cached statement. [Candidate source](../../rust/crates/cadence-persistence/src/history_sql_sqlite.rs)

| Lane | Head | Hosted run |
| --- | --- | --- |
| Four alternating SDK echo pairs | `e38ad09f31e7cc97c7c1039fb06c9ffc4339bf6d` | [48509172656](https://github.com/auenkr/cadence-rust/actions/runs/48509172656) |
| History CPU profiles | `e38ad09f31e7cc97c7c1039fb06c9ffc4339bf6d` | [48509178537](https://github.com/auenkr/cadence-rust/actions/runs/48509178537) |
| Two alternating SDK activity-heavy pairs | `e38ad09f31e7cc97c7c1039fb06c9ffc4339bf6d` | [48509184469](https://github.com/auenkr/cadence-rust/actions/runs/48509184469) |
| Fresh workspace Clippy and tests | `22f7f8f2925ec272f42bf947fab728d1d8f7b548` | [48486348496](https://github.com/auenkr/cadence-rust/actions/runs/48486348496) |
| SDK SIGKILL and same-file restart | `22f7f8f2925ec272f42bf947fab728d1d8f7b548` | [48486352703](https://github.com/auenkr/cadence-rust/actions/runs/48486352703) |
| Reopen SQLite files written by v0.5.0 | `22f7f8f2925ec272f42bf947fab728d1d8f7b548` | [48486356857](https://github.com/auenkr/cadence-rust/actions/runs/48486356857) |

All lanes use the same candidate Rust tree. Dispatch `frontend-matching-benchmark.yml` with `database=sqlite-compare`, `control_ref=f60a9e220`, `rust_services=all`, `trace_decision=low-end-sql`, `mysql_args=none`, `shape=echo`, `repetitions=4`, `concurrency=128`, `requests=6000`, `warmup=200`, and `fresh_build=true`. The diagnostic uses `profile=history` and one pair. The capacity run uses the ordinary optimized build. For the activity-heavy lane, override `shape=activities`, `repetitions=2`, `requests=1500`, `warmup=80`, and `target_rate=15`. Each workflow schedules five sequential and five parallel activities. All lanes use the default 1,024-byte payload and no sticky execution.

The first echo preflight rejected its control cell because the imported SQLite Compose template fixed all image tags to the candidate. The corrected template resolves each tag from the arm's environment. Docker Compose configuration resolution confirmed that all four services select the requested tag for both arms. The corrected runs build fresh candidate binaries and reuse the previously compiled control with an exact source SHA check. Echo and activities use `control_ref=f60a9e220+run:48486433728`; the profiling build uses `control_ref=f60a9e220+run:48486604207`. The original profile and activity runs were superseded before measurement. [Rejected echo preflight and control build](https://github.com/auenkr/cadence-rust/actions/runs/48486433728) · [Completed profiling control build](https://github.com/auenkr/cadence-rust/actions/runs/48486604207)

The next preflight completed 20 SDK echo workflows per arm with zero errors, verified both image and binary identities, and recorded the ext4-backed SQLite setup on `/dev/nvme0n1p1`. Report generation exposed the two missing fields on the newer branch base. The candidate benchmark tooling now includes the historical SDK process CPU and concurrent stack memory samplers. Its reporter consumed both captured smoke cells when the two fields were supplied with placeholders for that schema check. The smoke download matched SHA-256 `cc1ae8ce45f9e45c67c5047dd28a025c3388fa37bee63d521f4255f584592016`. [Second preflight](https://github.com/auenkr/cadence-rust/actions/runs/48500730417) · [Smoke artifact](https://github.com/auenkr/cadence-rust/actions/runs/48500730417/artifacts/16384008644)

## Two-CPU echo capacity

The four alternating pairs completed 48,000 measured workflows with zero errors. Each cell used a fresh SQLite database on ext4, 6,000 measured workflows, 200 warmup workflows, closed-loop concurrency 128, and the same SDK driver. All four Rust services shared logical CPUs 0 and 1 and 896 MiB of caps with swap disabled. The runner used an AMD EPYC 7763 and the SDK and sampler used CPUs 2 and 3. The harness verified WAL on both SQLite files and the bundled full-sync default on the executables. [Hosted run](https://github.com/auenkr/cadence-rust/actions/runs/48509172656) · [Exact results](low-end-sqlite-adapter-20261210/echo/sql-backend-summary.json)

| Pair | Arm | Full / middle wf/s | p95 / p99 ms | Stack / History CPU s per 1,000 | Peak MiB |
| --- | --- | ---: | ---: | ---: | ---: |
| 1 | Control | 106.92 / 106.11 | 1,899 / 2,006 | 15.01 / 8.28 | 354.95 |
| 1 | Candidate | 116.28 / 116.30 | 1,730 / 2,009 | 14.01 / 7.54 | 358.67 |
| 2 | Candidate | 117.10 / 115.11 | 1,612 / 1,677 | 14.00 / 7.50 | 356.46 |
| 2 | Control | 110.85 / 109.52 | 1,747 / 1,828 | 14.65 / 8.08 | 357.10 |
| 3 | Control | 111.44 / 109.41 | 1,843 / 1,924 | 14.67 / 8.12 | 354.25 |
| 3 | Candidate | 115.31 / 115.44 | 1,695 / 1,788 | 14.06 / 7.55 | 360.59 |
| 4 | Candidate | 116.02 / 114.95 | 1,548 / 1,636 | 14.18 / 7.62 | 356.28 |
| 4 | Control | 107.43 / 106.45 | 1,853 / 1,972 | 15.09 / 8.34 | 354.56 |

The median paired gains were 6.82% on the full measurement window and 6.75% on the middle half. The full-window gain ranged from 3.47% to 8.76%. Stack CPU per 1,000 dropped by a median 5.23% and History CPU by 7.93%, with reductions in every pair. The median p95 and p99 changes were −8.47% and −7.65%. One p99 rose by 0.13%. Peak sampled stack memory moved between −0.18% and +1.79% with a median increase of 0.77%. The earlier ~185 wf/s measurement used an Intel runner. The improvement here is relative to the same AMD runner's control.

The downloaded 4,106,043-byte archive matched SHA-256 `0cd18b39e32f6bdd33db7f728349e09bff16b0ce6557587de9b3a9709cc3e352`. The optimized candidate and control hashes match their activity-heavy binaries. [Raw artifact](https://github.com/auenkr/cadence-rust/actions/runs/48509172656/artifacts/16393601127) · [Candidate hashes](low-end-sqlite-adapter-20261210/echo/rust-binary.sha256) · [Control hashes](low-end-sqlite-adapter-20261210/echo/control-binary.sha256)

## Activity-heavy workload

Both alternating pairs passed with 1,500 successes per cell and zero errors. The stack used logical CPUs 0 and 1 of an Intel Xeon 6975P-C and disk-backed ext4 SQLite. At a 15 starts/s cap, the middle half sustained 14.93–15.01 completions/s. Candidate History CPU per 1,000 workflows fell 8.41% and 2.38% in the two pairs. Stack CPU fell 6.39% and 0.88%. The p95 changes were +0.24% and −0.66%. Peak sampled stack memory rose 2.4–2.6 MiB. [Hosted run](https://github.com/auenkr/cadence-rust/actions/runs/48509184469) · [Exact results](low-end-sqlite-adapter-20261210/activity/sql-backend-summary.json)

| Pair | Arm | Full / middle wf/s | p95 / p99 ms | Stack / History CPU s per 1,000 | Peak MiB |
| --- | --- | ---: | ---: | ---: | ---: |
| 1 | Control | 14.959 / 14.928 | 451.9 / 488.7 | 43.36 / 21.68 | 316.74 |
| 1 | Candidate | 14.977 / 15.001 | 453.0 / 489.7 | 40.59 / 19.86 | 319.37 |
| 2 | Candidate | 14.964 / 15.013 | 450.6 / 483.7 | 41.09 / 20.18 | 317.96 |
| 2 | Control | 14.950 / 15.000 | 453.6 / 489.1 | 41.45 / 20.67 | 315.58 |

The downloaded 971,123-byte artifact matched SHA-256 `974f3d848d89ad0de440fc151f8a740ba67f10962080de19a6751ea9b11bc6e7`. All three optimized control service hashes and the SDK driver hash match the earlier capacity run. [Activity artifact](https://github.com/auenkr/cadence-rust/actions/runs/48509184469/artifacts/16390398337) · [Control hashes](low-end-sqlite-adapter-20261210/activity/control-binary.sha256) · [Candidate hashes](low-end-sqlite-adapter-20261210/activity/rust-binary.sha256)

## History CPU profile

The separate instrumented echo pair succeeded at c128 with 6,000 workflows per arm and zero errors. Both History executables had frame pointers enabled and were sampled at 199 Hz. Perf captured 8,427 control and 8,367 candidate samples. Inclusive folded weight for SQLite preparation and parsing fell from 5.22% to 1.91%. The serialized adapter's `SqliteTx::execute` fell from 14.54% to 12.44%, while SQLite's execution engine remained a larger share of History CPU. Measurement counted any stack containing one of `sqlite3LockAndPrepare`, `sqlite3RunParser`, `sqlite3Prepare`, or `sqlite3_prepare_v2/v3` once. The three adapter changes were tested together. [Hosted profile](https://github.com/auenkr/cadence-rust/actions/runs/48509178537) · [Exact frame weights and match patterns](low-end-sqlite-adapter-20261210/profile/history-weight.json)

The profiled pair measured 6.664 versus 6.332 History CPU-seconds per 1,000 successful workflows. CPU profiling covers running code and gives no wall time attribution for SQLite lock or I/O waits. The downloaded 3,611,657-byte archive matched SHA-256 `0b3426f0fde677a93663b9e3eda52d89964b972bd25b369ad86727175d909ae5`. [Folded profiles and runtime evidence](https://github.com/auenkr/cadence-rust/actions/runs/48509178537/artifacts/16391581977) · [Profiled control hashes](low-end-sqlite-adapter-20261210/profile/control-binary.sha256) · [Profiled candidate hashes](low-end-sqlite-adapter-20261210/profile/rust-binary.sha256)

## Fresh workspace validation

`rust-ci.yml` succeeded on `22f7f8f2925ec272f42bf947fab728d1d8f7b548` with `clean_target=true` and the workspace selected. The runner set an uncached target under `$RUNNER_TEMP`, ran workspace Clippy with `-D warnings`, and then ran workspace tests. The test step reported 4,093 passes, zero failures and 45 ignored tests, including a pass for the new parameter-rebinding test. [Run](https://github.com/auenkr/cadence-rust/actions/runs/48486348496) · [Hosted step conclusions](low-end-sqlite-adapter-20261210/workspace-ci.json)

## SDK recovery

Both hosted SQLite gates succeeded at `22f7f8f2925ec272f42bf947fab728d1d8f7b548`. They used identical candidate binaries. The fresh debug History SHA-256 was `5d54b7605247faa8dd27bd5c48cba373db6e89b18f6c72b093cd1629d43d2dcd`. Each recovered the original workflow and run ID, confirmed a new `DecisionTaskCompleted`, processed the value 3 in the SDK worker, and completed an SDK echo after recovery. [SIGKILL binary hashes](low-end-sqlite-adapter-20261210/sigkill/rust-binaries.sha256) · [Upgrade binary hashes](low-end-sqlite-adapter-20261210/upgrade/baseline-binaries.sha256)

- In the SIGKILL gate, the SDK worker stopped before the signal was acknowledged and recorded in History. The gate sent SIGKILL to all four Rust processes, confirmed their exit and the presence of a nonempty workflow WAL, and restarted on the same workflow and visibility device/inode pairs. The downloaded artifact matched SHA-256 `ea4bb8658400262f7aa69a500dd51edafec299b407537887c0a3c4871fb99bfc`. [Artifact](https://github.com/auenkr/cadence-rust/actions/runs/48486352703/artifacts/16373910949) · [Signal and decision events](low-end-sqlite-adapter-20261210/sigkill/signal-events.txt)
- The upgrade gate created SQLite state with the pinned published v0.5.0 image, stopped that stack, and reopened both SQLite files with the candidate. Both files kept their original inodes. The downloaded artifact matched SHA-256 `e1b74d714f40960ac95011aeeeb8ea858090ae311ca237d9cb5b9a629729845f`. [Artifact](https://github.com/auenkr/cadence-rust/actions/runs/48486356857/artifacts/16373960153) · [Signal and decision events](low-end-sqlite-adapter-20261210/upgrade/signal-events.txt)
