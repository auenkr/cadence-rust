# Isolated Matching SQLite WAL experiment

The experiment starts from origin/master `009acd3995e218517a4fd8d21c62fb1cc5e0a77f`. The prior two-CPU contention run observed Matching receiving `EAGAIN` on about 60% of its nonblocking WAL write-lock attempts at SDK concurrency 128. History explicit commits accounted for roughly two-thirds of its measured transaction lock hold. This experiment compares a shared workflow file with a fixture that keeps precisely the native Matching queue tables on a second WAL. [Prior measurement](sqlite-contention-20261210.md)

## Persistence boundary

- The SQLite schema declares independent `task_lists` and `tasks` primary keys and has no triggers or foreign keys between these tables and other stores. The fixture copies their DDL from a freshly installed versioned Go schema and compares an empty combined schema against an empty task-file schema. Workflow, domain, visibility, isolation config, and semaphore stores continue to open their usual files. [Go SQLite schema](../../go/schema/sqlite/cadence/schema.sql)
- The Rust native queue uses `BEGIN IMMEDIATE` to fence the current range and update the lease or ack in `task_lists`, or to fence and insert the batch in `tasks`. Stale leases still fail and rollback within one file. Ordered scans and bounded completion use the original predicates, SQL and key bytes. Cross-domain tasks carry their routing IDs in the task record. History and Frontend access Matching through RPC and do not share the queue's SQLite transaction or snapshot. History commits workflow changes and transfer tasks on its own workflow connection. The downstream Matching write and upstream completion are coordinated by the original RPC sequence and retry logic. [Native queue SQL](../../rust/crates/cadence-persistence/src/matching_sqlite_native.rs) · [Legacy SQLite task SQL](../../rust/crates/cadence-persistence/src/matching_sqlite.rs)
- The benchmark changes only the native Matching store binding in a standalone Matching process after saving the configured store for isolation and operational config. Both arms instantiate the normal configured store, including task-store schema validation. The split arm requires a versioned fixture marker, separate regular files and an empty task-list and task table in the combined file each time it opens. The fixture preinstalls the target tables and opens the target with SQLite `mode=rw`. This leaves the default deployment path, SQL and journal inputs identical. [Fixture code](https://github.com/auenkr/cadence-rust/commit/ebed52b7e15eaaa3ad3163f59e3a4050747995c1)
- The guard intentionally refuses an old combined file with any task-list state, even if its pending task count is zero. A production rollout would need a protocol to quiesce all owners, preserve both tables and range/ack state, protect restart and rollback from selecting the wrong file, and make the same store available to every owner, including a Go owner if used. Pointing only one owner at an empty file can duplicate task IDs and lose queued work. There is no migration being evaluated here. An SDK success on a fresh split fixture or on old combined data in default mode does not qualify such a rollout.

## Hosted validation

| Run | Head | State |
| --- | --- | --- |
| Paired measurement and SIGKILL retry | `6a5c1861dc66772df19614df3c4edadc8fd05f6f` | [48606669647](https://github.com/auenkr/cadence-rust/actions/runs/48606669647), success |
| First measurement and Matching SIGKILL | `182bdeb421c0af044fd63c4cdd24593bab83f414` | [48604605908](https://github.com/auenkr/cadence-rust/actions/runs/48604605908), combined recovery passed; split fixture setup left the workflow file read-only for the container |
| Optimized fixture archive | `2838431345af7f98964d1d16f81500b9a5558cbb` | [48592652398](https://github.com/auenkr/cadence-rust/actions/runs/48592652398), build passed, superseded measurement job cancelled |
| Superseded single-job benchmarks | `5ce80de3e`, `b94e07def` | [48589517082](https://github.com/auenkr/cadence-rust/actions/runs/48589517082), [48592530858](https://github.com/auenkr/cadence-rust/actions/runs/48592530858), cancelled before measurement |
| Clean workspace Clippy and tests | `2c3d518e85c96a88cacec3603a3d9b8d950522be` | [48589626677](https://github.com/auenkr/cadence-rust/actions/runs/48589626677), success |
| Hosted SDK driver and harness check | `d46da271cd601a44722ac406882c04d3dcb4cddc` | [48594405561](https://github.com/auenkr/cadence-rust/actions/runs/48594405561), success |
| Default mode opens same v0.5.0 combined files | `ebed52b7e15eaaa3ad3163f59e3a4050747995c1` | [48588560440](https://github.com/auenkr/cadence-rust/actions/runs/48588560440), success |
| First workspace dispatch | `ebed52b7e15eaaa3ad3163f59e3a4050747995c1` | [48588561060](https://github.com/auenkr/cadence-rust/actions/runs/48588561060), formatting failure before Clippy. CI's formatting diff was applied. |
| Second workspace dispatch | `5ce80de3e930eba51298fcf19dde875e343b76d9` | [48589517287](https://github.com/auenkr/cadence-rust/actions/runs/48589517287), same formatting failure before correction. |

Dispatch `frontend-matching-benchmark.yml` on the experiment branch with `database=matching-sqlite-split`, `shape=activities`, and `fresh_build=true`. The benchmark applies its Rust patch only to the hosted build checkout. The branch retains the starting Rust tree. A dedicated hosted job builds one release fixture archive from a clean target. A single measurement runner verifies that archive, packages the Rust image and builds the pinned Go SDK driver. A subsequent experiment can use `control_ref=fixture-run:<id>` while the archive is retained. The workflow verifies the runtime patch digest and all Rust and Go source trees before reusing it. Both layouts take the same two logical CPUs and 896 MiB total container memory caps with no swap. The SDK and collector run on the other logical CPUs. Each run uses a fresh disk-backed database set, alternates layout order by repetition, hashes the running process via `/proc/<pid>/exe`, inspects its database descriptors, and queries WAL and FULL sync settings on the relevant live Rust connections. The closed-loop echo and activity workloads use SDK concurrency 128. The durable backlog seeds workflow tasks with no SDK pollers and verifies the rows exist before starting a worker. Fixed-rate echo and activities use the same driver and report SDK p95/p99 at the requested launch rate. The separate echo observer records kernel POSIX WAL write-lock attempts and outcomes on the same binaries. This observer misses SQLite's in-process conflicts and its timing is kept out of the primary throughput comparisons. [Runner](../../evals/benchmark/matching-sqlite-split/run.py)

Recovery seeds 24 workflow tasks in each layout, checks they are durable and the Matching file has a nonempty WAL, sends SIGKILL to Matching, verifies the same file inode and retained queue state before opening a worker, then checks workflow results, activity invocation totals and lease progression. Go compatibility in this fixture is the existing Go SDK over TChannel and the versioned Go schema. A Go Matching process continues to resolve its task manager via the configured default store and has no split-fixture switch.

## Default-mode reopen result

The v0.5.0 gate reopened the workflow and visibility files at their original inodes and resumed Go SDK workflow run `8a51ca42-0c60-4800-ae21-62330d258aab` after a pending signal. Both the samples and restart checks exited zero. The launched debug Matching server SHA-256 was `8f1b85368da796147550cfbf2b34d586ceda506a302b577c6b7b017ff51528cc`. The downloaded archive verified against SHA-256 `3d54583bc9ead791ca443c6aaaa6a81c6c0eb910f549c73fe5bc5d04ad82be08`. [Archive](https://github.com/auenkr/cadence-rust/actions/runs/48588560440/artifacts/16425962697) · [Retained proof](matching-sqlite-split-20261210/default-reopen/)

## Fresh workspace validation

Clippy ran with warnings denied, followed by the workspace tests in the fresh, uncached `/home/runner/work/_temp/cargo-target-final` directory. Both exited zero. The workspace logged 4,093 passed, 0 failed, and 45 ignored. Applying the fixture patch produces Rust tree `99f3eb9ddb44f5d351c25f0fb937d28e8f7ba235`, identical to this validated commit. The archive verified against SHA-256 `7b38c9d5961ff98d3d789004860245dd9f39124bb875759acf9b179423643caf`. [Archive](https://github.com/auenkr/cadence-rust/actions/runs/48589626677/artifacts/16425459886) · [Retained proof](matching-sqlite-split-20261210/workspace/)

The independent SDK check compiled and vetted the fixture driver with the pinned Go SDK `go.uber.org/cadence v1.4.0-rc.3` and passed 37 Python evaluation tests. The compiled driver SHA-256 was `1a8e226005a0c691aa07f87f5ad32f121fa4f38b94d6c9288e430904d68ecd7e`. [Hosted check](https://github.com/auenkr/cadence-rust/actions/runs/48594405561)

The optimized fixture build finished after approximately 62 minutes. The measurement run reuses artifact `16433927099` with GitHub-registered SHA-256 `d89c5d00d9026245c089b5151d1a4f750aead9af01870f9c9d0a18d959505abd`. The measurement revision includes SDK worker startup in durable-backlog latency and verifies every indexed activity invocation. [Binary archive](https://github.com/auenkr/cadence-rust/actions/runs/48592652398/artifacts/16433927099)

The first paired measurement recovered 24 combined-file workflows with zero missing, duplicate, or unexpected activity invocations after Matching SIGKILL. During split setup, the host SQLite read opened the WAL sidecars under the runner account and History and Worker then reported a read-only workflow database. The fixture now aligns database and sidecar ownership with the container user in both arms. The retry reuses the same release archive. [First measurement artifact](https://github.com/auenkr/cadence-rust/actions/runs/48604605908/artifacts/16434091014)

The first measurement archive verified against SHA-256 `a2be41c06cad2af45700b61fc3e182e201074b6223a3bb35e29e9e44d5048778`. [Retained recovery and startup evidence](matching-sqlite-split-20261210/setup-failure/)

## Paired measurement result

The AMD EPYC 9V45 runner completed 40,584 measured Go SDK workflows across 24 cells with zero SDK failures. Stack processes shared logical CPUs 0 and 1 with 896 MiB of aggregate container caps, and the Go SDK and collector used CPUs 2 and 3. SQLite was on ext4. The live Matching connection used `cadence.db` in the combined arm and `cadence_matching.db` in the split arm. Only Matching held the split file open, and History retained its workflow and visibility files. The relevant live connections reported `journal=wal synchronous=2`. All cells used the same process hashes and the same SDK driver.

| Workload | Pair | Layout | Full workflows/s | Middle-half workflows/s | SDK p95 ms | SDK p99 ms | Stack CPU ms/success | Peak cgroup MiB |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| echo | 1 | combined | 154.98 | 154.57 | 1578.8 | 1690.9 | 9.98 | 380.34 |
| echo | 1 | split | 159.03 | 157.75 | 1368.7 | 1445.4 | 10.16 | 385.03 |
| echo | 2 | combined | 154.14 | 150.49 | 1653.7 | 1911.0 | 10.02 | 378.97 |
| echo | 2 | split | 165.27 | 167.02 | 1354.4 | 1416.4 | 10.09 | 382.27 |
| activities | 1 | combined | 34.56 | 34.41 | 5073.4 | 5633.6 | 43.88 | 341.21 |
| activities | 1 | split | 36.71 | 37.09 | 4479.5 | 4630.4 | 46.01 | 356.00 |
| activities | 2 | combined | 34.70 | 34.06 | 5374.0 | 5929.4 | 44.12 | 345.86 |
| activities | 2 | split | 36.83 | 36.41 | 4853.2 | 5026.5 | 45.82 | 356.04 |
| backlog | 1 | combined | 45.05 | 58.97 | 8226.8 | 8512.8 | 34.49 | 262.74 |
| backlog | 1 | split | 45.28 | 56.38 | 8177.7 | 8426.9 | 34.98 | 269.29 |
| backlog | 2 | combined | 43.25 | 55.57 | 8578.6 | 8828.0 | 35.63 | 274.55 |
| backlog | 2 | split | 43.36 | 55.36 | 8506.1 | 8782.5 | 35.42 | 268.94 |
| fixed-echo | 1 | combined | 44.92 | 45.06 | 104.9 | 107.8 | 9.67 | 231.12 |
| fixed-echo | 1 | split | 44.93 | 44.94 | 105.0 | 109.0 | 9.82 | 235.77 |
| fixed-echo | 2 | combined | 44.94 | 44.98 | 104.5 | 128.3 | 9.05 | 235.39 |
| fixed-echo | 2 | split | 44.94 | 44.96 | 107.9 | 114.2 | 10.37 | 241.21 |
| fixed-activities | 1 | combined | 7.98 | 8.01 | 408.3 | 434.4 | 40.73 | 204.46 |
| fixed-activities | 1 | split | 8.00 | 8.04 | 401.3 | 438.2 | 41.07 | 205.39 |
| fixed-activities | 2 | combined | 7.98 | 8.03 | 413.2 | 444.4 | 42.83 | 203.00 |
| fixed-activities | 2 | split | 8.01 | 8.04 | 409.8 | 439.8 | 43.38 | 205.03 |

The split improved saturated echo full throughput by 2.6% and 7.2% and middle-half throughput by 2.1% and 11.0%. Saturated activity throughput improved 6.2% and 6.1%, with middle-half gains of 7.8% and 6.9%. SDK p99 fell in both pairs for both saturated workloads. Stack CPU per success rose 0.7–1.9% on echo and 3.8–4.9% on activities. In the preseeded durable activity backlog, full drain throughput rose 0.3–0.5% while middle-half throughput fell 0.4–4.4%. Both fixed-rate echo arms averaged 45.00 actual starts/s, and both fixed-rate activity arms averaged 8.00. Fixed-rate p99 moved in both directions across the two pairs.

The separate kernel-observer echo cells had 1,500 successes each. Matching received `EAGAIN` on 427 of 643 WAL write-lock calls in the combined arm (66.4%) and zero of 1,252 in the split arm. History went from 108 conflicts in 21,342 calls to none in 21,305. The observer arms are diagnostic. They ran at 160.29 and 152.52 workflows/s respectively, and the observer windows include SDK startup and tail-history collection around the measured workload. POSIX lock outcomes omit SQLite's in-process locking.

Each recovery arm preserved 24 durable decision tasks and its database inode through Matching-only SIGKILL. The combined WAL was 1,899,352 bytes immediately before and after the kill, and the split WAL was 469,712 bytes at both points. The reopened queues initially retained range 1 and all 24 tasks. Both completed 24 Go SDK workflows and every indexed activity invocation occurred exactly once, with zero missing or unexpected invocations. The persisted decision range advanced to 2 after processing. The immediate post-drain snapshots still showed one physical decision-task row in the split file and zero in the combined file. Those snapshots precede an eventual cleanup check. The split arm's combined file had zero task or task-list rows.

The launched release Matching SHA-256 was `92bf9a3a40b8c43f7c480f35b2ee391e76c75888f1f42b2df7e4cfd742127f85`. The benchmark SDK driver SHA-256 was `a9d66125d163af9098fb27eb1a5e5794037cbc2446653bca8b46c7d281d10f10`. The downloaded measurement archive verified against SHA-256 `743e9d413f735ace6cd6031e4d3b2d8bd3c0c27f2503621fa6701e1d72d109d5`. [Archive](https://github.com/auenkr/cadence-rust/actions/runs/48606669647/artifacts/16435557801) · [Retained measurement, routing and recovery evidence](matching-sqlite-split-20261210/paired-run/)

The second WAL reduced measurable contention and improved throughput under two saturation shapes. The backlog, fixed-rate and CPU measurements limit the case for changing production topology. The branch retains the isolated evaluation and evidence, with an unchanged production Rust tree and no operator-facing switch. Migrating an existing combined database would require a separate ownership and data-transfer protocol.
