# Durable SQLite contention on two logical CPUs

The investigation starts from master `872ce1c29a1957a4f62b9d3a4657f054aefa6d05`. The prior SQLite echo qualification reached 184.85–185.75 workflows/s at 9.10–9.12 aggregate stack CPU-ms per workflow. At that CPU cost, two fully busy cores could complete about 219 workflows/s. Reaching 3,899 workflows/s on two cores requires 0.513 stack CPU-ms per workflow and enough SDK load generation outside the stack CPU set. [Prior capacity evidence](low-end-sqlite-capacity-20261210.md)

## Hosted runs

| Experiment | Head | Run | State |
| --- | --- | --- | --- |
| Stock, recorder disabled, and timing 1 in 32 events | `36ddcf58a0452714c41093f051b3fdf4566d303c` | [48518166833](https://github.com/auenkr/cadence-rust/actions/runs/48518166833) | Success |
| Stock, same-byte A/A arm, and syscall observer | `d63e5302963f9296351ce49d7e9640fc9caba3a2` | [48521447226](https://github.com/auenkr/cadence-rust/actions/runs/48521447226) | Success |
| Stock A/A and kernel observer at SDK concurrency 1 and 128 | `fc634e296af62152104ee8b4ed7838a92274ebd9` | [48525964117](https://github.com/auenkr/cadence-rust/actions/runs/48525964117) | Success |
| Initial direct VFS sync probe | `59b5bad5a64b54ca89c80739f94ca6e63739ba66` | [48517948698](https://github.com/auenkr/cadence-rust/actions/runs/48517948698) | Recorded POSIX lock calls. Direct VFS probe missed sync calls. |
| Superseded kernel observer revisions | `1283de878`, `4445867ae`, `19709a211` | [48519945804](https://github.com/auenkr/cadence-rust/actions/runs/48519945804), [48520097994](https://github.com/auenkr/cadence-rust/actions/runs/48520097994), [48520199669](https://github.com/auenkr/cadence-rust/actions/runs/48520199669) | Superseded before measured results |
| Earlier recorder dispatches | `07a3ed534`, `d2df43dce` | [48517131143](https://github.com/auenkr/cadence-rust/actions/runs/48517131143), [48517191017](https://github.com/auenkr/cadence-rust/actions/runs/48517191017) | Cancelled before measurements |
| Fresh Clippy and workspace tests | `942fdd4df7cd97ff95a5f4192de3b8b1c3e2bd91` | [48522448986](https://github.com/auenkr/cadence-rust/actions/runs/48522448986) | Success |
| Same-file SIGKILL and WAL recovery | `942fdd4df7cd97ff95a5f4192de3b8b1c3e2bd91` | [48522449151](https://github.com/auenkr/cadence-rust/actions/runs/48522449151) | Success |
| Reopen v0.5.0 SQLite and resume the SDK workflow | `942fdd4df7cd97ff95a5f4192de3b8b1c3e2bd91` | [48522449143](https://github.com/auenkr/cadence-rust/actions/runs/48522449143) | Success |
| Rust History with original Go Frontend, Matching and Worker on MySQL | `942fdd4df7cd97ff95a5f4192de3b8b1c3e2bd91` | [48522449220](https://github.com/auenkr/cadence-rust/actions/runs/48522449220) | Success |

The primary experiments use the existing alternating SDK benchmark with `database=sqlite-compare`, `control_ref=f60a9e220+run:48486433728`, `rust_services=all`, `mysql_args=none`, `shape=echo`, `repetitions=2`, `concurrency=128`, `requests=6000`, and the default sticky setting and payload. The control artifact was produced with the same Rust, Go and Go-overlay trees as the starting master. The recorder uses `trace_decision=sqlite-contention` and `warmup=200`; the kernel observer uses `trace_decision=sqlite-kernel` and `warmup=0` to keep its observation window close to the SDK measurement window. Each comparison uses fresh, disk-backed workflow and visibility files, stock FULL WAL sync, the same SDK driver and two shared stack CPUs per cell. To reproduce after the short-lived control artifact expires, use the full control SHA `f60a9e220aa2bd621dbd62e98df57c8abe15e9bd` as `control_ref` without the run suffix.

The Rust recorder patch is applied only during the diagnostic image build. It reports transaction outcomes and the phases guarded by the History SQL pool mutex, including explicit BEGIN and COMMIT, autocommit, query, and execute. It also reports the Matching task connection mutex and explicit transaction phases. Counts are cumulative and timings are sampled per thread. The reduction uses whole snapshot intervals inside the SDK measurement and divides by successes completed in those same intervals. The phase durations overlap and include scheduling delay. BEGIN also includes SQLite bookkeeping, and COMMIT includes transaction finalization and any automatic checkpoint executed on that connection. Returned busy or locked errors exclude busy-timeout retries that ultimately succeeded. [Recorder](https://github.com/auenkr/cadence-rust/blob/c51a658b0/evals/benchmark/sqlite-contention/probe.patch) · [Reduction](https://github.com/auenkr/cadence-rust/blob/c51a658b0/evals/benchmark/sqlite-contention/report.py)

The independent kernel experiment observes `fsync` and `fdatasync` syscall wall time and nonblocking POSIX lock attempts on the four verified service processes. The ext4 sync hook classifies basenames, and lock offset 120 identifies SQLite’s exclusive WAL write lock on x86-64. A sync on the workflow or visibility main file during WAL operation is evidence of database-file checkpoint work. WAL file syncs include ordinary commit durability and WAL work associated with checkpointing. The observer records OS lock conflicts, which do not account for in-process conflicts handled by SQLite without a syscall. This experiment times the kernel sync phase and compares observer overhead separately. [Kernel observer](https://github.com/auenkr/cadence-rust/blob/c51a658b0/evals/benchmark/sqlite-contention/kernel.bt)

## Kernel observation

The AMD EPYC 7763 runner completed all 36,000 measured workflow echoes across six cells with zero SDK errors. Stock and A/A used byte-identical binaries, and the kernel observer attached only in its own cells. CPU includes all four Cadence processes. Cgroup memory is sampled from the four containers together. The stack and SDK used separate pairs of logical CPUs.

| Pair | Arm | Full workflows/s | Middle-half workflows/s | SDK p99 ms | Stack CPU s/1,000 | SDK CPU s/1,000 | Peak cgroup MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Stock | 105.55 | 105.08 | 1,842.5 | 15.52 | 2.20 | 350.96 |
| 1 | Stock A/A | 106.18 | 104.93 | 2,281.2 | 15.32 | 2.15 | 351.68 |
| 1 | Kernel observer | 100.27 | 98.54 | 1,763.4 | 16.22 | 2.26 | 349.02 |
| 2 | Kernel observer | 99.26 | 96.88 | 2,199.1 | 16.49 | 2.29 | 347.33 |
| 2 | Stock A/A | 105.82 | 104.92 | 1,838.7 | 15.47 | 2.15 | 351.94 |
| 2 | Stock | 105.89 | 104.67 | 2,082.7 | 15.55 | 2.18 | 351.57 |

Compared with the adjacent identical executable without tracing, the observer changed full throughput by −5.57% and −6.20% and middle-half throughput by −6.09% and −7.66%. The stock p99 varied by 244–439 ms within the same-run A/A pairs. The observation interval exceeded the measured SDK window by 0.62–0.71 s. The tables below normalize the observed calls by the 6,000 SDK successes in each cell. Sync duration includes kernel and descheduled time. This duration is wall time, while the per-process CPU values count running time.

| Sync class | Calls per successful workflow, pairs 1 and 2 | Wall ms per successful workflow, pairs 1 and 2 |
| --- | ---: | ---: |
| History workflow WAL file | 12.296 / 12.292 | 4.852 / 4.858 |
| History visibility WAL file | 2.045 / 2.045 | 1.126 / 1.171 |
| Matching workflow WAL file | 0.378 / 0.385 | 0.161 / 0.162 |
| Main workflow and visibility database files, all observed processes | 0.098 / 0.099 | 0.190 / 0.183 |

The History workflow WAL sync intervals summed to about 48% of elapsed wall time in each instrumented cell. Main database-file syncs identify the sync portion of checkpointing. They do not time checkpoint page copying or include checkpoint-related sync on the WAL file itself. Both cells put the History workflow WAL sync p99 in the 1,024–2,048 µs bucket and its main database-file sync p99 in the 4,096–8,192 µs bucket. No sync calls failed. Matching hit `EAGAIN` on 3,417 of 5,723 and 3,619 of 5,972 exclusive WAL write-lock attempts. History hit `EAGAIN` on 1,274 of 86,319 and 1,295 of 86,305. Successful calls, conflicts, and any SQLite retries are distinct. These counts quantify conflict frequency and the Rust BEGIN phase measures the combined elapsed cost.

The submitted archive matched SHA-256 `138431c30a8106fa432bbcacce4df1dd7ddf8ca5559dfcb02fc128c1b0c0dc1f`. The stock and observed arms used Server `a00132b43bf2500110ff2af900a51619417307dfed08ce7823af6cd93b98d1ae`, History `240a9c343d853cc598f94b068c68f4682a052eb09ed467a4bd33d024dae1f132`, Worker `9dfe36b9c659231ad57bf8bceeb7929d83daf1d36ee17afa1a9c17a521fe7ec7`, and SDK driver `82c24d811f95644ca5680f2c615ef6058f505449da447d3ba8c666102b237277`. [Archive](https://github.com/auenkr/cadence-rust/actions/runs/48521447226/artifacts/16392333889) · [Retained summaries, histograms, and hashes](sqlite-contention-20261210/kernel/)

### Concurrency within one runner

A follow-up on one AMD EPYC 7763 runner measured 1,200 successes per cell with zero SDK errors, for 14,400 across stock, A/A, and the observer. Use the same benchmark inputs with `concurrency=1,128` and `requests=1200`. Each cell runs concurrency 1 and then 128. The shorter high-concurrency window also carries cold-start and preceding-cell effects. The compared images and driver retained the first kernel run's exact executable hashes.

| SDK concurrency | Stock and A/A full workflows/s | Stock and A/A middle-half workflows/s | Stock and A/A p99 ms | History workflow WAL syncs per success | History workflow WAL sync wall ms per success | History / Matching WAL write-lock conflicts per 1,200 successes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 26.52–27.70 | 26.38–27.92 | 102.0–103.7 | 12.125–12.127 | 2.83–2.86 | 0–1 / 0–2 |
| 128 | 113.29–115.74 | 112.86–117.83 | 1,655.5–2,230.0 | 12.258–12.273 | 4.33–4.52 | 162–180 / 518–622 |

The sync count per completion grew about 1%, while sync wall time per completion grew 53–58%. Scheduling and I/O can both extend the measured syscall interval. History and Matching rarely conflicted at concurrency 1. At 128, the 1,200-request cells reproduced the WAL write-lock conflict pattern from the full-length saturation experiment. The stock stack used 13.76–13.86 CPU s per 1,000 with 211.00–215.65 MiB peak at concurrency 1, and 14.13–14.24 CPU s per 1,000 with 283.27–286.01 MiB peak at 128. The downloaded archive matched SHA-256 `dfeedc79a6ba910af680d5cbfc0393fd276c06248e44a287a68f31d7f879c71a`. [Archive](https://github.com/auenkr/cadence-rust/actions/runs/48525964117/artifacts/16398317976) · [Retained observations](sqlite-contention-20261210/kernel-concurrency/)

## Connection mutex and transaction timing

The recorder experiment completed 36,000 measured SDK workflow echoes on another AMD EPYC 7763 runner with zero SDK errors.

| Pair | Arm | Full workflows/s | Middle-half workflows/s | SDK p99 ms | Stack CPU s/1,000 | SDK CPU s/1,000 | Peak cgroup MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Stock | 99.47 | 98.11 | 1,956.4 | 16.86 | 2.46 | 352.69 |
| 1 | Recorder disabled | 98.33 | 97.64 | 2,091.4 | 17.13 | 2.53 | 355.66 |
| 1 | Timing 1 in 32 | 98.29 | 98.27 | 2,110.1 | 17.23 | 2.59 | 352.72 |
| 2 | Timing 1 in 32 | 96.71 | 96.10 | 2,055.4 | 17.55 | 2.55 | 355.25 |
| 2 | Recorder disabled | 98.63 | 97.92 | 2,194.2 | 17.18 | 2.49 | 352.85 |
| 2 | Stock | 97.50 | 95.60 | 2,350.0 | 17.32 | 2.58 | 352.04 |

Relative to the identical recorder-disabled binary, enabling sampling changed full throughput by −0.04% and −1.95%, and middle-half throughput by +0.64% and −1.85%. Compared with stock the recorder-disabled binary changed full throughput by −1.15% and +1.17%. Timing rows are diagnostics. The stock cells give the uninstrumented throughput.

| Phase | Calls per successful workflow | Estimated phase wall ms per successful workflow | Sampled per-call p99 bucket |
| --- | ---: | ---: | ---: |
| History autocommit mutex wait | 22.57–22.72 | 20.18–20.34 | ≥8.39 ms |
| History autocommit lock hold | 22.57–22.72 | 5.64–5.67 | 1.05–2.10 ms |
| History transaction mutex wait | 7.01–7.11 | 7.85–8.71 | 4.19–8.39 ms |
| History transaction lock hold | 7.01–7.11 | 5.68–5.81 | 2.10–4.19 ms |
| History explicit BEGIN | 7.01–7.11 | 0.27–0.32 | 1.05–2.10 ms |
| History transaction body | 7.01–7.11 | 1.28–1.30 | 0.52–1.05 ms |
| History explicit COMMIT | 7.01–7.11 | 3.70–3.86 | 2.10–4.19 ms |
| History all queries, including transactional reads | 32.64–32.92 | 0.97–1.02 | 0.13–0.52 ms |
| Frontend autocommit mutex wait | 2.99–3.00 | 0.009–0.012 | 0.066–0.131 ms |
| Matching native task-store mutex wait | 0.69–0.72 | 2.35–11.33 | ≥8.39 ms |
| Matching explicit BEGIN | 0.34–0.35 | 6.77–9.29 | ≥8.39 ms |

The History window contained 83,297 successful commits and zero returned busy or locked errors across both repetitions. The Matching gate observed 4,051 successful explicit commits and zero busy or locked errors returned by its measured BEGIN or COMMIT calls. The kernel observer shows retries that these returned-error counts exclude. History timing estimates draw on 1,312–6,018 samples per phase per cell. Matching BEGIN has only 60–63 samples per cell, so the normalized estimate is noisy. The overlapping intervals and timing of multiple SQLite files explain why cumulative phase time can exceed one elapsed second per wall second. Mutex wait sums count time across concurrent callers. The histogram's last bucket starts at 8.39 ms.

The recorder build used Server `9202fbf5f3fde7b51f6509d25b46c9ddce7ce2322dcec06f39886fbba24b0ba9`, History `20b76c3386fa63da5a3eabd23d6ca746d63e8115d10edde6e5c093fcbf3c0a82`, and Worker `5fb47b92e24f2e9aa41befc197aca66799e4c382e5dca61df588d2d58a6e8470`. The uninstrumented control and SDK driver matched the kernel experiments' hashes. The archive matched SHA-256 `3af465df67f75b9744e2736f8b3c2d32b5e390862253f4a9bbb9b342c2c3d3c0`. [Archive](https://github.com/auenkr/cadence-rust/actions/runs/48518166833/artifacts/16399830586) · [Retained phase counts, overhead, and hashes](sqlite-contention-20261210/recorder/)

## Read-routing audit

The generic `SqlBackend::autocommit` API accepts both reads and writes. Its SQLite closure has the same statement connection for its entire call. The write-transaction API uses `BEGIN IMMEDIATE`, and its caller reads the shard fence and current execution on that transaction when required. Queue readers also advance their position based on query results up to a commit-aware read level. A candidate needs individually reviewed read call sites and evidence that older snapshots during concurrent writes cannot affect queue progress, fencing, or error ordering. History node and visibility SELECTs are standalone reads, with conversion of the resulting rows outside the pool guard. [History SQL backend](../../rust/crates/cadence-persistence/src/history_sql_backend.rs) · [SQLite readers](../../rust/crates/cadence-persistence/src/history_sqlite_stores.rs) · [Transfer queue checkpointing](../../rust/crates/cadence-history/src/queue/transfer_queue_processor_base.rs)

The stock History perf arm from the neighboring SQL-adapter experiment provides independent CPU attribution for the same Rust source tree. Among its sampled stacks, SQLite VM frames accounted for 19.00% of inclusive weight, VFS and kernel sync frames 6.47%, checkpoint frames 1.17%, and named WAL-write-lock and SQLite busy callback frames 0.10%. Mutex and futex frames accounted for 5.24% across the entire History process, including Tokio. The stacks exclude time asleep and inclusive buckets can overlap. [Folded-stack calculation](sqlite-contention-20261210/history-stock-profile.txt)

The first kernel capture completed all 6,000 workflows in the observed cell with zero SDK errors. It recorded 1,578 History, 2,454 Matching and 413 Frontend nonblocking POSIX lock conflicts returning `EAGAIN`. The lock probe in that run did not classify byte ranges. The observer attached successfully but `vfs_fsync_range` produced no observations on the runner’s kernel. The revised capture uses syscall entry and exit tracepoints and attributes ext4 filenames separately. The first archive matched SHA-256 `9d7cdc58344b9b01564a87ee3d174b4a09c489e0d161a16eff2f57f929d1ac93`. [Initial artifact](https://github.com/auenkr/cadence-rust/actions/runs/48517948698/artifacts/16390458460)

## Engine decision

The History mutex queues callers under saturated echo load. Explicit commits account for roughly two-thirds of sampled transaction lock-hold time, and the kernel observer identifies workflow WAL sync as the largest measured sync class. Busy retries also account for contention between History and Matching. Main database-file checkpoint syncs have much lower cumulative wall time. Moving reads leaves the measured durable writer and interprocess WAL lock work in place.

All measured History queries together accounted for 0.97–1.02 ms per successful workflow, about 9% of the summed autocommit and transaction lock-hold estimates across History's SQLite pools. This is a deliberately generous ceiling on the observed query execution time a read-routing patch could remove from writer guards, since that total includes shard fences and other transactional reads. It is neither a throughput prediction nor a bound on the tail of an individual RPC. The standalone reads in the Frontend already incurred only 0.009–0.012 ms of total mutex wait per completion. Queue reads and multi-statement workflow loads require preservation of their snapshot, ordering, and error behavior. The measurements do not justify a connection topology change for this workload. The branch therefore contains only the evaluation harness, the recovery gate, and evidence. Its production Rust tree is identical to the starting master.

The stock recorder comparison consumed 16.86–17.32 stack CPU-ms per workflow, an approximate 115–119 workflows/s at two fully utilized logical CPUs if the observed CPU cost stays constant. The 3,899 workflows/s target requires 0.513 stack CPU-ms per workflow. Even the earlier faster runner's 9.10–9.12 stack CPU-ms per workflow exceeded that budget by about 18×. These bounds are specific to the durable echo workload and the measured resource profiles.

## Recovery qualification

The stock engine branch acknowledged the SDK signal after stopping its SDK worker, preserved a nonempty workflow WAL through SIGKILL, and restarted four server processes on the same workflow and visibility files. The worker then processed the persisted signal in run `48bed32d-47ee-402f-8065-4ecc91c3ecb9`. The debug History SHA-256 was `625510fd8efd0f49274564a7fd00575b7a3a2a2264cc6e50d35b9289797199d2`. The downloaded archive verified against registered SHA-256 `7419517fd41fec74d530d215d3e02fc2d8e17b285c6111fcd83e8959b03e6b54`. [Archive](https://github.com/auenkr/cadence-rust/actions/runs/48522449151/artifacts/16394166124) · [Retained proof](sqlite-contention-20261210/sigkill/)

The upgrade gate reopened both files from the pinned published v0.5.0 image with their inode numbers intact. The same debug binaries as the SIGKILL gate resumed SDK run `cbc1a2bb-f7ae-42cc-8555-9aac49bfaca7`. The downloaded archive matched SHA-256 `823d0a46a66a4c8feb35ebbe3f545ce691f65438a3d93ebe18492b8116647e44`. [Archive](https://github.com/auenkr/cadence-rust/actions/runs/48522449143/artifacts/16392473449) · [Retained proof](sqlite-contention-20261210/upgrade/)

The mixed gate ran a single Rust History with Go Frontend, Matching, and Worker and durable MySQL. Five seeded SDK workflows completed their activity and workflow once each across carried state, History SIGKILL, graceful History restart, MySQL restart, and TCP fallback. The launched Rust History SHA-256 was `005c888e0d32e03d686cd0e9c0a9b930fceb573f1c76f097214dc9bce7a2ad93`. The downloaded archive matched SHA-256 `696c1fe7b4665bea603dda5cfbee334bc36b6a64088723f2e3dc6d8593b28f1e`. [Archive](https://github.com/auenkr/cadence-rust/actions/runs/48522449220/artifacts/16392338401) · [Retained proof](sqlite-contention-20261210/mixed/)

Fresh workspace qualification selected an uncached runner target, then passed Clippy with warnings denied and workspace tests with 4,092 passed, 0 failed, and 45 ignored. The full run succeeded. The downloaded archive matched SHA-256 `b457ffa884bff0d6d1d5fe1afe0ff3f3dc9ac2f54c3fb355be907105dd761fa3`. [Archive](https://github.com/auenkr/cadence-rust/actions/runs/48522448986/artifacts/16393109246) · [Retained step results](sqlite-contention-20261210/workspace/)
