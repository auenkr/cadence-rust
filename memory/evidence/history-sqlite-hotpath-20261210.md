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

The folded stack also places 2.055% of cached-adapter History CPU in `sqlite3BtreeIndexMoveto` inside `sqlite3_step`, of which 0.677% is under workflow update. The existing current-run guard selects all nine columns on SQLite despite needing only the run ID. The combined index and guard costs set the scale of a projection or second-seek optimization. For the timer queue, the equivalent row-value predicate `(visibility_timestamp,task_id)>=(?,?)` can expose a lower bound from the existing composite primary key. Whether that range removes appreciable work depends on the live timer window.

The release benchmark builds took 37–58 minutes per image in prior runs. VM counts and query plans come from SQLite, so two attribution-only debug gates run the same SDK workload driver on fresh Go-schema WAL fixtures while keeping instrumentation outside the candidate branch. Each gate validates the driver success count, SQLite durability defaults, and preserved debug binary hashes. The original diagnostic activity dispatch was cancelled in favor of the cheaper gate.

| Workload | Head | Run |
| --- | --- | --- |
| SDK echo attribution | `ecfc002e5b7eda3e17738803c91a7398f2489ccf` | [48531506095](https://github.com/auenkr/cadence-rust/actions/runs/48531506095) |
| SDK activity attribution | `ecfc002e5b7eda3e17738803c91a7398f2489ccf` | [48531512067](https://github.com/auenkr/cadence-rust/actions/runs/48531512067) |

Dispatch `sqlite-e2e.yml` at the diagnostic head with `history_vm_shape=echo` or `history_vm_shape=activities`. The runner saves `history-vm-before.json` when startup produces a snapshot and always requires `history-vm-after.json` after the requested benchmark shape. Subtract the counters recorded before the SDK workload if using the debug gate data. The final snapshot includes the warmup and can trail the completion marker by up to 127 statement executions.

## Measured statement classes

The hosted Go SDK completed 2,500 echo and 600 activity workflows with zero failures. Both runs used Go 1.26.10 and driver SHA256 `0ff0c05279cde0029f6a6f5c108f771c9e38025806822f1149a77160e1cbbec8`. The benchmark source tree is `38a3aae09d2754da8015f9488fe0f5d0267dc0d2`; the Go service schema and tools use source `1942827eba428917911824b8b701d0ff9861fb73`. Instrumented debug History SHA256 was `951a1404559bbe71fc8a41aa3f1c2dcd6a3f90d51bf7aec1982e884001038624` with SQLite 3.54.1. Both real SQLite files used WAL and schema v0.1 from the Go schema tool. Each debug snapshot contains startup and warmup because the first 128 statement executions had not completed at the startup checkpoint.

| Statement class | Echo VM steps | Activity VM steps |
| --- | ---: | ---: |
| History node append | 516,087 (11.76%) | 620,862 (12.64%) |
| Update current execution | 469,368 (10.69%) | 658,620 (13.41%) |
| Update execution | 456,330 (10.39%) | 640,290 (13.04%) |
| Read and guard current execution | 325,950 (7.42%) | 457,375 (9.31%) |
| Read and guard next event ID | 247,722 (5.64%) | 347,605 (7.08%) |
| Read timer tasks | 26,113 (0.59%) | 349,470 (7.12%) |
| Read transfer tasks | 702 (0.02%) | 290 (0.01%) |
| All measured statements | 4,390,354 | 4,911,555 |

Each measured current/execution guard and update used the corresponding composite primary-key index, with exactly one returned or affected row per call. The activity timer read had 60 calls and 1,331 result rows. Its average was 5,825 VM steps per call and its maximum was 9,367. The echo timer read had 19 calls, 269 rows, and a 9,248-step maximum. Both measured zero full-table scan steps and zero sorts. The timer plan was `SEARCH timer_tasks USING INDEX sqlite_autoindex_timer_tasks_1 (shard_id=? AND visibility_timestamp<?)`. The scan is inside the index, so the full-table scan counter cannot detect the repeated traversal below the cursor. Transfer reads already use both key bounds.

The archived VM snapshots give the SQL templates, counts, maximum steps and live plans. For a class share, divide its `vm_steps` by the sum across `classes`, using the before/after delta if both snapshots exist. The echo ZIP matched `3ca178568b465cd3e6e0937ac5fe4e82227212d3070edb92dd20df3172d46a4a`. The activity ZIP matched `48944d7d4a72bd68173c89f8b1864badd71b526667d4f16686b9565f6c8b1f91`. [Echo artifact](https://github.com/auenkr/cadence-rust/actions/runs/48531506095/artifacts/16399572089) · [Activity artifact](https://github.com/auenkr/cadence-rust/actions/runs/48531512067/artifacts/16398493699)

## Chosen candidate

`8cfd53ad3` changes only SQLite's timer queue read and adds a regression test against the Go SQLite schema. With nonnull fields and binds, the old condition `(time >= start AND task_id >= cursor) OR time > start` is true for timestamps after the cursor and for qualifying task IDs at the cursor timestamp. SQLite's row-value comparison `(time,task_id)>=(start,cursor)` selects the same rows and exposes the lower timestamp bound. Shard equality, exclusive upper timestamp, column types and materialization, order, fetch limit and saved page token keep their existing code. The regression crosses a page boundary among equal timestamps, includes the minimum task ID, advances to a later timestamp with a smaller ID, excludes another shard and both out-of-range timestamps, and requires an empty token on the last page.

| Scope | Hosted run |
| --- | --- |
| Candidate activity VM counters and live query plan | [48534474983](https://github.com/auenkr/cadence-rust/actions/runs/48534474983) |
| Four alternating echo pairs and two alternating activity pairs, one runner | [48534460176](https://github.com/auenkr/cadence-rust/actions/runs/48534460176) |
| Fresh formatting, uncached Clippy then workspace tests | [48534300714](https://github.com/auenkr/cadence-rust/actions/runs/48534300714) |
| Same-file SDK SIGKILL and reopen | [48534309601](https://github.com/auenkr/cadence-rust/actions/runs/48534309601) |
| SQLite v0.5.0 reopen | [48534316418](https://github.com/auenkr/cadence-rust/actions/runs/48534316418) |
| Mixed Go peers with Rust History, durable MySQL SDK recovery | [48534323366](https://github.com/auenkr/cadence-rust/actions/runs/48534323366) |

The original release diagnostic attempts were cancelled after the debug attribution gates passed. The candidate benchmark uses the pinned production-equivalent SQL inputs and the same ThinLTO, 16-codegen-unit recipe in both arms. This is the existing faster gate build profile, selected here to run both shapes in one hosted job. Compare only within this run. The workload flags are `database=sqlite-compare`, `control_ref=0848190ecf17134a2773b6f44e109c4aabcbc6aa`, `rust_services=all`, `trace_decision=sqlite-timer-pair`, `mysql_args=none`, `shape=echo`, `repetitions=4`, `concurrency=128`, `requests=6000`, `warmup=200`, `fresh_build=true`. The second step reuses both exact images and measures two alternating c128 activity pairs of 1,600 each after 80 warmups, with no start-rate cap. The debug diagnostic count and the optimized benchmark are separate measurements.

The workspace run at `8cfd53ad3aac3d5478706ca36f899198e69b9828` stopped at the hosted formatter because of one method chain in the new test. Commit `984c70315` applies that exact formatter diff to the test. [Initial workspace formatting result](https://github.com/auenkr/cadence-rust/actions/runs/48534300714) · [Fresh workspace rerun](https://github.com/auenkr/cadence-rust/actions/runs/48534687829)

The benchmark runs at `d40a71fd224ce09d7036f16b3aa5dae2cab4173f`, the temporary candidate diagnostic at `e6ff4e63ae3ba83fc1a39118f25f74f1307ba55d`, and the compatibility gates at `8cfd53ad3aac3d5478706ca36f899198e69b9828`. Their timer read queries match the formatted candidate exactly. The debug diagnostic build additionally contains the temporary VM recorder. The only later Rust change is test formatting.

## Candidate query plan and VM work

The candidate diagnostic completed all 600 SDK activity workflows with zero errors on SQLite 3.54.1. It used the same SDK binary SHA256 as both control attribution runs. Its History SHA256 was `e45b3eb992bf4d1fb43fffc85cea1fa1066a3a62d0104f19af3c4bffd2bbc580`. The plan on the live file is `SEARCH timer_tasks USING INDEX sqlite_autoindex_timer_tasks_1 (shard_id=? AND (visibility_timestamp,task_id)>(?,?) AND visibility_timestamp<?)`. The captured plan now seeks to the composite cursor and applies the upper bound in the same index.

| SDK activity VM counts | Original | Candidate |
| --- | ---: | ---: |
| Timer reads | 60 | 26 |
| Rows returned | 1,331 | 359 |
| Timer-read VM steps | 349,470 | 5,247 |
| VM steps per timer read | 5,824.5 | 201.8 |
| VM steps per result row | 262.6 | 14.6 |
| Largest observed timer-read VM count | 9,367 | 1,338 |
| Timer-read fraction of statement VM steps | 7.12% | 0.12% |

These diagnostic cells ran on separate runners and processed different background queue work. The per-call and per-row figures describe each cell's observed statements. The cheaper search plan is reproducible on the Go schema. The A/B runner measures end-to-end performance without the recorder. The candidate archive matched SHA256 `a36c0e372c532b2455a645ceba8625c9c5fcc1d6f430fce7d51da8f550258e90`. [Candidate live plan and SDK artifact](https://github.com/auenkr/cadence-rust/actions/runs/48534474983/artifacts/16401143156)

## Candidate compatibility

- SDK SIGKILL and restart passed. The runner killed all four services. The workflow and visibility device/inode records matched after restart. The same SDK run `be4ddb71-dc5f-4ab0-a66c-b662783c542b` processed a previously acknowledged signal and gained another completed decision. The archive matched `370c988fdf090a3494597b672de7be93697a1d4bdaa200ff2f1a5de572f2b57b`. [SIGKILL artifact](https://github.com/auenkr/cadence-rust/actions/runs/48534309601/artifacts/16401565211)
- Reopening the SQLite files from the pinned v0.5.0 image passed. Both inodes matched, and SDK run `6607fd02-6f91-4ddf-b922-544b03793898` progressed. The fresh candidate History SHA256 was identical in both SQLite gates, `675d2810c08022b1d311fae090c355a3cae5d75937b8ed62191f29a8df1d0393`. The signal-counter SDK SHA256 was `8edce2091c9fdf542117db3908a7f471577bc35d7c3d72bbf7453ed2eb12f273`. The archive matched `3e964921c091a698fe2c39ba7184658d1ad29a502047d814478fe2896e91ca57`. [v0.5.0 reopen artifact](https://github.com/auenkr/cadence-rust/actions/runs/48534316418/artifacts/16400294216)
- The MySQL compatibility gate passed with one Rust History and original Go Frontend, Matching, and Worker. The carried-state, History SIGKILL, History SIGTERM, MySQL restart and TCP fallback phases each recorded one SDK workflow and activity completion on their original run. History SHA256 was `7db271886ab00ba94db3b8951dab1612940284e4bb58459fb5c00df27ca98d45`, Go source was `1942827eba428917911824b8b701d0ff9861fb73`, and the driver SHA256 was `38e045f861f00ff2564b8beadacbfc049215a5b93e052152f4fb0e320fed7e51`. The archive matched `aa1e67dd5a0b3efd7e4798df4aa53a83e3b480a27e843bb9acbe54f7157d5823`. [Mixed Go recovery artifact](https://github.com/auenkr/cadence-rust/actions/runs/48534323366/artifacts/16400808561)

Fresh workspace qualification passed on `984c70315f428ef3814d71bf09bbc81ca7ff69f8` in `/home/runner/work/_temp/cargo-target-final` with the Rust cache skipped. Clippy with warnings denied finished before workspace tests started. The workspace reported 4,094 passed, zero failed and 45 ignored across 59 suites. The SQLite timer pagination regression and the Worker SQL queue checks passed. The archive matched `0fd7abcff05189b95afb962d8d2ecd7dacf86835de3d2f1c06656c5e04f33928`. [Fresh workspace artifact](https://github.com/auenkr/cadence-rust/actions/runs/48534687829/artifacts/16401402433)

## Paired benchmark build recovery

The full-feature thin-LTO run [48534460176](https://github.com/auenkr/cadence-rust/actions/runs/48534460176) remained in the control build for over an hour. It was cancelled before either workload ran. The paired measurement moved to the previously qualified compact SQLite recipe, using its already built adapter baseline as the control. This comparison evaluates the same timer SQL change on the compact SQLite configuration.

The control package source is `9795a6f2ba8697e22ea0af0890d17c0c3dfe8fa8` from [48523451292](https://github.com/auenkr/cadence-rust/actions/runs/48523451292). It has ELF SHA256 `bfa1c91598fcbf679d7fb457221fad230a3ddb1ed9b139e03266a272922aeb57` and package SHA256 `919fd53137c706273d9a803e10b3936fe45a90c3b74da0d233982416a3ebe9cd`. The candidate applies the same timer query and pagination regression to that control's Rust tree at `fa0c4b70f27269b503a148c0bc386ebfeb8c680d` (Rust tree `892e000fe83ad0d8af0ff367e5ff220431d62823`). The measurement verifies both exact Rust trees, the two-file Rust diff, and both runtime archives and live binaries.

- Build and recover the compact candidate using `compact-relr.yml` at `t3/history-sqlite-timer-compact`. [48545309622](https://github.com/auenkr/cadence-rust/actions/runs/48545309622)
- Dispatch `compact-sqlite-adapter-benchmark.yml` at the same branch with `candidate_run=48545309622` and `candidate_source=fa0c4b70f27269b503a148c0bc386ebfeb8c680d`. It reuses the pinned control above and measures the same four echo pairs and two activity pairs described earlier on one runner. [48545340522](https://github.com/auenkr/cadence-rust/actions/runs/48545340522)

The separate mixed SQLite gate launches Rust History with the original Go Frontend, Matching and Worker on the same Go-schema workflow and visibility files. It uses the formatted candidate Rust tree and the existing hello-world/activity, timer, child and signal SDK samples. Dispatch `sqlite-e2e.yml` at `e3f747ead` with `mixed_go_peers=true`. [Mixed SQLite SDK run](https://github.com/auenkr/cadence-rust/actions/runs/48546851290)

The direct mixed SQLite gate succeeded at `e3f747ead323ed8d95bb1b3df8a69f831ab11974`. The launch manifest confirms one Rust History process and a Go process running only Frontend, Matching and Worker. The hello-world/activity, timer, child workflow and signal samples exited 0. Rust History SHA256 `675d2810c08022b1d311fae090c355a3cae5d75937b8ed62191f29a8df1d0393` matches both earlier SQLite reopen binaries. The Go binary SHA256 was `66a1cedb2e587e9ef6effe55e70fbf447d5719435d37f70bc9432c6dd779c909`, also matching the MySQL mixed gate's Go binary. The ZIP matched `88527c9801dcbc9d453dfe0ad940a7d5adabda2e659d6bcdb874a572b62172ee`. [Mixed SQLite source and SDK evidence](https://github.com/auenkr/cadence-rust/actions/runs/48546851290/artifacts/16407640672)

The compact candidate build and native SIGKILL gate passed at `fa0c4b70f27269b503a148c0bc386ebfeb8c680d`. The ELF SHA256 is `d356972de589ffc1ae5e6f5fb6c9a15f26d65c63faa934ddf1bfa47edc5fcead`; the package SHA256 is `89ada72f989030a3151fdadd9b0a73411f8b7a0d43e4828567a6c2d02dd758ff`. All four processes were killed, both SQLite files kept their inodes, and SDK run `0192f6b3-8971-432f-a9b9-90c4f772fa82` advanced from one completed decision to two. [Candidate package manifest](https://github.com/auenkr/cadence-rust/actions/runs/48545309622/artifacts/16406122253) · [Compact recovery artifact](https://github.com/auenkr/cadence-rust/actions/runs/48545309622/artifacts/16408320948)

## Same-runner SDK performance and disposition

Run [48545340522](https://github.com/auenkr/cadence-rust/actions/runs/48545340522) succeeded at `fa0c4b70f27269b503a148c0bc386ebfeb8c680d`. Both arms used the same SDK benchmark binary SHA256 `af38d1fa5ee75b2e83f66a20433b530a17a1a935f37e5b8751b194216de465ca` on an AMD EPYC 9V74 runner. The Cadence stack shared CPU IDs 0 and 1 and a total of 896 MiB in container caps, with swap disabled. CPU IDs 2 and 3 covered the SDK and sampler. Every cell used new SQLite files on disk-backed ext4, verified WAL on both files before and after the workload, and checked the bundled full-sync default in the running service binary. All 54,400 measured SDK workflows succeeded. The archived evidence matched SHA256 `15d9a7674f24c650752c836ffe80d13609d8ed7e223ca255309ce924b408a3f5`. [Hosted benchmark artifact](https://github.com/auenkr/cadence-rust/actions/runs/48545340522/artifacts/16406639649)

CPU is in milliseconds per completed workflow. History and stack memory are sampled cgroup peaks in MiB. The stack peak is sampled across all four services at the same instant.

| Workload | Pair | Arm in run order | Full / middle wf/s | p99 ms | History / stack CPU ms | History / stack peak MiB |
| --- | ---: | --- | ---: | ---: | ---: | ---: |
| Echo | 1 | Control | 86.74 / 101.13 | 4,288 | 7.35 / 13.17 | 231.00 / 363.96 |
| Echo | 1 | Candidate | 71.39 / 64.22 | 5,283 | 7.20 / 13.13 | 236.91 / 355.73 |
| Echo | 2 | Candidate | 59.53 / 61.47 | 6,830 | 7.94 / 13.91 | 226.93 / 356.84 |
| Echo | 2 | Control | 80.93 / 74.57 | 4,975 | 6.88 / 12.75 | 230.03 / 362.51 |
| Echo | 3 | Control | 99.08 / 109.34 | 4,359 | 6.74 / 12.53 | 235.98 / 370.68 |
| Echo | 3 | Candidate | 98.63 / 98.56 | 3,300 | 6.86 / 12.74 | 242.23 / 366.92 |
| Echo | 4 | Candidate | 76.16 / 72.84 | 4,333 | 7.40 / 13.39 | 236.05 / 364.90 |
| Echo | 4 | Control | 74.30 / 64.16 | 5,114 | 7.18 / 13.12 | 232.96 / 358.81 |
| Activities | 1 | Control | 22.33 / 22.52 | 9,721 | 27.81 / 56.84 | 241.27 / 374.44 |
| Activities | 1 | Candidate | 19.61 / 19.44 | 10,953 | 29.11 / 58.54 | 244.20 / 380.55 |
| Activities | 2 | Candidate | 17.27 / 15.08 | 14,938 | 29.68 / 59.42 | 243.91 / 384.73 |
| Activities | 2 | Control | 22.99 / 23.72 | 9,062 | 28.22 / 58.40 | 243.23 / 384.73 |

| Metric, median paired change | Echo | Activities |
| --- | ---: | ---: |
| Full throughput | −9.08% | −18.53% |
| Middle-half throughput | −13.71% | −25.04% |
| p99 | +3.97% | +38.75% |
| History CPU per completion | +2.43% | +4.93% |
| Stack CPU per completion | +1.82% | +2.36% |
| History peak cgroup memory | +1.94% | +0.75% |
| Stack peak cgroup memory | −1.29% | +0.82% |

Take the median of the per-pair candidate/control percentage changes to reproduce the table. Echo varied substantially between cells. Both activity pairs ran slower with higher History CPU per completion. The new cursor plan reduced measured activity VM steps per timer read by 96.5% in the diagnostic gates, but the paired SDK experiment found no material service gain. It does not isolate a cause for the broader throughput movement. The full-feature benchmark did not complete a measurement and the performance conclusion applies to the compact SQLite build tested here.

Retired the timer SQL and its test from the implementation branch. The exact candidate remains available in `8cfd53ad3` with test formatting in `984c70315`. The separate diagnostic and benchmark branches retain the workflows and pinned refs needed to reproduce the evidence.
