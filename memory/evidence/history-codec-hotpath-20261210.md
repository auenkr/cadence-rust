# History persistence codec CPU

The two-CPU durable SQLite echo experiment measured 5.010 and 5.026 History CPU-ms per successful SDK workflow. The pinned control for this work is `8073cb8115d218b5b8b147f6dd3daed4af26c8d2`. Its Rust source matches the published low-end experiment except for an unrelated Docker packaging change. [Original measurement](low-end-sqlite-capacity-20261210.md)

Each History append validates event IDs and versions before calling the version-0 ThriftRW batch codec. The old encoder constructs and traverses a temporary `Vec<(i16, Value)>` for every event. The candidate shares one ordered field traversal between the public `HistoryEvent::to_thrift` conversion and the batch writer, which serializes scalar fields and writes nested attribute structs as it visits them. Source comparison confirmed the original IDs and write order of all 47 optional attribute fields. An exact-byte regression test compares both writers on a mixed batch with a zero optional timestamp, a negative version, binary payload, and multiple attribute fields. The existing Go oracle covers Go-generated and empty batch bytes. [Codec](../../rust/crates/cadence-thrift/src/history_blob.rs) · [Go oracle](../../rust/crates/cadence-thrift/tests/go_fixtures.rs)

The relevant mutable-state paths also build a generic Thrift struct for version histories and pending activity rows. The older mutable-state bridge copies buffered event bytes and decodes prior activity data twice on an upsert that overlays an existing row. Those paths are audit observations. The patch changes only event-batch encoding, which is shared by History append, replication batches, and buffered events.

The benchmark borrows the durable SQLite control/candidate workflow and the SIGKILL/reopen gate from harness snapshot `39042c005`. The production SQLite adapter matches the pinned control. The paired harness measures the SDK outside the two CPUs reserved for Cadence and records cgroup deltas around SDK markers, process peak RSS through the end of each cell, and complete SDK results. All four Cadence roles run from the selected image in each cell. Comparisons use fresh disk-backed WAL databases and alternate control/candidate with candidate/control. Performance runs disable perf. Attribution uses the existing stock History profile from the SQLite adapter experiment.

## Hosted runs

| Run | Head | Parameters | Conclusion |
| --- | --- | --- | --- |
| [48510352484](https://github.com/auenkr/cadence-rust/actions/runs/48510352484) | `70c9ef14c4bda4f2b5c9e316eafcbcf8fd0b12d8` | Initial duplicate baseline profile | Cancelled after verifying equivalent stock profile |
| [48510688354](https://github.com/auenkr/cadence-rust/actions/runs/48510688354) | `e719b8f0cb9ecdf1113339922aed7ee9d94890d3` | Hosted Cargo fmt patch, applied at `d1902ca2a` | Success |
| [48510688082](https://github.com/auenkr/cadence-rust/actions/runs/48510688082) | `e719b8f0cb9ecdf1113339922aed7ee9d94890d3` | Unprofiled echo c128, 2 × 6,000 per arm, 200 warmups per cell | Success |
| [48510961387](https://github.com/auenkr/cadence-rust/actions/runs/48510961387) | `2362c942596f342ff82728de2f6174580c4ac62a` | Unprofiled 10-activity SDK shape c128, 2 × 1,600 per arm, 80 warmups per cell | Success |
| [48510960673](https://github.com/auenkr/cadence-rust/actions/runs/48510960673) | `2362c942596f342ff82728de2f6174580c4ac62a` | Initial workspace validation, superseded by corrected test imports | Cancelled |
| [48510961375](https://github.com/auenkr/cadence-rust/actions/runs/48510961375) | `2362c942596f342ff82728de2f6174580c4ac62a` | All Rust services SIGKILL and SQLite reopen on the same files | Success |
| [48510960846](https://github.com/auenkr/cadence-rust/actions/runs/48510960846) | `2362c942596f342ff82728de2f6174580c4ac62a` | Reopen the pinned v0.5.0 SQLite database and resume its SDK run | Success |
| [48510961663](https://github.com/auenkr/cadence-rust/actions/runs/48510961663) | `2362c942596f342ff82728de2f6174580c4ac62a` | Standalone Rust History with Go Frontend, Matching, and Worker, MySQL and History restart | Success |
| [48510960820](https://github.com/auenkr/cadence-rust/actions/runs/48510960820) | `2362c942596f342ff82728de2f6174580c4ac62a` | Go → Rust → Go History with shared MySQL persistence and SDK runs | Success |
| [48511350527](https://github.com/auenkr/cadence-rust/actions/runs/48511350527) | `90d46b828f5420019934a3275cba14a891ea7396` | Initial codec measurement and hosted formatting | Formatting passed. Codec benchmark compilation failed. |
| [48511737976](https://github.com/auenkr/cadence-rust/actions/runs/48511737976) | `f6d74a5db1363be1f2e37fe92e62d2e0ee2d3af5` | Codec CPU and formatting after correcting test and benchmark imports | Success |
| [48511737711](https://github.com/auenkr/cadence-rust/actions/runs/48511737711) | `f6d74a5db1363be1f2e37fe92e62d2e0ee2d3af5` | Formatting, uncached Clippy, and then workspace tests on corrected checks | Success |

The echo run predates the hosted formatting commit and contains the same encoder logic. The test import correction at `f6d74a5db` only affects test and benchmark code. The codec benchmark compares the old generic event writer, the streaming writer, and the shared decoder. It checks byte equality before timing. Its single-thread scheduler-runtime measurement covers three- and seven-event completion batches with 1 KiB result payloads and four alternating pairs. These are representative codec costs. Production call frequencies and representation sizes determine their effect on History CPU.

The fresh workspace run used a dedicated runner target with the cache disabled. Clippy with warnings denied exited 0, followed by workspace tests with 4,093 passed, zero failed, and 45 ignored. The exact-byte streaming regression and Go ThriftRW blob fixtures both passed. The subsequent integration checks also passed. [Workspace logs](https://github.com/auenkr/cadence-rust/actions/runs/48511737711/artifacts/16387209548)

## Batch measurements

The four pairs ran 50,000 batches per cell on one logical CPU on an AMD EPYC 9V74, using Rust 1.100.1. Old and new bytes matched for both fixtures, and both decoded to the original event values. CPU columns show the minimum and maximum per-batch CPU across cells. The saving is computed within each pair. [Raw run artifact](https://github.com/auenkr/cadence-rust/actions/runs/48511737976/artifacts/16385648633) · [Raw measurement](history-codec-hotpath-measurement-20261210.txt)

| Fixture | Encoded bytes | Generic encoder µs | Streaming encoder µs | Paired reduction | Shared decode µs |
| --- | ---: | ---: | ---: | ---: | ---: |
| 3-event echo-sized batch | 2,345 | 0.760–0.820 | 0.440–0.460 | 39.5–43.9% | 4.180–4.340 |
| 7-event activity-sized batch | 6,881 | 1.680–1.731 | 1.000–1.020 | 40.5–42.2% | 9.460–9.952 |

The benchmark executable SHA256 is `aad827254439abbd2d59cdc2167bdcde52cb05e16231b68c718e5d3269c3b49f`. The downloaded archive matches the registered artifact digest `31fe5d566e360e0480323b3efe060e423150666f8c9c01d2ea2f2e665aab263b`. The elapsed wall-clock samples agree with the thread CPU measurements to within 2.1% across cells. A workflow with six appends of the echo-sized batch would save 1.8–2.2 µs under these measurements, about 0.04% of a 5.02 CPU-ms History budget. The six append count comes from the MySQL echo trace, so this is an order-of-magnitude comparison across experiments. [Append frequency](history-mysql-sql-20261209.md)

## Hosted History attribution

The existing SQLite adapter experiment captured 8,427 perf samples in the stock control cell with 6,000 successful SDK echo workflows. Use its stock arm only for this attribution. Its control `f60a9e220aa2bd621dbd62e98df57c8abe15e9bd` has identical `rust`, `go`, and `go-overlay` trees to `8073cb811`. History SHA256 was `230a7d645573e28dfcadf65272b2ad999f0f70285c2c7558c2ff899ced9a7325`, and the SDK driver SHA256 was `82c24d811f95644ca5680f2c615ef6058f505449da447d3ba8c666102b237277`. The Intel Xeon 6975P-C runner used stack CPUs 0 and 1 and SDK CPUs 2 and 3. History used 6.664 CPU-ms per completion during this recorder-on cell. The downloaded archive matches the registered artifact digest `0b3426f0fde677a93663b9e3eda52d89964b972bd25b369ad86727175d909ae5`. [Profile run](https://github.com/auenkr/cadence-rust/actions/runs/48509178537) · [Folded stack artifact](https://github.com/auenkr/cadence-rust/actions/runs/48509178537/artifacts/16391581977)

Count each line of `paired-benchmark/profile-00-control-c128.folded` once per bucket when a matching frame is present and sum the trailing perf weights. The denominator is 108,760,171,499. Buckets overlap. Runtime inlined into other frames can escape a named bucket.

| Frames present in stack | Inclusive weight | Share |
| --- | ---: | ---: |
| `cadence_thrift::history_blob::encode` | 375,876,192 | 0.346% |
| `HistoryEvent as cadence_thrift::value::ToThrift` | 213,325,399 | 0.196% |
| `history_blob::decode` or `HistoryEvent as FromThrift` | 0 | 0.000% |
| `cadence_history::execution::mutable_state_bridge::` | 55,646,759 | 0.051% |
| Execution, activity, child, timer and version-history converters | 249,612,299 | 0.230% |
| Any of `history_blob::`, `value::{read,write}_{struct,value}`, `sqlblobs::`, `mutable_state_bridge::`, or version-history conversion | 2,162,457,404 | 1.988% |
| `sqlite3_step` | 20,636,927,611 | 18.975% |

Assigning the entire named encode bucket to the optimization would account for about 0.023 CPU-ms per completion in that profile. The broader named codec union, including SQL task codecs, represents about 0.132 CPU-ms per completion. These are weighted estimates for the visible stacks in the recorder-on experiment. They provide scale for interpreting the smaller batch savings and bound what the sampled named work could explain.

## Two-CPU echo comparison

All four cells completed 24,000 of 24,000 measured workflows with zero errors. The same Intel Xeon 6975P-C runner used stack CPUs 0 and 1, SDK CPUs 2 and 3, and ext4-backed WAL files. History recorded zero CPU quota throttling in both arms. [Echo artifact](https://github.com/auenkr/cadence-rust/actions/runs/48510688082/artifacts/16397643698) · [Echo summary](history-codec-hotpath-20261210/echo.json)

| Pair | Arm | Workflows/s | Middle-half workflows/s | p99 ms | History CPU-ms / success | History RSS MiB | Peak stack MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Control | 187.52 | 184.93 | 1,186 | 4.886 | 176.12 | 358.33 |
| 1 | Streaming | 187.90 | 183.83 | 1,126 | 4.834 | 182.06 | 370.26 |
| 2 | Streaming | 188.29 | 184.74 | 1,329 | 4.913 | 180.37 | 364.43 |
| 2 | Control | 186.64 | 183.36 | 1,202 | 4.942 | 177.52 | 363.90 |

Streaming changed full-window throughput by +0.20% and +0.89%, p99 by −5.01% and +10.55%, and History CPU per success by −1.07% and −0.58%. The middle-half throughput changed direction and History peak RSS rose 2.85–5.94 MiB. These pairs leave a service-level throughput gain unconfirmed. The archive SHA256 matched the registered digest `16f9e32669a1364d204924642e9b5ad8b97d492c2b909a6026067ed95a96800c`.

## Two-CPU activity comparison

The SDK ran five sequential and five parallel activities per workflow. The four cells completed 6,400 of 6,400 measured workflows with zero errors. The runner was Intel Xeon 6975P-C with stack CPUs 0 and 1, SDK CPUs 2 and 3, ext4-backed WAL files, and zero History CPU quota throttling. Throughput covers the full SDK measurement window. History RSS is process peak RSS through the end of the cell, and stack memory is the simultaneous sampled cgroup peak across the four roles. [Activity artifact](https://github.com/auenkr/cadence-rust/actions/runs/48510961387/artifacts/16396262297) · [Activity summary](history-codec-hotpath-20261210/activities.json)

| Pair | Arm | Workflows/s | Middle-half workflows/s | p99 ms | History CPU-ms / success | History RSS MiB | Peak stack MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Control | 41.40 | 42.13 | 4,902 | 19.394 | 189.18 | 389.88 |
| 1 | Streaming | 41.02 | 42.74 | 4,706 | 19.199 | 188.51 | 384.55 |
| 2 | Streaming | 41.34 | 41.84 | 5,414 | 18.825 | 190.91 | 392.58 |
| 2 | Control | 41.83 | 42.86 | 5,520 | 18.694 | 189.30 | 388.34 |

Streaming changed full-window throughput by −0.92% and −1.17%, p99 by −4.01% and −1.91%, and History CPU per success by −1.01% and +0.70%. The direction of the History CPU difference changed when the arm order reversed. These pairs show similar service cost and throughput for the activity workload.

## Paired benchmark binary identities

Both shape runs produced identical binary checksums within each arm across the two workflow heads. The warmed and measured cells used the same Go SDK benchmark driver built with Go 1.26.2 and Cadence Go SDK v1.4.0-rc.3.

| Executable | Control SHA256 | Streaming SHA256 |
| --- | --- | --- |
| Rust server | `a00132b43bf2500110ff2af900a51619417307dfed08ce7823af6cd93b98d1ae` | `ed1e65111cfecd404741633181aa910c3b63a3eb50070115430712dd7ccc2be1` |
| Rust History | `240a9c343d853cc598f94b068c68f4682a052eb09ed467a4bd33d024dae1f132` | `39b4751124d6ca3168cc9ff405342d7982dce9ab200a75f25f7b73fcb91d0c76` |
| Rust Worker | `9dfe36b9c659231ad57bf8bceeb7929d83daf1d36ee17afa1a9c17a521fe7ec7` | `32e2175168bc307af722e83df2899e18dec1ae92a6839ff15d3e94aa4ddcca1b` |
| Go SDK benchmark driver | `82c24d811f95644ca5680f2c615ef6058f505449da447d3ba8c666102b237277` | Same binary |

The activity archive SHA256 matched the registered digest `b0b6f67cc788820422c106fc5e10c1b4e36d7ac3f8ccf9a5bc1f34459ad9c49c`.

## Persistence compatibility

Both SQLite gates resumed the exact SDK run and advanced from one to two completed decisions. The workflow and visibility database file identities survived each restart. The crash gate killed four candidate processes and recovered run `148d24dc-4c10-4e6b-95dc-df2965516404`. The upgrade gate reopened the v0.5.0 database and recovered run `b70af858-2821-4668-b803-bfa5f42abed3`. The same Go SDK v1.4.0-rc.3 signal-counter driver ran in both gates. [SIGKILL artifact](https://github.com/auenkr/cadence-rust/actions/runs/48510961375/artifacts/16387176598) · [Upgrade artifact](https://github.com/auenkr/cadence-rust/actions/runs/48510960846/artifacts/16387107161)

Rust History with Go Frontend, Matching, and Worker recovered five seeded SDK workflows across SIGKILL, graceful History restart, MySQL restart, and TCP fallback. Each phase verified one activity and one workflow completion on its original run. The Go server source was `1942827eba428917911824b8b701d0ff9861fb73` and MySQL 8.0.46 retained durability settings `1/1/1`. [Mixed Go artifact](https://github.com/auenkr/cadence-rust/actions/runs/48510961663/artifacts/16386337155)

The Go → Rust → Go History swap passed 47 of 47 checks on one shared MySQL database, then switched to Rust again for the final readback. The history dumps from the Go and Rust phases contained the same 36 completed workflows and no differences. The launched History checksum matched the SQLite gates' build. The Go SDK swap driver SHA256 is `349c702d47e9a3f11d9a437522d34bf3437c5406e9a08ea4c3dc24539e5ca10d`. [Swap artifact](https://github.com/auenkr/cadence-rust/actions/runs/48510960820/artifacts/16387795462)

| Binary | SHA256 |
| --- | --- |
| SQLite gates Rust server | `cd47e6e04c2d9fad7b3d2c41f47fc06f10cfeec96df04b709da08e38a4d08ac8` |
| SQLite gates Rust History | `3752de0b30433b0edc678352998dea5583430d4b8553009c5fb58a34f5170275` |
| SQLite gates Rust Worker | `ad6ba359c6521cb098f58dea4d61c0d7ff22e14cd35f831b8072b73287275625` |
| SQLite gates Go SDK signal-counter | `8edce2091c9fdf542117db3908a7f471577bc35d7c3d72bbf7453ed2eb12f273` |
| v0.5.0 Rust History | `2b73ba69ce48a175abb8f17cd41cb5dda6b1307c00c7133f9e521bdd10730e2e` |
| Mixed gate Rust History | `4b0abaa702b45dee6a7d3ec0a00c3402ca8aae38ab58118e83424484a83e169a` |
| Mixed gate Go server | `66a1cedb2e587e9ef6effe55e70fbf447d5719435d37f70bc9432c6dd779c909` |
| Mixed gate Go SDK driver | `38e045f861f00ff2564b8beadacbfc049215a5b93e052152f4fb0e320fed7e51` |

## Reproduction

Reproduce either recorder-off shape with the corresponding workflow head and the following dispatch, adjusting the three workload inputs from the table.

```sh
gh workflow run frontend-matching-benchmark.yml --ref t3/history-codec-hotpath \
  -f database=sqlite-compare -f trace_decision=low-end-sql -f rust_services=all \
  -f service=all -f profile=0 -f control_ref=8073cb8115d218b5b8b147f6dd3daed4af26c8d2 \
  -f repetitions=2 -f concurrency=128 -f requests=6000 -f warmup=200 \
  -f shape=echo -f mysql_args=none -f fresh_build=true
gh workflow run rust-ci.yml --ref t3/history-codec-hotpath -f package=cadence-thrift \
  -f history_blob_measurement=true
```
