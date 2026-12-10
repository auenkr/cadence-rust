# History persistence codec CPU

The two-CPU durable SQLite echo experiment measured 5.010 and 5.026 History CPU-ms per successful SDK workflow. The pinned control for this work is `8073cb8115d218b5b8b147f6dd3daed4af26c8d2`. Its Rust source matches the published low-end experiment except for an unrelated Docker packaging change. [Original measurement](low-end-sqlite-capacity-20261210.md)

Each History append validates event IDs and versions before calling the version-0 ThriftRW batch codec. The old encoder constructs and traverses a temporary `Vec<(i16, Value)>` for every event. The candidate shares one ordered field traversal between the public `HistoryEvent::to_thrift` conversion and the batch writer, which serializes scalar fields and writes nested attribute structs as it visits them. Source comparison confirmed the original IDs and write order of all 47 optional attribute fields. An exact-byte regression test compares both writers on a mixed batch with a zero optional timestamp, a negative version, binary payload, and multiple attribute fields. The existing Go oracle covers Go-generated and empty batch bytes. [Codec](../../rust/crates/cadence-thrift/src/history_blob.rs) · [Go oracle](../../rust/crates/cadence-thrift/tests/go_fixtures.rs)

The relevant mutable-state paths also build a generic Thrift struct for version histories and pending activity rows. The older mutable-state bridge copies buffered event bytes and decodes prior activity data twice on an upsert that overlays an existing row. Those paths are audit observations. The patch changes only event-batch encoding, which is shared by History append, replication batches, and buffered events.

The benchmark borrows the durable SQLite control/candidate workflow and the SIGKILL/reopen gate from harness snapshot `39042c005`. The production SQLite adapter matches the pinned control. The paired harness measures the SDK outside the two CPUs reserved for Cadence and records cgroup deltas around SDK markers, process peak RSS through the end of each cell, and complete SDK results. All four Cadence roles run from the selected image in each cell. Comparisons use fresh disk-backed WAL databases and alternate control/candidate with candidate/control. Performance runs disable perf. A separate baseline diagnostic runs perf for both copies of the pinned baseline.

## Hosted runs

| Run | Head | Parameters | Conclusion |
| --- | --- | --- | --- |
| [48510352484](https://github.com/auenkr/cadence-rust/actions/runs/48510352484) | `70c9ef14c4bda4f2b5c9e316eafcbcf8fd0b12d8` | Identical baseline twice, History perf, echo c128, 6,000 measured per cell | Pending |
| [48510688354](https://github.com/auenkr/cadence-rust/actions/runs/48510688354) | `e719b8f0cb9ecdf1113339922aed7ee9d94890d3` | Hosted Cargo fmt patch, applied at `d1902ca2a` | Success |
| [48510688082](https://github.com/auenkr/cadence-rust/actions/runs/48510688082) | `e719b8f0cb9ecdf1113339922aed7ee9d94890d3` | Unprofiled echo c128, 2 × 6,000 per arm, 200 warmups per cell | Pending |
| [48510961387](https://github.com/auenkr/cadence-rust/actions/runs/48510961387) | `2362c942596f342ff82728de2f6174580c4ac62a` | Unprofiled 10-activity SDK shape c128, 2 × 1,600 per arm, 80 warmups per cell | Pending |
| [48510960673](https://github.com/auenkr/cadence-rust/actions/runs/48510960673) | `2362c942596f342ff82728de2f6174580c4ac62a` | Initial workspace validation, superseded by corrected test imports | Cancelled |
| [48510961375](https://github.com/auenkr/cadence-rust/actions/runs/48510961375) | `2362c942596f342ff82728de2f6174580c4ac62a` | All Rust services SIGKILL and SQLite reopen on the same files | Pending |
| [48510960846](https://github.com/auenkr/cadence-rust/actions/runs/48510960846) | `2362c942596f342ff82728de2f6174580c4ac62a` | Reopen the pinned v0.5.0 SQLite database and resume its SDK run | Pending |
| [48510961663](https://github.com/auenkr/cadence-rust/actions/runs/48510961663) | `2362c942596f342ff82728de2f6174580c4ac62a` | Standalone Rust History with Go Frontend, Matching, and Worker, MySQL and History restart | Pending |
| [48510960820](https://github.com/auenkr/cadence-rust/actions/runs/48510960820) | `2362c942596f342ff82728de2f6174580c4ac62a` | Go → Rust → Go History with shared MySQL persistence and SDK runs | Pending |
| [48511350527](https://github.com/auenkr/cadence-rust/actions/runs/48511350527) | `90d46b828f5420019934a3275cba14a891ea7396` | Initial codec measurement and hosted formatting | Formatting passed. Codec benchmark compilation failed. |
| [48511737976](https://github.com/auenkr/cadence-rust/actions/runs/48511737976) | `f6d74a5db1363be1f2e37fe92e62d2e0ee2d3af5` | Codec CPU and formatting after correcting test and benchmark imports | Success |
| [48511737711](https://github.com/auenkr/cadence-rust/actions/runs/48511737711) | `f6d74a5db1363be1f2e37fe92e62d2e0ee2d3af5` | Formatting, uncached Clippy, and then workspace tests on corrected checks | Pending |

The echo run predates the hosted formatting commit and contains the same encoder logic. The test import correction at `f6d74a5db` only affects test and benchmark code. The codec benchmark compares the old generic event writer, the streaming writer, and the shared decoder. It checks byte equality before timing. Its single-thread scheduler-runtime measurement covers three- and seven-event completion batches with 1 KiB result payloads and four alternating pairs. These are representative codec costs. Production call frequencies and representation sizes determine their effect on History CPU.

## Batch measurements

The four pairs ran 50,000 batches per cell on one logical CPU on an AMD EPYC 9V74, using Rust 1.100.1. Old and new bytes matched for both fixtures, and both decoded to the original event values. CPU columns show the minimum and maximum per-batch CPU across cells. The saving is computed within each pair. [Raw run artifact](https://github.com/auenkr/cadence-rust/actions/runs/48511737976/artifacts/16385648633) · [Raw measurement](history-codec-hotpath-measurement-20261210.txt)

| Fixture | Encoded bytes | Generic encoder µs | Streaming encoder µs | Paired reduction | Shared decode µs |
| --- | ---: | ---: | ---: | ---: | ---: |
| 3-event echo-sized batch | 2,345 | 0.760–0.820 | 0.440–0.460 | 39.5–43.9% | 4.180–4.340 |
| 7-event activity-sized batch | 6,881 | 1.680–1.731 | 1.000–1.020 | 40.5–42.2% | 9.460–9.952 |

The benchmark executable SHA256 is `aad827254439abbd2d59cdc2167bdcde52cb05e16231b68c718e5d3269c3b49f`. The artifact digest is `31fe5d566e360e0480323b3efe060e423150666f8c9c01d2ea2f2e665aab263b`. The elapsed wall-clock samples agree with the thread CPU measurements to within 2.1% across cells. A workflow with six appends of the echo-sized batch would save 1.8–2.2 µs under these measurements, about 0.04% of a 5.02 CPU-ms History budget. The six append count comes from the MySQL echo trace, so this is an order-of-magnitude comparison across experiments. [Append frequency](history-mysql-sql-20261209.md)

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
