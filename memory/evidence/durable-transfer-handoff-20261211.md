# Durable History transfer queue experiment

The starting master was `f99cb5f9bcf521bf4b4d4520e74b76bcdd1d9cf2`. Its Rust tree `cfe29815aab3dab05b81c2a77f2b0819e584e8b6` matches the terminal SQLite media experiment at `b1a99c65a7d29914e82874ee1e85133b7677628b`. That experiment measured 103–197 durable echoes/s and 22.7–42.7 ten-activity workflows/s on two shared server CPUs. The fastest disk-backed echo cost 8.48 server CPU-ms. The target of 3,899/s gives the server 0.513 CPU-ms per echo. [Media evidence](https://github.com/auenkr/cadence-rust/blob/b1a99c65a7d29914e82874ee1e85133b7677628b/memory/evidence/sqlite-media-wait-20261211.md)

Stock Queue V2 already receives full typed transfer tasks after the execution transaction succeeds. The immediate cache is enabled by default and serves covered reads, with the durable reader behind it. Range advances still run through the shard read level, virtual queue, processor, and existing Matching RPC. Queue completion remains separate from task submission. Moving an offer ahead of the normal processor would require recreating its retry and pending-task tracking, runtime admission, duplicate detection, and failover behavior. The initial measurement counts how often these stages run in stock SDK workloads before deciding where to prototype.

| Run | Head | Result |
| --- | --- | --- |
| [48647487324](https://github.com/auenkr/cadence-rust/actions/runs/48647487324) | `903257cb1795ec21db9bb9e4f4c4f6553599ab08` | Failed before measurement. The packaged standalone History process did not expose the configured Prometheus socket. |
| [48647893720](https://github.com/auenkr/cadence-rust/actions/runs/48647893720) | `50f05db438036baef31b44e8048e1e79a12e9409` | Success. Both throughput and both diagnostic cells passed and recovered the sampled completed SDK history on the same database files. |

The stock checkpoint uses the exact-tree runtime and Go SDK driver from [artifact 16451309840](https://github.com/auenkr/cadence-rust/actions/runs/48640697536/artifacts/16451309840). The workflow verifies source tree IDs, archive hashes, live process hashes, shared server CPU affinity, SQLite WAL/FULL and same-file recovery. [Workflow](../../.github/workflows/transfer-handoff.yml) · [Measurement harness](../../evals/benchmark/transfer-handoff/measure.py)

## Stock measurements

The two untraced cells completed 7,800 workflows with zero errors. The separate traced cells completed 1,350 workflows with zero errors. Each diagnostic count is divided by successful SDK completions in its own cell. The trace includes local task executions that can continue briefly after the last SDK result. Matching AddDecision submissions and successful returns are observed on the History caller side. The ten-activity shape runs five activities in sequence then five concurrently, so the number of decision tasks varies with completion batching. [Stock counters, CPU and latency](durable-transfer-handoff-20261211/baseline-summary.json)

| Workload | Full workflows/s | Middle-half workflows/s | Stack CPU-ms/flow | History CPU-ms/flow | p95 / p99 ms | Peak stack MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Echo | 157.22 | 157.52 | 10.09 | 5.53 | 1367 / 1492 | 384.1 |
| Ten activities | 30.60 | 33.17 | 52.04 | 22.15 | 5992 / 6521 | 404.7 |

| Observed History work per traced workflow | Echo | Ten activities |
| --- | ---: | ---: |
| Transfer cache hits | 2.588 | 8.586 |
| Transfer cache misses (logged) | 0 | 0 |
| New transfer range / stock merge attempts | 2.588 | 8.589 |
| Loaded transfer tasks (all types) | 4.067 | 13.929 |
| Decision AddTask submissions and returned calls | 2.000 | 7.469 |
| RecordDecisionTaskStarted calls received and returned | 2.000 | 7.469 |

A second owner-side cache would duplicate a reader that already handles the steady-state ranges. The activity trace had one advance without a corresponding logged cache hit. Startup, shadows, invalidations, and range changes can require the durable reader independently of the debug miss message. The selected prototype instead extends an existing root virtual slice in place for contiguous universal ranges with bounded, normalized unread progress. It retains the original pending tracker and read requests. It rejects old range IDs, pagination, discontinuities, periodic force append, backpressure and contended locks, leaving those cases to the stock path. It keeps the existing notification path, so a measured reduction would be in slice construction and merging with its associated bookkeeping.

## Prototype checks

| Run | Head | Result |
| --- | --- | --- |
| [48649236766](https://github.com/auenkr/cadence-rust/actions/runs/48649236766) | `1ba10d451e83ae136e35862f1d6c1fa2a83355cd` | Running reverse-order release comparison of stock and in-place ranges on the same binary. |
| [48649245335](https://github.com/auenkr/cadence-rust/actions/runs/48649245335) | `1ba10d451e83ae136e35862f1d6c1fa2a83355cd` | Success. Fresh-target History Clippy and tests passed. |
| [48649497320](https://github.com/auenkr/cadence-rust/actions/runs/48649497320) | `13308f8ce22182208c52cceac328bfc125f746cd` | Success. One Rust History with original Go Frontend, Matching and Worker on durable MySQL. |
| [48650237732](https://github.com/auenkr/cadence-rust/actions/runs/48650237732) | `9142a923e19e73392fab35f67f06084b90e11ccd` | Running the two exact-boundary SIGKILL cases and a live stale-range injection on SQLite. |
| [48650767359](https://github.com/auenkr/cadence-rust/actions/runs/48650767359) | `05b6a353dc396ecf733f702e8c9dcbd9c9a1e6f3` | Superseded by the formatted cache-page prototype. |
| [48650862958](https://github.com/auenkr/cadence-rust/actions/runs/48650862958) | `05b6a353dc396ecf733f702e8c9dcbd9c9a1e6f3` | Hosted formatter check failed. The follow-up applied the formatter's reported line wrapping. |
| [48651154068](https://github.com/auenkr/cadence-rust/actions/runs/48651154068) | `375f789010097838c63ab28fbf5a04f5a5ed07be` | Running the separate covered-cache-page comparison. |
| [48651153439](https://github.com/auenkr/cadence-rust/actions/runs/48651153439) | `375f789010097838c63ab28fbf5a04f5a5ed07be` | Running fresh-target whole-workspace formatting, Clippy and tests. |

The MySQL mixed gate completed five original SDK workflows across carried state, History SIGKILL, graceful restart, MySQL restart, and TCP fallback. The prototype extended a transfer slice seven times. Every History launch had live SHA-256 `5a09af189de4d5eefedef621182eeaaeecf5d8666fbe122dbd0ccd560fa93b4b`. The original Go peer and SDK executable hashes are preserved with the cases. [Live identities and task outcomes](durable-transfer-handoff-20261211/mixed-results.json) · [Hosted artifact](https://github.com/auenkr/cadence-rust/actions/runs/48649497320/artifacts/16457154701)

The ten-activity workflow's original SDK also uses Cadence activity local dispatch when requested and admitted. Those activities skip the transfer task, which explains why the activity-heavy workload can complete ten SDK activities with fewer than ten activity transfers. The transfer load counter includes all transfer types and does not separate activity and close tasks.

The covered-cache-page experiment combines at most 16 contiguous unread ranges under the existing immediate cache's lock. It accepts a read only when the whole range is covered in the same local ownership range and the result fits strictly within the existing page budget, with an additional 128-task bound. It falls back on a full page, a gap, a pagination token, cache invalidation, ownership change, or a due shadow sample. The ordinary reader then performs its existing validation and retry. The variant retains the queue's notification and permit, and keeps task initialization and pending acknowledgments in the same virtual slice. It isolates page coalescing by leaving the tail-reuse switch off in both arms.
