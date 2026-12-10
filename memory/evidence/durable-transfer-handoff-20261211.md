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
| [48649245335](https://github.com/auenkr/cadence-rust/actions/runs/48649245335) | `1ba10d451e83ae136e35862f1d6c1fa2a83355cd` | Running fresh-target History Clippy and tests. |
