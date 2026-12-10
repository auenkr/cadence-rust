# Durable History transfer queue experiment

The starting master was `f99cb5f9bcf521bf4b4d4520e74b76bcdd1d9cf2`. Its Rust tree `cfe29815aab3dab05b81c2a77f2b0819e584e8b6` matches the terminal SQLite media experiment at `b1a99c65a7d29914e82874ee1e85133b7677628b`. That experiment measured 103–197 durable echoes/s and 22.7–42.7 ten-activity workflows/s on two shared server CPUs. The fastest disk-backed echo cost 8.48 server CPU-ms. The target of 3,899/s gives the server 0.513 CPU-ms per echo. [Media evidence](https://github.com/auenkr/cadence-rust/blob/b1a99c65a7d29914e82874ee1e85133b7677628b/memory/evidence/sqlite-media-wait-20261211.md)

Stock Queue V2 already receives full typed transfer tasks after the execution transaction succeeds. The immediate cache is enabled by default and serves covered reads, with the durable reader behind it. Range advances still run through the shard read level, virtual queue, processor, and existing Matching RPC. Queue completion remains separate from task submission. Moving an offer ahead of the normal processor would require recreating its retry and pending-task tracking, runtime admission, duplicate detection, and failover behavior. The initial measurement counts how often these stages run in stock SDK workloads before deciding where to prototype.

| Run | Head | Result |
| --- | --- | --- |
| [48647487324](https://github.com/auenkr/cadence-rust/actions/runs/48647487324) | `903257cb1795ec21db9bb9e4f4c4f6553599ab08` | Failed before measurement. The packaged standalone History process did not expose the configured Prometheus socket. |
| [48647893720](https://github.com/auenkr/cadence-rust/actions/runs/48647893720) | `50f05db438036baef31b44e8048e1e79a12e9409` | Running. Uses existing queue and RPC traces in diagnostic cells, with tracing disabled for CPU and throughput measurements. |

The stock checkpoint uses the exact-tree runtime and Go SDK driver from [artifact 16451309840](https://github.com/auenkr/cadence-rust/actions/runs/48640697536/artifacts/16451309840). The workflow verifies source tree IDs, archive hashes, live process hashes, shared server CPU affinity, SQLite WAL/FULL and same-file recovery. [Workflow](../../.github/workflows/transfer-handoff.yml) · [Measurement harness](../../evals/benchmark/transfer-handoff/measure.py)
