# Live History execution storage diagnostic

The closeout for the durable deployment, including the SDK, mixed-peer,
restart, and package gates, is recorded in the
[performance closeout](performance-closeout-20261211.md). The live storage
diagnostic uses a separate evaluation branch.

## Shard checkpoint replay

The real History engine now drives the production shard-row adapters in the
replay. The test acquires and advances a shard lease, persists a queue
checkpoint through the production adapter, and confirms that a new owner
reloads the checkpoint. It exercises a stale checkpoint update and compares
the remaining task IDs after the handoff. The transfer and timer tests cover
ordering, continuations, and range completion against SQLite.
[Shard lease](live-shard-lease-replay-20261211.md) · [Transfer queue](live-transfer-queue-replay-20261211.md) · [Timer queue](live-timer-queue-replay-20261211.md)

Fresh hosted formatting, Clippy, and History tests passed at
`7f81d202d44ef29b6fbbfd38df5786973159a74a`. The suite reported 1,007 tests
passed, zero failed, and one ignored. The PostgreSQL pool contention check
also passed. The replay's shard row is process-local, so the handoff test
establishes lease behavior within the fixture.
[Run 48757316998](https://github.com/auenkr/cadence-rust/actions/runs/48757316998) · [Test logs](https://github.com/auenkr/cadence-rust/actions/runs/48757316998/artifacts/16510910181)

## Live benchmark protocol

Both arms run the original Go SDK against Rust Frontend, Matching, History,
and Worker on two server logical CPUs, with separate SDK CPUs. Both start from
fresh SQLite workflow and visibility files and use the same History ELF. The
volatile arm substitutes the process-local store for History's shard,
execution, and task rows. History event nodes, Matching, and visibility still
use SQLite. Losing History's memory loses the substituted rows. The result
can measure their effect on observed throughput and CPU cost under load.

The workload uses 1 KiB payloads, concurrency 128, and stickiness disabled.
Two pairs per shape reverse the arm order. The SDK markers delimit the CPU
measurement, before the driver's tail-history collection. Each cell verifies
loaded executable digests, zero SDK failures, SQLite WAL, and the presence
of History event nodes. The control must have SQL execution rows and the
volatile arm must have zero.
[Benchmark runner](../../evals/benchmark/history-volatile/run.py) · [Actions workflow](../../.github/workflows/history-volatile-execution.yml)
