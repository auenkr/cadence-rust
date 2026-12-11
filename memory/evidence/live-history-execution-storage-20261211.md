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

## Hosted live result

Run `48759297646` passed at `6463988cb30d2f166b453d4862783daaa14d5edc`,
Rust tree `d2d6d3291ec671ca71b47fc30210fe24646325b0`. All 5,600 measured
SDK workflows completed with zero failures across the eight cells. The
AMD EPYC 9V74 runner assigned logical CPUs 0 and 1 to the four server
roles and CPUs 2 and 3 to the SDK. All 32 live digest checks matched their
respective files. Both arms retained SQLite event nodes. Each volatile
cell had zero SQLite execution rows, while the controls had 1,281 rows
per echo cell and 281 per ten-activity cell, including warmups.
[Run](https://github.com/auenkr/cadence-rust/actions/runs/48759297646) · [Evidence ZIP](https://github.com/auenkr/cadence-rust/actions/runs/48759297646/artifacts/16511825319)

| Workload and pair | SQLite workflows/s | Volatile workflows/s | SQLite → volatile stack CPU-ms per workflow | SQLite → volatile p99 ms |
| --- | ---: | ---: | ---: | ---: |
| Echo, SQLite first | 137.05 | 181.41 | 10.950 → 9.100 | 1,430 → 1,142 |
| Echo, volatile first | 136.59 | 168.62 | 10.600 → 9.233 | 1,490 → 1,508 |
| Ten activities, SQLite first | 31.75 | 43.59 | 46.900 → 40.500 | 4,683 → 3,377 |
| Ten activities, volatile first | 32.26 | 33.61 | 46.950 → 41.350 | 4,663 → 4,425 |

Echo throughput rose 23–32% and History CPU per completion fell
24–28%. The ten-activity throughput gain varied between 4% and 37% on
the short runs. The fastest echo used 9.10 stack CPU-ms per workflow,
17.7× the entire 0.513 ms two-CPU budget for 3,899 SDK echoes/s. The
other three roles used 5.22 CPU-ms per echo in that cell. The volatile
arm retains the SQL event append and measures the combined effect of
substituting the shard, execution, and task store. Its throughput and
CPU figures describe a diagnostic with process-local state.

The evidence ZIP SHA-256 was
`2f4a2e24afc6f0e397c42475c303b58167f8a864b6aa9644c5f6355fc01a4568`.
The History ELF SHA-256 was
`e834710a9372cfbd9097ba1bc6b1525b14a83b6a883a68c22b560240dd8604ec`,
and all three peers used the compact ELF SHA-256
`8867b7f47225668d63d6f9d445f099006b85bd2506d6fdddc62c01f7b51e4f57`.
[Verified cell results](live-history-execution-storage-20261211.json)

## Final workspace validation

Fresh hosted formatting, uncached workspace Clippy, and workspace tests
passed at `ce4b7149d847682ee9974d9481587f53e8b4f2a6`. The workspace test
step reported 4,099 passed, zero failed, and 45 ignored. The separate
Worker SQL housekeeping test, PostgreSQL pool contention test, and live
Go/Rust Matching metrics comparison also passed. The Rust difference
from the benchmark SHA is confined to the test harness imports.
[Run 48760302983](https://github.com/auenkr/cadence-rust/actions/runs/48760302983) · [Validation logs](https://github.com/auenkr/cadence-rust/actions/runs/48760302983/artifacts/16511553567)
