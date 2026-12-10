# Two-CPU all-Rust MySQL runtime comparison

Baseline is the Rust tree at `9b0e288eced84f32199c65b0ff5f89f1707a8d7a`. The comparison uses one image for all four Rust services in both arms and the existing closed-loop Go SDK echo driver over TChannel. Each arm gets a fresh MySQL 8.0 database. Both use TCP and stock durability (`innodb_flush_log_at_trx_commit=1`, `sync_binlog=1`, `log_bin=1`). The existing equal-budget PostgreSQL/MySQL run 48450900247 remains a separate experiment.

The four service containers and MySQL share exactly two eligible logical CPUs. Services can use both CPUs, and MySQL retains its 1.5-CPU quota. The memory caps are 192 MiB each for Frontend and Matching, 384 MiB for History, 128 MiB for Worker and 1,024 MiB for MySQL. These caps total 1,920 MiB, with zero container swap. The collector verifies each kernel cgroup's effective CPU mask, CPU and memory limits, and lack of OOM events. System processes and the Docker daemon are outside this accounting. The SDK driver and collector run on the remaining eligible CPUs. The driver has separate whole-process peak RSS and CPU accounting.

The treatment sets the existing `TOKIO_WORKER_THREADS=1` environment variable for each Cadence service. The baseline lets Tokio use available parallelism. Both arms retain the existing History blocking pool, queue limits, database pool configuration, RPC settings and transaction paths. The [earlier two-worker History experiment](perf-history-sql-blocking-20261124.md) changed runner hardware between arms, which left the worker-count effect unresolved. The [startup profiles](perf-history-bootmem-20261125.md) found on-demand queue and cache allocations, which favors testing scheduler contention before modifying backpressure. The [connection pool](mysql-pool-churn-20261209.md), [row projection](history-mysql-current-run-projection.md), [socket](history-mysql-unix-socket-recovery.md), and [commit-boundary audit](history-mysql-durable-write-bound.md) bound what this scheduling experiment can affect.

```sh
gh workflow run frontend-matching-benchmark.yml --ref t3/low-end-throughput-memory \
  -f service=all -f trace_decision=low-end-runtime -f rust_services=frontend,matching,history,worker \
  -f database=mysql -f mysql_args=none -f shape=echo -f concurrency=128 \
  -f requests=6000 -f warmup=200 -f repetitions=3 -f fresh_build=true
```

Full-window and middle-half successful workflows per second, p95/p99 latency and failures come from the SDK. CPU per success comes from cumulative cgroup CPU deltas over the synchronized measurement window. The stack memory peak is the maximum observed sum of the five cgroups' memory charges at one sample and includes their charged file pages and kernel memory. Per-process RSS is sampled in that window, alongside the kernel's lifetime high-water mark and peak observed thread counts. Independent process or container peaks have different timestamps. Raw reports retain the configuration, cgroup memory events, MySQL session types and status counters, and binary SHA256s.

## Hosted evidence

| Run | Head | Scope | Conclusion |
| --- | --- | --- | --- |
| [48459862965](https://github.com/auenkr/cadence-rust/actions/runs/48459862965) | `ee30505d7b9f228f50f60a61c9c4e827b264127d` | Fresh uncached optimized image and six-cell c128 comparison | Success, 36,000 workflows |
| [48460714484](https://github.com/auenkr/cadence-rust/actions/runs/48460714484) | `7374b2f63b39f033113973ce4eee6465c523d601` | Fresh MySQL mixed SDK gate with Go Worker, two Rust History hosts, the one-worker override, and database and service recovery | Success, 476 checks |
| [48460714497](https://github.com/auenkr/cadence-rust/actions/runs/48460714497) | `7374b2f63b39f033113973ce4eee6465c523d601` | Fresh uncached workspace formatting, Clippy and tests | Formatting and Clippy passed. Cancelled during tests after the repeat passed. |
| [48465857594](https://github.com/auenkr/cadence-rust/actions/runs/48465857594) | `bde9f395c7ab38e82bdd30237d6c2730493295a9` | Independent fresh workspace repeat on the identical Rust tree | Success, 4,092 passed and 45 ignored across 59 suites. [Workspace logs](https://github.com/auenkr/cadence-rust/actions/runs/48465857594/artifacts/16364108636) |

The compatibility gate tests the Tokio setting separately from CPU affinity and memory caps. It kills both History hosts, restarts MySQL, loses the primary History host, and kills Matching and Frontend while the SDK checks in-flight work. The image comparison exercises the Rust Worker. The mixed stack uses the Go Worker to check interoperation.

The mixed-gate artifact records `TOKIO_WORKER_THREADS=1`, exit 0, 476 checks with zero failures, and successful recovery after all five faults. The built and launched SHA256 values match. Frontend and Matching used `38d513aba70ce79a105f851f1e17b12de811f6b93b7d9d373036470bbf164467`. History used `2b2499c4c02c095a104879051f3cdba5896234a20ce3db7dbb8a2b7461cdc0e4`. [Mixed gate artifact](https://github.com/auenkr/cadence-rust/actions/runs/48460714484/artifacts/16361054397)

## Measured result

One standard Ubuntu 26.04 runner with AMD EPYC 9V74, four logical CPUs and 15 GiB hosted all six cells. CPUs 0 and 1 were eligible for the five application and database containers, and CPUs 2 and 3 hosted the SDK and sampler. Each cell includes 200 successful warmups and 6,000 successful measured workflows with zero failures. The same workload and payload ran in each arm with fresh databases and SDK-generated workflow IDs. The artifact check matched every resolved Compose setting except the four treatment environment variables. It verified alternating measured command order, distinct MySQL volumes and containers, shared image IDs, CPU masks, memory caps, zero OOM events, durability and TCP sessions, SDK percentiles, cgroup CPU deltas and all teardowns. The [committed extraction](low-end-mysql-runtime-20261210.json) matched the hosted JSON byte for byte, SHA256 `38ef39829b5ad7a163e709518b1abdcb920ce8a3014bab7e6e1ac554ded8b893`. [Raw benchmark artifact](https://github.com/auenkr/cadence-rust/actions/runs/48459862965/artifacts/16365622622)

| Pair and execution order | Full / middle workflows/s | p95 / p99 ms | MySQL / History / total CPU-ms per success | Stack peak MiB | History / MySQL peak RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 baseline | 38.99 / 37.83 | 6,122 / 8,182 | 18.40 / 13.74 / 39.32 | 1,284.2 | 163.9 / 605.5 |
| 1 one worker | 40.83 / 40.82 | 5,102 / 5,955 | 18.48 / 12.08 / 37.24 | 1,274.6 | 159.8 / 602.6 |
| 2 one worker | 40.28 / 40.60 | 5,496 / 6,274 | 18.42 / 12.12 / 37.00 | 1,289.2 | 160.6 / 603.8 |
| 2 baseline | 44.35 / 41.32 | 4,418 / 5,556 | 18.92 / 11.93 / 38.02 | 1,289.7 | 163.0 / 601.3 |
| 3 baseline | 37.09 / 36.80 | 6,017 / 6,935 | 18.64 / 12.99 / 38.55 | 1,286.5 | 160.9 / 604.8 |
| 3 one worker | 41.43 / 42.84 | 4,778 / 5,757 | 18.83 / 12.06 / 37.43 | 1,278.5 | 163.7 / 602.1 |

The baseline medians were 38.99 full-window and 37.83 middle-half workflows/s. One worker cut total CPU per completion in every pair by 2.7% to 5.3%, with lower Frontend and Matching CPU in all three. Paired middle-half throughput changed by +7.9%, −1.7%, and +16.4%. p99 improved 27.2% and 17.0% in pairs 1 and 3, and regressed 12.9% in the reversed pair. Stack footprint fell by 0.6–9.6 MiB. History and Matching RSS rose in at least one pair. The throughput, tails and memory data support retaining the setting as a benchmark experiment.

Per-process measured peak RSS across the six cells was 63–65 MiB for Frontend, 54–66 MiB for Matching, 159–164 MiB for History, 79–81 MiB for Worker and 601–606 MiB for MySQL. The SDK used 36–38 MiB peak RSS and 13–14 CPU-s for its full invocation. MySQL reached its 1,024 MiB memory cap in every cell, with 322–367 `memory.events max` hits and no OOM events. Its independently sampled anonymous and file peaks were about 568–571 and 459–462 MiB. MySQL had zero CPU-throttled quota periods. Frontend and Matching use the same executable. A shared page can appear in multiple process RSS values while the kernel charges it to a single cgroup, so per-process RSS and cgroup charges use different accounting bases.

| Optimized executable | SHA256 |
| --- | --- |
| Frontend and Matching | `a00132b43bf2500110ff2af900a51619417307dfed08ce7823af6cd93b98d1ae` |
| History | `240a9c343d853cc598f94b068c68f4682a052eb09ed467a4bd33d024dae1f132` |
| Worker | `9dfe36b9c659231ad57bf8bceeb7929d83daf1d36ee17afa1a9c17a521fe7ec7` |
| SDK driver | `b230515c78ee4dcacad99ab3c3bba4ea8da29b9d566f80a028a4bff850fe6aa7` |

## Throughput limit and next implementation

MySQL accounted for 47–50% of baseline cgroup CPU, with 18.40–18.92 CPU-ms per completion. All five cgroups together used 38.55 median CPU-ms per completion. Keeping that CPU cost and supplying two fully utilized cores yields a conditional ceiling of about 51.9 workflows/s, 1.33× the observed baseline median. At 100× that median, the budget would be 0.513 total CPU-ms per completion, about 75× below the observed median. Database work and History dominate that budget. MySQL averaged roughly 70 prepared executions, 32 prepares, 4.1 newly accepted connections and 8.4 explicit commits per start in both arms. These counters include warmup, post-measurement history reads and background work. The CPU and operation counts favor targeting connection churn and database round trips.

First remeasure the existing History idle-20 configuration on this envelope and record the MySQL file/anonymous memory tradeoff. For a larger implementation, prototype an opt-in versioned MySQL routine for ordinary `UpdateCurrent`. In the existing transaction, run the shared shard fence, the primary-key current-row locking read, and the current-row update in that order on the server. Return typed stale-range, missing-current and mismatched-run outcomes with the same observed IDs and error precedence. Keep the Go-compatible schema, original transaction commit point, non-idempotent append boundary, and current fallback implementation. At about five ordinary updates per echo, one prepared call per three existing commands could save about ten client/server exchanges per workflow. The database still executes the SQL and retains its locks. Measure wire commands, MySQL and total CPU, RSS and tails, and use the two-session lock/condition oracle and mixed SDK recovery gate before enabling the opt-in. [Current-row interleaving evidence](history-mysql-current-run-conditional-update.md) · [Write boundaries](history-mysql-durable-write-bound.md) · [Pool evidence](mysql-pool-churn-20261209.md)

The [two-CPU idle-pool comparison](https://github.com/auenkr/cadence-rust/actions/runs/48469815865)
is running at `89f0ed80e`. It leaves Tokio at its default in both arms
and checks the History default-store setting before and after each cell.
