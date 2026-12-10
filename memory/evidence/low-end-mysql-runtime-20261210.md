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
| [48459862965](https://github.com/auenkr/cadence-rust/actions/runs/48459862965) | `ee30505d7b9f228f50f60a61c9c4e827b264127d` | Fresh uncached optimized image and six-cell c128 comparison | In progress |
| [48460714484](https://github.com/auenkr/cadence-rust/actions/runs/48460714484) | `7374b2f63b39f033113973ce4eee6465c523d601` | Fresh MySQL mixed SDK gate with Go Worker, two Rust History hosts, the one-worker override, and database and service recovery | Success, 476 checks |
| [48460714497](https://github.com/auenkr/cadence-rust/actions/runs/48460714497) | `7374b2f63b39f033113973ce4eee6465c523d601` | Fresh uncached workspace formatting, Clippy and tests | In progress |
| [48465857594](https://github.com/auenkr/cadence-rust/actions/runs/48465857594) | `bde9f395c7ab38e82bdd30237d6c2730493295a9` | Independent fresh workspace repeat on the identical Rust tree after the first test step exceeded 30 minutes | In progress |

The compatibility gate tests the Tokio setting separately from CPU affinity and memory caps. It kills both History hosts, restarts MySQL, loses the primary History host, and kills Matching and Frontend while the SDK checks in-flight work. The image comparison exercises the Rust Worker. The mixed stack uses the Go Worker to check interoperation.

The mixed-gate artifact records `TOKIO_WORKER_THREADS=1`, exit 0, 476 checks with zero failures, and successful recovery after all five faults. The built and launched SHA256 values match. Frontend and Matching used `38d513aba70ce79a105f851f1e17b12de811f6b93b7d9d373036470bbf164467`. History used `2b2499c4c02c095a104879051f3cdba5896234a20ce3db7dbb8a2b7461cdc0e4`. [Mixed gate artifact](https://github.com/auenkr/cadence-rust/actions/runs/48460714484/artifacts/16361054397)

## Two-CPU measurements

[Hosted benchmark 48459862965](https://github.com/auenkr/cadence-rust/actions/runs/48459862965)
passed at `ee30505d7b9f228f50f60a61c9c4e827b264127d`, with 36,000 measured
workflows and zero errors. The downloaded
[raw artifact](https://github.com/auenkr/cadence-rust/actions/runs/48459862965/artifacts/16365622622)
matched GitHub SHA256 `401433b5588487069882390dbd89b596827b6c3ce53c1942a8047a5dbe61a034`.

| Pair | Stock / one worker workflows/s | Stock / one worker p99 ms | Stock / one worker CPU ms per success | Stock / one worker peak stack MiB |
| --- | ---: | ---: | ---: | ---: |
| 1 | 38.99 / 40.83 | 8182 / 5955 | 39.32 / 37.24 | 1284.2 / 1274.6 |
| 2 | 44.35 / 40.28 | 5556 / 6274 | 38.02 / 37.00 | 1289.7 / 1289.2 |
| 3 | 37.09 / 41.43 | 6935 / 5757 | 38.55 / 37.43 | 1286.5 / 1278.5 |

Paired full throughput changed +4.73%, −9.17%, and +11.70%. CPU per
workflow fell 2.69–5.29% and total sampled memory peaks fell by less than
1%. Tails improved in two pairs and worsened in the other. Keep the
current worker-count default. The [fresh repeat](https://github.com/auenkr/cadence-rust/actions/runs/48465857594)
passed workspace Clippy and tests at `bde9f395c7ab38e82bdd30237d6c2730493295a9`.

The [next comparison](https://github.com/auenkr/cadence-rust/actions/runs/48469815865)
at `89f0ed80e` keeps this CPU and memory budget and changes only the
three treatment cells' History default-store `maxIdleConns` from 2 to 20.
Both arms let Tokio choose its worker count. The runner records the
rendered setting before and after each cell alongside cgroup limits and
database durability.
