# Durable MySQL and PostgreSQL capacity comparison

The benchmark branch is `t3/postgres-mysql-capacity-compare`, based on `9b0e288eced84f32199c65b0ff5f89f1707a8d7a`. Previous MySQL work measured connection churn and bounded SQL projection and socket changes. History's existing append and fenced mutable-state update have separate durability and failure boundaries. This comparison changes the persistence backend under the same Cadence and SDK binaries. [Durable write audit](history-mysql-durable-write-bound.md) · [Pool evidence](mysql-pool-churn-20261209.md) · [Socket evidence](history-mysql-unix-socket.md)

| Hosted run | Head | Conclusion |
| --- | --- | --- |
| [48450368090](https://github.com/auenkr/cadence-rust/actions/runs/48450368090) | `9b0e288eced84f32199c65b0ff5f89f1707a8d7a` | Superseded. The existing runner rejects the workflow's documented `rust_services=all` alias. |
| [48450900247](https://github.com/auenkr/cadence-rust/actions/runs/48450900247) | `5fd8345c823851dbd00baac92ab2bcf8c9f09835` | Dispatched. Two schema and SDK preflights precede the capacity cells in one hosted job. |
| [48451110897](https://github.com/auenkr/cadence-rust/actions/runs/48451110897) | `d78a917c2ea95a68d07fa0d72be26a5f7350aa96` | Formatting passed. Dedicated uncached workspace Clippy then tests dispatched on the identical Rust tree. |

```sh
gh workflow run frontend-matching-benchmark.yml --ref t3/postgres-mysql-capacity-compare \
  -f database=sql-compare -f rust_services=all -f fresh_build=true \
  -f mysql_args=none -f requests=6000 -f warmup=100 -f concurrency=128 -f repetitions=2
```

Each preflight starts the four standalone Rust services against a new database volume and checks both migrated schemas, the live database durability settings, image IDs, service binary SHA256s, and rendered datastore configuration. It runs 5 warmup and 20 measured SDK echo workflows at concurrency 4 with payload verification. The capacity order is MySQL, PostgreSQL, PostgreSQL, MySQL, with cold volumes in each cell. The SDK driver uses closed-loop concurrency 128, 100 warmups, 6,000 measured workflows, 1 KiB payload, TChannel and sticky execution disabled. All four Cadence containers have 1 CPU and 1,400 MiB. Each database has 1.5 CPUs and 1,800 MiB. Swap limits equal memory limits and all containers have a 2,048 PID cap. The two storage paths use Docker network TCP and the same four-shard Cadence topology. The database image tags come from the repository's existing benchmark lanes.

The rendered configuration sets `maxConns: 20`, `maxIdleConns: 20`, and `maxConnLifetime: 1h` in both stores of every service. PostgreSQL uses these settings in one pool per store instance. MySQL divides a finite open cap between synchronous and async query leases, 10 each here. History's synchronous writes use the synchronous leases. The paired limits compare configured budgets. Driver-specific lease allocation and occupancy can affect the outcome. PostgreSQL pins the SQL store write/read encoding to ThriftRW in the stock config. The shared workload code and dynamic config are identical. [MySQL limit split](../../rust/crates/cadence-persistence/src/matching_mysql.rs#L108) · [PostgreSQL pool](../../rust/crates/cadence-persistence/src/matching_postgres.rs#L371) · [Shared template](../../go/docker/config_template.yaml#L33)

The History implementations share append and mutation boundaries and use multi-row SQL for applicable task and mutable-state map writes inside the fenced transaction. Existing branch nodes use one autocommit statement, and first branch nodes and branch metadata use one transaction, followed by a separate execution write. PostgreSQL uses numbered placeholders and the synchronous `postgres` 0.19.14 driver backed by `tokio-postgres` 0.7.18. Its generic History SQL adapter prepares statements to discover parameter types before binding and execution. MySQL uses the synchronous `mysql` 26.0.1 driver and its connection-local prepared statement reuse on this path. Timed MySQL query paths can use `mysql_async` 0.37.1. Both servers can group physical flush work while keeping independent SQL commit outcomes. Stock MySQL flushes redo at commit and syncs its enabled binlog. Stock PostgreSQL synchronously flushes local WAL with fsync and full-page writes enabled, and has no configured synchronous replica in this fixture. Isolation, WAL/binlog formats, storage layout, flush policy and processing cost remain backend properties. [History node write](../../rust/crates/cadence-persistence/src/sql_history_store.rs#L60) · [History statement adapter](../../rust/crates/cadence-persistence/src/history_sql_backend.rs#L169) · [Batched mutable state](../../rust/crates/cadence-persistence/src/sql_workflow_store.rs#L285)

The pinned PostgreSQL driver also exposes typed execution on both clients and transactions. A bounded cache of prepared statements on each physical History connection would preserve the adapter's server-derived parameter types and existing coercions, and amortize both the prepare exchange and repeated parse work on hot stable SQL shapes. It should die with the physical connection and should not re-send a write after an ambiguous outcome. The first candidate scope is the history-node INSERT and the stable shard-fence, current-run, and next-event queries. Statement-shape and server round-trip counts, same-backend alternating throughput and CPU per completion, and restart and stale shard-fence behavior are observable endpoints for that experiment. The current audit measures the existing backend paths only.

The existing 37 Python benchmark tests passed. A small fixture built the actual template override from the repository's template, then replayed four synthetic cells to verify reverse pair order, the completion window calculation and per-component CPU normalization. All Docker, SDK Go and Cargo work is dispatched to GitHub Actions.

## Measurement details

The cgroup collector snapshots cumulative CPU counters around the SDK's measurement markers following warmup. It samples the end marker at 50 ms intervals. SDK CPU uses process user plus system time inside the measured batch. CPU-s per 1,000 divides each CPU delta by successful completions and multiplies by 1,000. The full rate uses measured elapsed time. The middle-half rate counts the intervals between the 25% and 75% indices in the sorted successful completion timestamps. Reconstruct each completion from the recorded start timestamp and elapsed latency. Each percentile uses the successful SDK completion samples whose payload checks passed.

At fixed per-completion CPU cost, divide each service's CPU quota by its measured CPU-seconds per success to estimate a conditional rate. The four-vCPU shared host provides a separate conditional bound using the sum of measured component costs. Both calculations depend on this workload's workload mix, queue behavior, driver paths, and runtime settings. The backend arms include their ordinary background traffic and can differ in the fraction of tasks that take the fast path through Matching.

At 02:19 UTC, the paired run had completed benchmark tooling validation and the Go base image and was building the shared optimized Rust image. Workspace formatting and Clippy completed successfully and the workspace test step was still running.

## PostgreSQL preflight retry

Run 48450900247 completed the MySQL preflight and stopped before the
PostgreSQL SDK warmup. The PostgreSQL client emitted only the last result
set from two SELECT statements passed in one `psql -c` argument. The
raw log began with PostgreSQL version and other context, so the verifier
never observed the three durability fields. This was a missing
measurement. The retry uses a single result row with those fields first,
then the same contextual settings. The verifier still requires all
three values to be `on`. No runtime or durability settings changed.
[Failed run](https://github.com/auenkr/cadence-rust/actions/runs/48450900247)

## Hosted results

The [corrected run](https://github.com/auenkr/cadence-rust/actions/runs/48463155544)
passed at `25ff26c0b3d83939c6688e84d86679111c2c8e25`. Each schema preflight
completed 20 measured workflows, and the four capacity cells completed
24,000 workflows with zero errors. MySQL 8.0.46 reported `1/1/1` for redo
flush, binlog sync and binlog enabled. PostgreSQL 13.23 reported
`on/on/on` for fsync, synchronous commit and full-page writes.

| Pair | Backend | Full / middle workflows/s | p95 / p99 ms | DB / History CPU s per 1,000 |
| --- | --- | ---: | ---: | ---: |
| 1 | MySQL | 57.85 / 55.79 | 3082 / 3206 | 25.83 / 6.38 |
| 1 | PostgreSQL | 145.41 / 141.46 | 1283 / 1441 | 9.49 / 6.30 |
| 2 | PostgreSQL | 149.02 / 147.10 | 1690 / 1741 | 9.37 / 6.39 |
| 2 | MySQL | 57.58 / 56.04 | 2966 / 3021 | 25.98 / 6.31 |

PostgreSQL delivered 2.51× and 2.59× the full-window throughput in the two
pairs. Its database CPU per completion fell 63–64%, while History CPU
per completion stayed within 2% of MySQL. The comparison used one runner,
one c128 echo workload and backend-specific default encoding and lease
allocation. Its container quotas differ from the two-CPU shared envelope.

| Executable | SHA256 |
| --- | --- |
| Rust Frontend/Matching | `a00132b43bf2500110ff2af900a51619417307dfed08ce7823af6cd93b98d1ae` |
| Rust History | `240a9c343d853cc598f94b068c68f4682a052eb09ed467a4bd33d024dae1f132` |
| Rust Worker | `9dfe36b9c659231ad57bf8bceeb7929d83daf1d36ee17afa1a9c17a521fe7ec7` |
| Go SDK workload driver | `82c24d811f95644ca5680f2c615ef6058f505449da447d3ba8c666102b237277` |

The downloaded [raw artifact](https://github.com/auenkr/cadence-rust/actions/runs/48463155544/artifacts/16365207215)
matched GitHub's SHA256 `f02fe03e15023f2563fd8c1ed9bfad9bdc6bf2220f0e3d93470f0f51386f6cfb`.

## Shared two-CPU backend comparison

The comparison at `0b458f9f6f71dc0856dd08d1f58548c0cab7c6c0` assigned
all four services and either database to logical CPUs 0 and 1 on one
AMD EPYC 9V74 runner. Both stacks had a combined 1,920 MiB container
limit. The Rust and SDK SHA-256 values match the preceding table. All
24,000 measured echoes completed without SDK errors.
[Hosted run](https://github.com/auenkr/cadence-rust/actions/runs/48471464676)

| Pair | Backend | Full / middle workflows/s | p99 ms | Peak sampled stack MiB |
| --- | --- | ---: | ---: | ---: |
| 1 | MySQL | 36.94 / 36.95 | 6,986 | 1,279.65 |
| 1 | PostgreSQL | 39.46 / 43.16 | 6,106 | 807.38 |
| 2 | PostgreSQL | 36.51 / 34.14 | 7,755 | 881.11 |
| 2 | MySQL | 47.31 / 48.56 | 6,123 | 1,276.75 |

PostgreSQL full throughput changed +6.80% and −22.83% within the two
pairs. It used 31–37% less sampled stack memory. The larger throughput
gain in the per-container quota comparison did not reproduce in the
shared two-CPU envelope. These are the unmodified drivers. The ZIP
matched SHA-256 `44eddc34100146d02b208b6655c392103a65f54b52c8362eb78d352f05998529`.
[Raw artifact](https://github.com/auenkr/cadence-rust/actions/runs/48471464676/artifacts/16369896026)

## PostgreSQL History statement cache

The separate three-arm benchmark on an AMD EPYC 7763 used the existing
1 CPU quota per Cadence role and 1.5 CPU database quota on a four-vCPU
runner. The Go, Rust control `25ff26c0`, and cache candidate `68941059e`
rotated through three rounds. All 54,000 measured SDK workflows
succeeded. The table compares the two Rust arms. The candidate caches
five fixed-shape statements per PostgreSQL connection and retains the
existing bindings and transaction boundaries.
[Hosted run](https://github.com/auenkr/cadence-rust/actions/runs/48470303829)

| Round | Full workflows/s, control / cache | History CPU-ms per success, control / cache | p99 ms, control / cache |
| --- | ---: | ---: | ---: |
| 1 | 74.82 / 88.02 | 12.836 / 11.004 | 2,503 / 2,250 |
| 2 | 74.83 / 85.95 | 12.934 / 11.342 | 2,637 / 2,198 |
| 3 | 75.99 / 86.63 | 12.747 / 11.311 | 2,510 / 2,416 |

Median paired full throughput rose 14.9%, History CPU per success fell
12.3%, and p99 fell 10.1%. The benchmark records a different full image
in each Rust arm. Only the two PostgreSQL adapter source files changed
between the tested Rust trees. The reported CPU delta includes the
History container only. This benchmark uses per-container quotas and
does not establish a gain on two shared CPUs. The fresh current-source
experiment should isolate the History binary, share the same two CPUs
with PostgreSQL, and verify the result on echo and ten-activity workloads.

The control and candidate History SHA-256 values were
`240a9c343d853cc598f94b068c68f4682a052eb09ed467a4bd33d024dae1f132`
and `acd0f062d44fcded77b167c1405f6d5ad26e38a8f9529dcd9ab5e1a58b232bcb`.
The SDK driver hash matches the preceding table. The ZIP matched
`7291291763a1a56765cddb00b85215c33fc826f21aa6f3b496b635c2c088b5ea`.
The PostgreSQL recovery gate passed at `68941059e` with 2,700
SDK successes and 52 checks. The separately built fault-gate History
SHA-256 was `47c819fb99d401d56607b6c3e74a033c65ce1e2097a6828fd494534a67ea9cbf`.
Focused CI passed at formatted head `653b52972`.
[Benchmark artifact](https://github.com/auenkr/cadence-rust/actions/runs/48470303829/artifacts/16372912674) ·
[Recovery gate](https://github.com/auenkr/cadence-rust/actions/runs/48470420198) ·
[Focused CI](https://github.com/auenkr/cadence-rust/actions/runs/48470472322)

### Current-source rerun inputs

At `3cc8bd947`, `git diff 25ff26c0..653b52972 -- rust/ | git apply --check`
succeeds. That range contains the measured patch and hosted formatting
correction. It does not include the older benchmark workflow or evidence
commits. The cache moves from checkout to idle storage with its physical
PostgreSQL client and starts empty for each new connection. Closed and
expired connections are discarded by the existing pool logic. Both the
autocommit and transaction paths preserve server-derived parameter types.
Use the existing History-only image substitution pattern from
`dee9567b61d7b03aaa4d9cb62e27bee026712132` and the shared CPU and memory
limits from `0b458f9f6f71dc0856dd08d1f58548c0cab7c6c0`, with PostgreSQL
in both arms. Keep the stock Frontend, Matching, and Worker executables
byte-identical. Verify the cache against a warmed connection after a
rolled-back transaction and reconnect after DB restart, and verify
mixed Go SDK recovery without retrying an ambiguous write.
