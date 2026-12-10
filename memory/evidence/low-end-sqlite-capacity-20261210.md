# PostgreSQL and SQLite on two logical CPUs

The all-Rust Cadence stack completed 24,000 measured SDK echo workflows with zero errors. Two alternating pairs used the same all-Rust image and SDK driver with concurrency 128 and 6,000 measured workflows per cell. The stacks shared logical CPUs 0 and 1 on an Intel Xeon 6975P-C. Swap was disabled for the service containers. The four service caps totaled 896 MiB in both arms. PostgreSQL added a 1,024 MiB database cap. SQLite used separate disk-backed workflow and visibility files in WAL mode. [Hosted run](https://github.com/auenkr/cadence-rust/actions/runs/48473250796)

| Pair | Backend | Workflows/s | Middle-half workflows/s | p95 / p99 ms | Stack CPU s per 1,000 | Peak sampled stack MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | PostgreSQL | 107.26 | 106.90 | 1,984 / 2,074 | 18.07 | 878.23 |
| 1 | SQLite | 184.85 | 182.93 | 1,308 / 1,344 | 9.10 | 364.43 |
| 2 | SQLite | 185.75 | 183.02 | 1,385 / 1,483 | 9.12 | 369.69 |
| 2 | PostgreSQL | 104.07 | 103.33 | 1,525 / 1,573 | 18.66 | 880.20 |

The stack CPU and memory columns cover Cadence and its database. The SDK driver ran on logical CPUs 2 and 3. SQLite reached 1.72–1.78× the paired throughput at 41–42% of peak sampled memory. This qualification covers one host and one workload. It leaves multi-host deployments and separate Go/MySQL performance comparisons open.

The run succeeded on source and workflow head `7a4f2b261049b3de0b22a25938a7ef2ddadd92d4`. The downloaded artifact matched its registered SHA-256, `b57db1ca6cb026c26fd4ecff61efcd8e14fe4dc5b2bb05d4b020e6663eaf4c4c`. It contains the commands, image identities, SDK results, cgroup samples, and SQLite journal and PostgreSQL durability checks. [Raw artifact](https://github.com/auenkr/cadence-rust/actions/runs/48473250796/artifacts/16370580173)

| Executable | SHA-256 |
| --- | --- |
| Server | `a00132b43bf2500110ff2af900a51619417307dfed08ce7823af6cd93b98d1ae` |
| History | `240a9c343d853cc598f94b068c68f4682a052eb09ed467a4bd33d024dae1f132` |
| Worker | `9dfe36b9c659231ad57bf8bceeb7929d83daf1d36ee17afa1a9c17a521fe7ec7` |
| SDK benchmark driver | `82c24d811f95644ca5680f2c615ef6058f505449da447d3ba8c666102b237277` |

Use the workflow at the tested head and set `database=sqlite-compare`, `trace_decision=low-end-sql`, `rust_services=all`, `shape=echo`, `repetitions=2`, `concurrency=128`, `requests=6000`, `warmup=200`, `sticky=false`, and `payload_bytes=1024`. The measured invocation and preflight are preserved in `paired-benchmark/commands.json` and `sql-preflight/` in the artifact.

## CPU budget for the 100× throughput target

The per-container CPU counters in `paired-benchmark/sql-backend-summary.json` give the following cost per successful SQLite workflow. No Cadence container recorded CPU quota throttling in either cell. The SDK driver cost is separate from stack CPU.

| Process | Pair 1 CPU-ms | Pair 2 CPU-ms |
| --- | ---: | ---: |
| History | 5.010 | 5.026 |
| Frontend | 2.604 | 2.601 |
| Matching | 1.477 | 1.480 |
| Worker | 0.014 | 0.014 |
| SDK driver | 1.609 | 1.616 |

The 3,899 workflows/s target allows at most 0.513 stack CPU-ms per completion on two cores. History, Frontend, and Matching each exceed that entire budget individually. Even with History and Matching CPU removed, Frontend and Worker would still consume about five times the target budget. This makes Frontend cost attribution a separate priority from the ongoing History persistence and local Matching dispatch experiments.

At the measured client cost, the SDK driver would need 6.27–6.30 cores to sustain the target, and its two eligible logical CPUs would cap it near 1,238–1,243 workflows/s if CPU cost per completion stayed constant. This is a benchmark capacity estimate based on the measured workload. A target-scale validation needs enough SDK generation capacity outside the two-CPU server budget. Preserve the same public SDK calls and check client CPU utilization and completion rate when scaling out the load generator.
