# History and MySQL CPU affinity A/B

[Durable write audit](history-mysql-durable-write-bound.md) · [Source harness at f337bf3de](https://github.com/auenkr/cadence-rust/tree/f337bf3def142c1fa1828201a8668ad29c7862bf/tests/frontend-gate/benchmark)

The opt-in run uses the same all-Rust image, SDK driver and CLI in each cell. It changes the eligible CPU masks of History and MySQL before startup. The control gives both the full runner set. Treatment reserves one allowed logical CPU for History and gives MySQL the remaining allowed CPUs. The second pair reverses the arm order and rotates the reserved CPU. Frontend, Matching, Worker and the driver retain their full eligibility. Both arms use Docker's per-service CPU and memory quotas, freshly created MySQL volumes, the stock MySQL settings, and a History default-store idle limit of 20. The workload is a closed-loop, non-sticky TChannel echo with a 1 KiB payload, concurrency 128, 100 successful warmups and 6,000 successful measured workflows per cell.

```sh
gh workflow run frontend-matching-benchmark.yml --repo auenkr/cadence-rust \
  --ref t3/history-mysql-cpu-topology-ab -f trace_decision=history-mysql-affinity
```

[Run 48409784240](https://github.com/auenkr/cadence-rust/actions/runs/48409784240) at `306d81d81f3c184648c768d19e5d8276d5feb033` passed the cpuset preflight. The run was cancelled during compilation after the prior raw MySQL 8.0.46 artifact showed that `SHOW GLOBAL STATUS` does not return `Innodb_deadlocks`. The corrected harness queries the required operation and durability counters present in the prior run. The workflow builds on a standard hosted Ubuntu runner using the fresh thin-LTO/16-codegen-unit profile from the durable write audit. The Rust runtime tree is `639998614d0c00c0b3943555dcbc35955f6fccd5`. The benchmark keeps raw samples and a compact JSON report with the runner topology, per-cell Docker and cgroup limits, binary hashes, SDK results and measurement-window cgroup CPU, pressure and sampled memory. Passive global MySQL counters span warmup, measurement and the driver's follow-up history reads. Per-start normalization uses 6,100 workflows.

[Run 48410694985](https://github.com/auenkr/cadence-rust/actions/runs/48410694985) was dispatched at `492551929c3c5a7d8156ee2027395056f941834b` with the counter correction. It was cancelled before workload execution to add direct RSS sampling for all service processes.

[Run 48411583386](https://github.com/auenkr/cadence-rust/actions/runs/48411583386) was dispatched at `69a0e3c363621144622066bbf43fad6422dd95c3`. It samples each container's main process `VmRSS` during the measured window, alongside the existing cgroup counters. **Success.** All four cells completed 100 warmups and 6,000 measured SDK workflows with zero errors. [Raw artifact](https://github.com/auenkr/cadence-rust/actions/runs/48411583386/artifacts/16342112636)

```sh
gh run download 48411583386 --repo auenkr/cadence-rust -n history-mysql-affinity
```

## Results

The four logical CPUs were `0–3` on an AMD EPYC 9V45. CPUs 0 and 1 were SMT siblings, as were 2 and 3. The two isolated History masks were distinct logical CPUs on the same physical core, whose sibling remained eligible for MySQL. Frontend, Matching, Worker, and the SDK driver kept `0–3` in every cell. All four MySQL volumes were unique. Docker inspect and the containers' cgroup v2 files confirmed 1 CPU and 1,400 MiB per Cadence service, 1.5 CPUs and 1,800 MiB for MySQL, and no swap. MySQL 8.0.46 retained `innodb_flush_log_at_trx_commit=1`, `sync_binlog=1` and `log_bin=1` in every cell.

| Pair and arm in execution order | History / MySQL CPUs | Full / middle-half workflows/s | p95 / p99 ms | History / MySQL CPU-ms per success | History / MySQL peak process RSS MiB |
| --- | --- | ---: | ---: | ---: | ---: |
| 1 control | 0–3 / 0–3 | 124.70 / 120.60 | 1,768 / 1,910 | 5.55 / 9.29 | 180.5 / 588.6 |
| 1 isolated | 0 / 1–3 | 116.83 / 115.66 | 1,451 / 1,552 | 5.73 / 9.62 | 193.0 / 597.7 |
| 2 isolated | 1 / 0,2–3 | 118.78 / 116.03 | 1,552 / 1,637 | 5.65 / 9.40 | 196.4 / 594.7 |
| 2 control | 0–3 / 0–3 | 122.98 / 125.17 | 1,452 / 1,545 | 5.91 / 9.69 | 169.2 / 588.9 |

Isolation cut full throughput **6.31% and 3.42%** in execution-pair order, and middle-half throughput **4.09% and 7.30%**. The same direction held under reversed arm order. Pair 1 p95 and p99 improved 17.97% and 18.75%. Pair 2 p95 and p99 worsened 6.90% and 5.96%. History's CPU pressure `some` rose from 7.68 to 30.46 seconds in pair 1 and from 7.21 to 29.81 seconds in pair 2. MySQL's `full` pressure fell from 8.57 to 6.83 seconds and from 8.59 to 6.54 seconds, while the History and MySQL quotas each throttled at most two periods in any cell. These measurements support a throughput penalty from this logical-CPU placement on this runner. Tail improvement did not replicate. The design shared physical cores and kept peer and driver eligibility broad, so it leaves the effect of physical-core or host isolation open.

| Pair and arm | MySQL bytes received / sent per start | Prepared executes / explicit commits / redo fsyncs per start | History / MySQL CPU pressure `some` seconds | History / MySQL throttled periods |
| --- | ---: | ---: | ---: | --- |
| 1 control | 23,650 / 21,415 | 69.56 / 7.91 / 16.44 | 7.68 / 14.05 | 0/482 / 2/481 |
| 1 isolated | 23,840 / 21,625 | 70.48 / 7.98 / 17.55 | 30.46 / 15.18 | 0/514 / 1/514 |
| 2 isolated | 23,792 / 21,633 | 70.57 / 8.06 / 17.59 | 29.81 / 14.42 | 0/506 / 0/506 |
| 2 control | 23,773 / 21,610 | 70.11 / 7.97 / 16.83 | 7.21 / 13.77 | 1/488 / 2/488 |

The prepared execution and explicit commit rates stayed within about 1.4% per pair. Redo fsyncs per start rose 6.75% and 4.48% with isolation. These MySQL counters cover all connections over warmup, measurement and follow-up history reads. The cgroup CPU and pressure counters use the measurement markers. Process RSS is sampled every 50 ms, and SDK RSS and CPU cover the whole driver process. Middle-half throughput divides 3,000 completion intervals by the span between the 25% and 75% positions in the sorted completion times derived from SDK start timestamps and latency.

The archived JSON is byte-for-byte identical to the hosted report, SHA256 `df4e2751659332ebc8046e74e4a69a579acb64aea117170b971ca84869885c28`. Independent extraction from the raw artifact recomputed throughput and MySQL counter deltas and verified workflow inputs, zero errors, cell order, effective masks, quotas and unique database volumes. The JSON records all process RSS, cgroup CPU, pressure and throttling results and all shared binary and image hashes. [Evidence JSON](history-mysql-affinity.json)

| Binary | SHA256 |
| --- | --- |
| Rust History | `174d6236b7cf2af6c442ee091b95c695a92839f464c390cc2197fe826b645a81` |
| Rust Frontend and Matching | `5ca95c7d93eb691e07c72eb79260c1515f99b85a088f02336cc5bd297a90084a` |
| Rust Worker | `213f457606b16fcda50245b965c630ea146542b73be311957997dfc060833385` |
| SDK driver | `b230515c78ee4dcacad99ab3c3bba4ea8da29b9d566f80a028a4bff850fe6aa7` |
| MySQL | `0cd129384163b5cfef7ac272dc1e7d8af2d106a0532d15f2c1abd336accf1f1d` |

## Next measurable lever

Keep full affinity and A/B a shared Unix-domain socket for the co-located History default-store MySQL connection against the current TCP path. The earlier History CPU profile attributed about 30% of inclusive samples to the MySQL driver and 32% to kernel syscalls, with overlap. Hold statement and commit boundaries, connection settings, stock durability and the other services' TCP paths constant. Compare History and MySQL CPU-ms per success, full and middle-half throughput, p95/p99, and per-start operation counts. [Prior History profiling](v051-throughput-20261209.md)
