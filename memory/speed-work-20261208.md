# All-Rust MySQL echo benchmark, 2026-12-08

Branch `t3/speed-20261208`, based on `c2fbae61c81f6936179751e16b02600dc54b5d3f`.
All build, test, and benchmark commands run on standard GitHub Actions runners in the public repository.

## Post-port performance target

Begin optimization after the Cassandra outbound purge, MongoDB and DynamoDB work passes workspace CI and live compatibility gates. The shard-distributor server and Cloud SQL IAM remain deferred.

Use 100× higher sustained, successful workflow throughput as the stretch target. Freeze the verified post-port Rust build as the baseline and keep pinned Go as the external comparison. Measure throughput at the same resource limits and track CPU-seconds per 1,000 workflows, peak memory, p95 and p99 completion latency, and errors. Use repeated paired runs on the same runner for each head-to-head comparison. Keep storage durability, API and workflow semantics, retry behavior, and fault-recovery assertions intact.

Keep the established all-Rust versus all-Go MySQL workload for continuity. Add load points above 64 concurrent workflows when measuring saturation, and test representative timer, activity and long-history workflows before generalizing a gain. Profile server components and persistence under load, then keep changes that demonstrate reproducible gains against the Rust baseline and pass compatibility checks. Report end-to-end and component gains with their separate denominators. The [v0.4.0 release measurements](release-v0.4.0-20261209.md) are historical reference points.

The paired benchmark previously restored GitHub Actions Docker layers even when dispatched with `fresh_build=true`. The workflow now passes `--no-cache` for that input on both the candidate and the separately built Rust control. The normal cached path retains its previous scopes. YAML loading, shell syntax, and cache argument selection passed local lightweight checks. The next hosted paired run will exercise the workflow change.

## Frozen post-port baseline, 2026-12-09

Frozen `master` commit `4c1c0b72405e9671200f344235df800824bad0fe` contains
the Cassandra purge, MongoDB workflow store and the first native DynamoDB
integration. The Rust tree is `72ce4ad07d3ea8e40dc44f5780597f52ea8de761`.
The pinned Go submodule is `1942827eba428917911824b8b701d0ff9861fb73` and the
Go overlay tree is `a0e933f966ecb3e995d736b320fccbba5d1fc258`. The benchmark
driver subtree is `1838abfd6a295b7693beae534ed3067246c025e5`.

`master` fast-forwarded through DynamoDB integration commit
`8ad4007f7a0d2a4d8103462707f41058b4a27672`. Only two memory files differ
between the frozen commit and the exact tested code and harness head
`20526378fb95c2f103e9e6bf55c7a9e6f83e3ffd`. Fresh workspace CI with DynamoDB
Local, all-Rust Go SDK restart, and planned healthy-cluster failover all
passed at that tested head. The integrated tree already contains the exact
recovery ledger from `7fc7dedd71ee2925c4b3124df00f6281b100185e`.
The cross-cluster History queue-index change is outside the frozen tree.
[Integrated gate results and SHA256s](evidence/dynamodb-large-record-integration-20261209.md#final-candidate-validation) ·
[Recovery ledger](evidence/dynamodb-integration-ci-20261209.md) ·
[Deployment limits](deferred-scope.md)

Each dispatch used the workflow `frontend-matching-benchmark.yml` on
`auenkr/cadence-rust` at `--ref master` and set `service=all`,
`source_ref=4c1c0b72405e9671200f344235df800824bad0fe`, `database=mysql`,
`shape=echo`, `rust_services=frontend,matching,history,worker`, `requests=1000`,
`warmup=10`, `payload_bytes=1024`, `profile=0`, `mysql_args=none`,
`sticky=false`, `trace_decision=false`, `sdk_openloop=false`,
`sdk_suite=false` and `heap_profile=0`. Other inputs used workflow defaults,
including empty `control_ref`, `target_rate` and `dynamic_config_extra`.
The paired job checks out the dispatch commit. `source_ref` only affects the
run title in paired mode, so verify `headSha` before using the results.
To reproduce after `master` advances, dispatch from a branch at the frozen SHA.

| Run | `concurrency` | `repetitions` | `fresh_build` | Conclusion |
|---|---:|---:|---|---|
| [48231368648](https://github.com/auenkr/cadence-rust/actions/runs/48231368648) | 1,16,64 | 5 | `true` | Success, artifact verified |
| [48231372680](https://github.com/auenkr/cadence-rust/actions/runs/48231372680) | 1,16,64 | 5 | `false` | Success, artifact verified |
| [48231377278](https://github.com/auenkr/cadence-rust/actions/runs/48231377278) | 128 | 3 | `true` | Success, artifact verified |

Each job uses a standard `ubuntu-latest` runner. Within each run, the arms
alternate order on the same runner and each arm gets a fresh MySQL database.
The Compose service has no MySQL durability overrides. `mysql_args` applies
only to the isolated SDK mode. Each service keeps the existing 1 CPU and
1400 MiB limits, MySQL keeps 1.5 CPUs and 1800 MiB, and all use a matching
memory-plus-swap limit and 2048 PID cap. The SDK uses TChannel and closed-loop
echo. The c128 lane samples high load on a separate runner. Compare Go and
Rust within that lane and use runner and image identities when interpreting
variation across runs. This workload establishes the initial throughput
denominator for the 100× stretch target. Timer, activity and long-history
workloads need their own measurements.

All three run heads and artifact source records matched the frozen commit.
All 33,000 measured workflows per arm succeeded, and Rust had higher
throughput in 32 of 33 pairs. Rust reached its highest median at c16 on the
EPYC 9V45 runner, at 77.07 workflows/s against Go's 53.50. The two c64 lanes
had median paired Rust/Go throughput ratios of 3.363× and 2.861×. At c128,
Rust completed 55.31 workflows/s against Go's 36.61, with a median paired
ratio of 1.634× on a separate runner. At c1 on the 9V45 runner, median p95
was 100.4 ms for Rust and 77.7 ms for Go.

The report includes per-lane latency, CPU, and memory measurements, binary
and image identities, archive SHA256s, and reproduction instructions.
GitHub retains these benchmark artifacts for three days. The downloaded
archives are kept at `/mnt/storage/service/tmp/frozen-benchmark-20261209`.
[Standalone HTML report](benchmark-report-frozen-20261209.html) ·
[Verification evidence](evidence/frozen-benchmark-20261209.md)

## Baseline scope

Download a run with `scripts/ci/gh-run.sh summary <run-id> --keep`. Check
`paired-benchmark/host.json` (`rust_services` and `service_images`) and
`paired-benchmark/identities-*-rust.json` before comparing results.
The candidate input for this task is `rust_services=frontend,matching,history,worker`.
The driver uses TChannel, 1,024-byte echo payloads, and closed-loop concurrency 1/16/64.

The [bc6756805 benchmark](benchmark-results-bc6756805-20261208.md) is confirmed
all-Rust. On the EPYC 9V74 runner it measured c1/c16/c64 throughput of
22.502/56.911/55.238 workflows/s versus Go 20.309/44.178/22.327. At c1, Rust
p95/p99 were 144.041/278.071 ms versus Go 129.001/226.942 ms. Treat it as one
runner sample.

The same run's `cgroup-extra-*-{go,rust}-c64.json` shows median History CPU
usage of 36.254/10.678 s and cgroup throttling of 12.761/0.043 s (Go/Rust).
MySQL used 25.909/17.244 CPU-s, with 0.022/0.954 s throttling. All four
service containers had a one-CPU quota. Rust Worker used under 0.15 CPU-s
per 1,000 workflows at every concurrency, so the initial profiles prioritize
History and Matching.

The three later runs cited in the upstream sync's variance note all used
**Rust Frontend and Matching with Go History and Worker** in the candidate,
according to their uploaded `host.json`. Their throughput deltas do not
establish an all-Rust baseline or reproduce the all-Rust 9V74 result.
[48019082304](https://github.com/auenkr/cadence-rust/actions/runs/48019082304) ·
[48019120674](https://github.com/auenkr/cadence-rust/actions/runs/48019120674) ·
[48004834091](https://github.com/auenkr/cadence-rust/actions/runs/48004834091)

## Changes and rationale

- `d33cf3944` extends existing optional perf sampling to all four service
  selections. `profile=matching` and `profile=worker` use the same
  frame-pointer release build and measurement markers as History and Frontend.
  The report records the selected services. Existing SQL general-log mode
  remains available as `profile=2`. Default benchmarks leave profiling off.
- `b077a8d7d` moves column values out of owned MySQL History result rows.
  The [History profile](evidence/perf-history-profile-c64-20261124.md) identified
  copies as a material CPU category, and the [long-history profile](evidence/perf-long-history-20261130.md)
  attributed about 0.5% of total History CPU directly to MySQL result-decoding
  copies. Each column is read once, so `take_opt` can transfer the value into
  the same mysql-common conversion used by `get_opt` without cloning it.
  SQL statements, ordering, retry rules, error mapping, and NULL-to-empty
  blob conversion are unchanged. A same-job control measures this one change.
- `35186666c` reuses the same history batch bytes while paging, decoding
  and returning the stored payload. The [Frontend profile](evidence/frontend-history-cpu-20261203.md)
  identified history decoding at about 14.7% of Frontend CPU on the long-history
  shape and traced one copy of the discarded raw bytes. The reader owned the
  database rows but copied the payload three times along this path. Moving
  it through the existing decoder preserves decoded events, original raw
  bytes, ordering, page tokens and errors. The control for this change
  already includes the MySQL row optimization.
- The [previous c1 hop trace](evidence/perf-c1-hop-trace-20261128.md) linked
  the tail plateau to the 20-per-second transfer queue limiter shared with
  Go. Faster processing can consume the burst sooner. The benchmark leaves
  this limit and the Go-compatible MySQL pool defaults in place.

## Dispatches

| Run | Head | Inputs | Result |
|---|---|---|---|
| [Before, all-Rust](https://github.com/auenkr/cadence-rust/actions/runs/48121131310) | `d33cf3944c26e4f5186fd75ea8e5d916231f465a` | Unprofiled two-arm, five repetitions | Success, artifact verification passed |
| [History CPU](https://github.com/auenkr/cadence-rust/actions/runs/48121089376) | `d33cf3944c26e4f5186fd75ea8e5d916231f465a` | One repetition, History perf | Success, artifact verification passed |
| [Matching CPU](https://github.com/auenkr/cadence-rust/actions/runs/48121021362) | `d33cf3944c26e4f5186fd75ea8e5d916231f465a` | One repetition, Matching perf | Success, artifact verification passed |
| [Three-arm change isolation](https://github.com/auenkr/cadence-rust/actions/runs/48121390060) | `b077a8d7dc1714df0c41311395ceebe5247b304f` | Three repetitions, Rust control `d33cf3944` | Success, all 27 measurements completed |
| [Workspace CI](https://github.com/auenkr/cadence-rust/actions/runs/48121305532) | `b077a8d7dc1714df0c41311395ceebe5247b304f` | fmt, uncached clippy and tests | Success. 4,067 passed, 36 ignored. |
| [Docker drop-in](https://github.com/auenkr/cadence-rust/actions/runs/48121305324) | `b077a8d7dc1714df0c41311395ceebe5247b304f` | MySQL, Rust Worker, canary enabled | Success, including both canary suites |
| [Three-arm blob copy isolation](https://github.com/auenkr/cadence-rust/actions/runs/48122543508) | `35186666c22b27b3d56ae49b61aec9aad658a5b7` | Three repetitions, Rust control `b077a8d7d` | Success, all 27 measurements completed |
| [Workspace CI](https://github.com/auenkr/cadence-rust/actions/runs/48122542012) | `35186666c22b27b3d56ae49b61aec9aad658a5b7` | fmt, uncached clippy and tests | Success. 4,067 passed, 36 ignored. |
| [Docker drop-in](https://github.com/auenkr/cadence-rust/actions/runs/48122542239) | `35186666c22b27b3d56ae49b61aec9aad658a5b7` | MySQL, Rust Worker, canary enabled | Success, including both canary suites |
| [Final paired benchmark 1](https://github.com/auenkr/cadence-rust/actions/runs/48130593260) | `2bcc47f2726d85f743dbc46fe787a578dbb1fbfa` | Five repetitions, c1/16/64, all-Rust, unprofiled | Success, artifact verification passed |
| [Final paired benchmark 2](https://github.com/auenkr/cadence-rust/actions/runs/48140014351) | `e16e3c7c2bbe975c196ef5673ae8b1b2401a2f34` | Same inputs, separate runner, same Rust source tree | Success, artifact verification passed |

Profiling runs diagnose CPU use. The unprofiled runs provide throughput and
latency evidence. A candidate speedup requires gains over Go at all three
concurrencies on two independent runners and a comparison against the Rust
control to establish the effect of the change.

## Matching perf

Run 48121021362 sampled the Matching container on Intel Xeon 6975P-C.
At c1/c16/c64, weighted stacks containing an HTTP/2 frame accounted for
61.02%/51.10%/50.33% of the profile. That includes handler execution below
the transport. Kernel syscall stacks were 25.28%/29.54%/28.54%, overlapping
the HTTP/2 stacks. The main leaf was `memcpy` at 8.05%/7.41%/7.48%.
The largest identifiable copy caller was the async wrapper of
`SharedNativeMatching::poll_for_decision_task` at 2.30%/1.75%/1.75% of
Matching CPU. At c64 that is about 0.05 CPU-s per 1,000 workflows,
given Matching's 2.79 observed CPU-s. The remaining copy sites were
distributed across request, dispatch and transport paths.

Profile SHA256s:

| Runtime | SHA256 |
|---|---|
| Go | `fc34e8fab646f4289e749b191547581d08375b6bb3705d375684e485dcc421dc` |
| Rust Frontend/Matching | `87d994c579a2c171d388c4b87587312e7a1802230c026004faa47a6d4c482193` |
| Rust History | `997d37d25747c02673782103b6aef9825d1a9c2a255616d54c0d36d85f08daf8` |
| Rust Worker | `aa8b10b1fc435311ee5422abe3d13cec9b7c84b6a6adcb886dd5dfcd12c79815` |

## History perf

Run 48121089376 used a separate Intel Xeon 6975P-C runner and the same
binary SHA256s as the Matching profile. Shares below are weighted folded
stack percentages. Inclusive rows can overlap. The c64 recording had
9,685 perf samples.

| History stack | c1 | c16 | c64 |
|---|---:|---:|---:|
| MySQL driver, inclusive | 24.72% | 29.41% | 30.04% |
| Kernel syscall, inclusive | 29.42% | 31.86% | 32.37% |
| MySQL pool checkout, inclusive | 0.03% | 6.37% | 6.56% |
| MySQL statement preparation, inclusive | 0.33% | 5.66% | 5.53% |
| `memcpy`, self | 8.98% | 7.80% | 8.20% |
| History metric registry `add`, inclusive | 2.14% | 1.40% | 1.86% |

At c64, `mysql::Conn::connect` accounted for 2.81% inclusive under
checkout, and most remaining checkout frames involved connection setup.
Futex wait and wake together reached 1.59% of all History samples.
The largest copy site in any of the three samples was about 0.54% of
History CPU. Together with the earlier queue trace, this points to
SQL/network work and the transfer limiter as the primary constraints,
with smaller isolated opportunities to move owned buffers.

## Current unprofiled all-Rust baseline

Run 48121131310 used an Intel Xeon Platinum 8370C. All 30 measurements
completed 1,000/1,000 workflows and captured verified service identities.
Each row reports the median of five runs per arm. Rust throughput won
all five pairs at each concurrency. Go History throttled for a median
19.094 s at c64 versus 0.027 s under Rust, matching the direction of the
9V74 result on another runner model.

| Concurrency | Go / Rust workflows/s | Rust vs Go | Go / Rust p50 ms | Go / Rust p95 ms | Go / Rust p99 ms |
|---:|---:|---:|---:|---:|---:|
| 1 | 23.988 / 25.296 | +5.45% | 35.904 / 23.114 | 95.922 / 100.826 | 112.099 / 107.977 |
| 16 | 50.173 / 71.572 | +42.65% | 321.432 / 217.514 | 426.820 / 305.512 | 474.001 / 457.809 |
| 64 | 27.162 / 65.660 | +141.73% | 2527.647 / 1117.410 | 3579.453 / 1322.193 | 3661.359 / 1418.441 |

| Runtime | SHA256 |
|---|---|
| Go | `fc34e8fab646f4289e749b191547581d08375b6bb3705d375684e485dcc421dc` |
| Rust Frontend/Matching | `1c28597fd2306057c1aa565a283fe0c397c6de850b162c0ae2ed341221d02291` |
| Rust History | `91b35afa0409ed113964691e5dc16baee1e53cf6012129158e63ebb468a648fc` |
| Rust Worker | `90a5b336a1a6cfb3ceb838385442cb7b73c8031ca6156700cb962599bd70f540` |

## MySQL drop-in

For the first patch, the drop-in, standard Rust canary and advanced Rust
canary recorded the same binary SHA256s in run 48121305324:

| Runtime | SHA256 |
|---|---|
| Rust Frontend/Matching | `d7fd4ab6f5afdca005e9d8c2e7f0413abcc25d8c3f87f2456a28ffbc723e162e` |
| Rust History | `43fdafea0109da6b45625019179a4155ce8ba2e151a536ffbb98cec9d56463de` |
| Rust Worker | `63308e4d06bc9a6785f30305c8e29d0b58c3a8894121b99602f8062cb54eb4d3` |

The latest code passed the MySQL drop-in and all four Go/Rust canary
jobs in run 48122542239. The drop-in and both Rust canaries recorded
identical Rust binary SHA256 lists:

| Runtime | SHA256 |
|---|---|
| Rust Frontend/Matching | `58c2ea0e5d09953ed219ecf9a77df309b0b9dcd63bad37aea0ec04e57d196e7f` |
| Rust History | `4da1f7f097d0cd035a51912aa1f5fce5a8fae94f54a78d69b9864bc3173ca203` |
| Rust Worker | `31ac3e83996551ab23604b6aff0dbec6130bdd0cd33fe740efe0ef74f06ab9b0` |

## Per-change comparisons

### MySQL row ownership

Run 48121390060 on AMD EPYC 9V45 ran Go, the original Rust control and
the MySQL row change on the same runner. Each measurement completed
1,000/1,000 workflows. The Go hash and Rust control hashes match the
original baseline above. The candidate hashes match the first MySQL
drop-in and canary run.

| Concurrency | Go workflows/s | Rust before / after workflows/s | Paired change range | Rust before / after p95 ms | Rust before / after p99 ms |
|---:|---:|---:|---:|---:|---:|
| 1 | 24.887 | 26.527 / 25.881 | −3.73% to +1.58% | 100.403 / 101.000 | 108.741 / 109.057 |
| 16 | 67.727 | 70.175 / 69.844 | −11.58% to +3.36% | 422.175 / 418.679 | 498.972 / 485.799 |
| 64 | 28.269 | 71.483 / 63.196 | −16.79% to +5.35% | 1575.214 / 1490.426 | 1711.396 / 1618.087 |

The observed candidate medians were lower at all three concurrencies,
and each paired range included a win and a loss. At c64 the candidate
spent 9.358 s throttled in MySQL versus 6.613 s for the control. This run
does not establish a throughput gain from eliminating the row copies.

### History payload ownership

Run 48122543508 on AMD EPYC 9V74 ran Go, Rust with the MySQL row change,
and Rust with both copy changes. The Go SHA256 matched the other runs.
The Rust control and candidate SHA256s matched their respective MySQL
drop-in runs above. Each measurement completed 1,000/1,000 workflows.

| Concurrency | Go workflows/s | Rust before / after workflows/s | Paired change range | Rust before / after p95 ms | Rust before / after p99 ms |
|---:|---:|---:|---:|---:|---:|
| 1 | 17.014 | 22.809 / 21.974 | −12.79% to +2.30% | 119.677 / 137.102 | 230.895 / 290.205 |
| 16 | 39.049 | 66.795 / 54.304 | −30.90% to −8.86% | 440.043 / 527.855 | 673.454 / 857.063 |
| 64 | 19.859 | 53.907 / 54.818 | −17.96% to +7.50% | 1961.618 / 2368.487 | 2132.396 / 2617.896 |

The c16 control won each of the three pairs. The candidate c64 median
was higher, but the median paired ratio favored the control. This
comparison does not show a throughput improvement from the history
payload change. It is one runner sample, and the c16 drop warrants
attention if considering the change independently of the Go comparison.

## Final all-Rust comparisons

### Run 48130593260, AMD EPYC 7763

All measurements completed 1,000/1,000 workflows. Rust throughput
won in all 15 pairs. The Go SHA256 matched the earlier runs and all
three Rust SHA256s matched the final MySQL drop-in values above.

| Concurrency | Go / Rust workflows/s | Rust vs Go | Go / Rust p50 ms | Go / Rust p95 ms | Go / Rust p99 ms |
|---:|---:|---:|---:|---:|---:|
| 1 | 23.041 / 25.412 | +10.29% | 41.322 / 26.472 | 51.473 / 99.876 | 98.472 / 101.818 |
| 16 | 42.714 / 63.548 | +48.77% | 379.618 / 253.939 | 507.616 / 328.810 | 560.454 / 361.384 |
| 64 | 21.600 / 59.625 | +176.04% | 3399.355 / 1221.376 | 4152.578 / 1367.864 | 5244.763 / 1427.012 |

The five individual Rust-over-Go throughput deltas ranged from
+8.05% to +14.21% at c1, +45.60% to +49.63% at c16, and +172.82% to
+180.12% at c64.

At c64, median History CPU usage was 43.965/11.523 s (Go/Rust), and
History throttling was 19.123/0.099 s. MySQL used 36.314/24.869 CPU-s,
with 0.153/4.757 s of throttling. At c1 neither service was throttled.
The Rust c1 tail plateau matches the previously observed queue limiter.

### Run 48140014351, AMD EPYC 9V74

All measurements completed 1,000/1,000 workflows. Go and all three Rust
binary SHA256s matched run 48130593260. The two runs used separate runner
instances and CPU models.

| Concurrency | Go / Rust workflows/s | Rust vs Go | Go / Rust p50 ms | Go / Rust p95 ms | Go / Rust p99 ms |
|---:|---:|---:|---:|---:|---:|
| 1 | 20.249 / 21.090 | +4.15% | 34.853 / 22.442 | 119.493 / 170.105 | 268.919 / 242.817 |
| 16 | 36.374 / 66.954 | +84.07% | 348.024 / 200.176 | 878.866 / 501.414 | 1260.353 / 730.472 |
| 64 | 21.349 / 64.304 | +201.21% | 3108.291 / 1025.093 | 4961.579 / 1663.613 | 6015.843 / 2183.098 |

Rust won 13/15 individual pairs. Paired throughput deltas ranged from
−2.45% to +45.16% at c1, −0.43% to +127.20% at c16, and +94.79% to
+265.64% at c64. At c64, median History CPU usage was 33.783/9.700 s
(Go/Rust), with 10.951/0.029 s of History throttling. MySQL used
26.333/18.211 CPU-s, with 0.027/0.878 s of throttling.

## Conclusion

The final cluster exceeded Go median throughput at all three
concurrencies in both unprofiled runs, winning 28/30 pairs. The
unmodified all-Rust control already showed the same direction. The
one-run change-isolation results do not attribute the throughput lead
to either copy optimization. The c1 p95 remained about 48–51 ms higher
on Rust, and c1 p99 moved in different directions on the two runners.
This branch retains both changes as isolated commits for review. The
validation applies to the same Rust tree `14d29efd40ab33df20fd886f302c172ac44ed855`;
the different workflow heads above contain only intervening memory edits.

## Published v0.5.1 throughput

The published Linux amd64 image completed 13,500 measured workflows with
zero errors. At concurrency 128 it sustained 57.74 workflows/s with MySQL
using 1.40 of its 1.5 allotted CPU cores. Read-only counters showed little
row-lock time even at concurrency 256. The History trace located the
largest tail gap between Matching acknowledging a decision and History
receiving its task-start RPC. The next experiment traces decision
persistence, discovery, claim, and the outgoing RPC in native Matching.
[Profiling results and reproducible evidence](evidence/v051-throughput-20261209.md)

Native Matching tracing put the decision tail in the backlog behind the
dispatch head. Median task discovery was below one millisecond and the
tail decisions spent 1.52–1.84 seconds reaching the head. The same-image
two-versus-four-poller trial raised MySQL CPU per completion in both
pairs and had higher p99 in both. Keep the two-poller workload and measure
MySQL connection churn and per-workflow statement work next.
[Matching trace and poller comparison](evidence/matching-decision-trace-20261209.md)

At c128 the published image with History default-store `maxIdleConns: 20`
gained 43–89% in middle-half throughput across two 6,000-workflow pairs,
with zero errors. History opened about 84% fewer MySQL connections, and
both the mixed MySQL gate and the fault-and-restart soak passed. The
configuration is opt-in and keeps the caller's max-open cap. Durable
History appends and fenced execution-state mutations are the next
recurring SQL costs to investigate.
[Pool settings, limits and evidence](evidence/mysql-pool-churn-20261209.md)

The MySQL current-execution write guard now fetches only `run_id` from
the row it already locks. Both measured pairs sent 18–19% fewer MySQL
response bytes. The cleaner pair improved throughput 5.4% and History CPU
per workflow 3.9%. MySQL throttling in one control cell limits the
throughput estimate. Fresh workspace, mixed Go/Rust, Go-peer SDK, and
restart gates passed at the integrated Rust tree. The benchmark and gate
harnesses remain on the experiment branch for reproduction.
[Projection patch evidence](evidence/history-mysql-current-run-projection.md)

## Low-end throughput and binary size, 2026-12-10

The objective now includes a smaller binary footprint alongside the 100×
sustained throughput target. Keep the original frozen MySQL echo results
as historical measurements. Establish a separate matched low-end control
before calculating a gain for constrained hosts. The initial test envelope
uses two eligible logical CPUs, with the shared memory ceiling and actual
cgroup usage recorded in the run. Report successful workflows per second,
p95 and p99, CPU per completion, aggregate and component peak memory, and
errors. Keep workload, SDK, retry and durability behavior comparable.

Use the verified Linux amd64 v0.5.1 image to measure shipped executable,
compressed, and image sizes. Record each Rust executable independently
of the Go CLI and schema utilities. Compare equivalent-feature builds
before attributing a size improvement to compiler or linker settings.
Validate retained features and measure performance on a matching control.
[Published image digests and executable hashes](release-v0.5.1-20261209.md)

The two-CPU MySQL control sustained a median 38.99 workflows/s and used
1,286.5 MiB peak stack memory. One Tokio worker reduced CPU per completion
2.7–5.3% across three pairs. Throughput and p99 went in both directions,
so the setting remains opt-in. The idle-pool follow-up tested
`maxIdleConns: 20` in the same two-CPU envelope. Across three same-runner
pairs, throughput rose 27.9–30.5% and CPU per completion fell 23.9–25.4%.
The stock control reached 74.39–76.03 workflows/s on that Intel runner.
[Idle-pool results](evidence/low-end-history-pool-20261210.md)
[Two-CPU evidence](evidence/low-end-mysql-runtime-20261210.md)

At the equal per-container quotas, the durable PostgreSQL comparison
completed 2.51× and 2.59× as many workflows per second as MySQL. Its database
CPU per 1,000 completions fell from 25.8–26.0 seconds to 9.4–9.5 seconds.
The shared two-CPU comparison completed all 24,000 workflows. PostgreSQL
throughput changed +6.80% and −22.83% in the two pairs, while sampled peak
stack memory fell in both. The experimental PostgreSQL History statement
cache reduced History CPU per completion and increased throughput in all
three pairs on the per-container quota fixture. It passed focused CI and
the PostgreSQL fault gate. This is a candidate for a fresh two-CPU
comparison on current source. [Backend and cache evidence](evidence/sql-backend-capacity-20261210.md)

Full-feature release packaging on master strips the distribution
executables after linking. The tested control and stripped build used
483.2 and 339.3 MiB of raw binaries, a 29.8% reduction. All packaged
SDK smoke checks passed. At `a3c56160c`, ThinLTO with 16 codegen units
increased the Rust archive by 4.8% and full OCI layer bytes by 3.0%
versus LTO off. Both variants passed packaged MySQL and DynamoDB Local SDK
smokes. The production publish workflow uses LTO off. The v0.5.1
compression control uses identical xz settings to the compact archive.
[LTO comparison](evidence/release-lto-split-20261210/README.md) ·
[Published package control](evidence/compact-package-baseline-20261210/README.md) ·
[Size and checksum evidence](evidence/release-footprint-20261210.md)

The compact build at `5609836e6` uses one executable for all four service
processes, with three hard-linked launch names. It passed fresh workspace
CI and packaged MySQL SDK smoke. The installed ELF is 62.08 MiB and the
tool-free archive is 18.12 MiB. The compact target excludes DynamoDB.
Native Ubuntu qualification of that exact archive passed the SQLite
restart gate, where the original workflow advanced after all four
processes were killed. The paired two-CPU MySQL workload completed
36,000 workflows with zero errors. Against the same-source split
executables, the compact profile changed full-window throughput by
−5.3%, middle-half throughput by −10.5%, p99 by +36.6%, and CPU per
workflow by +5.7% at the median pair. Sampled stack memory differed by
less than 7 MiB in every pair. The profile comparison includes
optimization level, role linkage, and the Worker allocator.
[Compact package evidence](evidence/compact-cadence-binary-20261210.md) ·
[SQLite restart gate](https://github.com/auenkr/cadence-rust/actions/runs/48485247088) ·
[MySQL performance comparison](evidence/compact-mysql-runtime-20261210.md)

The opt-in build without MongoDB measured 57.08 MiB installed and
16.68 MiB compressed, leaving 23.15 MiB to cut to the installed-size
target. It passed packaged MySQL SDK smoke and disabled-MongoDB config
checks. Fresh workspace CI passed with MongoDB enabled by default.
[Build and checksums](evidence/compact-optional-mongodb-20261210.md)

Packed relative relocations saved 3,024,096 installed bytes from the
62.08 MiB shared executable with MongoDB. The 59.19 MiB result passed
the packaged MySQL SDK smoke. Safe identical-code folding produced
identical bytes to the lld control with folding disabled. The reported
symbol sizes provide candidates for reducing Rust code duplication.
[Linker comparison and symbol attribution](evidence/compact-binary-size-attribution-20261210/README.md)

The combined MongoDB-free compact package with packed relocations
measured 54.26 MiB installed and 16.53 MiB compressed. The SQLite-only
startup package measured 51.94 MiB installed and 15.88 MiB compressed,
leaving 18.01 MiB to cut to the installed-size target. Both packages
passed native SQLite restart, preserving the original run and both WAL
database files. The combined image also passed the MySQL TChannel SDK
smoke. Fresh default-feature workspace validation passed on both
branches. These measurements apply to opt-in Linux amd64 packages.
[Combined and SQLite-only package evidence](evidence/compact-relr-20261210.md)

Sharing one tonic unary path across 45 forwarded Frontend RPCs saved
503,808 installed bytes on the original compact build profile. Fresh
workspace CI, both packaged MySQL SDK smokes and the 299-check Go-peer
gate passed. Cross-cluster gRPC forwarding passed in both builds. The
two-cluster gate reproduced four TChannel schedule failures on both
builds because of reserved headers. Forwarding throughput under load
remains unmeasured.
[Frontend RPC size and compatibility evidence](evidence/frontend-grpc-compact-size-20261210/README.md)

Combining the SQLite-only startup build and shared Frontend gRPC path at
`e156f73d5` produced a 53,964,944-byte installed ELF (51.46 MiB) and a
16,551,072-byte archive (15.78 MiB). The file is 18,386,761 bytes above the
installed target. The package passed native four-service SQLite SIGKILL
and recovery, preserving both WAL database inodes, and the SDK completed
20 fresh echo workflows. Fresh workspace CI passed 4,093 tests and the
mixed Go/Rust gate passed all 299 single-cluster checks. The package
evidence ZIP matched GitHub's SHA-256. The three-arm comparison completed
54,000 c128 workflows with zero errors. Compact SQLite delivered 62.98
median workflows/s and 1.83–2.21× the paired MySQL control throughput.
Full-feature SQLite delivered 61.05 median workflows/s and used less
CPU per success than compact SQLite in all three rounds. The MySQL
control matched the original executable and SDK hashes and measured
30.49 median workflows/s on this runner.
[Package evidence](https://github.com/auenkr/cadence-rust/actions/runs/48492381062/artifacts/16376612750) ·
[Native recovery](https://github.com/auenkr/cadence-rust/actions/runs/48492381062) ·
[Workspace CI](https://github.com/auenkr/cadence-rust/actions/runs/48492380863) ·
[Mixed gate](https://github.com/auenkr/cadence-rust/actions/runs/48492533259) ·
[Pinned input builds](https://github.com/auenkr/cadence-rust/actions/runs/48492606403) ·
[Throughput comparison](https://github.com/auenkr/cadence-rust/actions/runs/48493670238) ·
[Per-cell data and hashes](evidence/compact-sqlite-benchmark-20261210.md)

The final binary-size experiment compiled Kafka clients and the Cassandra,
MySQL, and PostgreSQL drivers out of the opt-in SQLite package. The three
same-source packages measured 50,357,136 bytes without Kafka, 47,921,936
bytes without Kafka and Cassandra, and 46,668,048 bytes without the
remote SQL drivers as well. The final tool-free archive measured
14,182,280 bytes. All three package checks and the fresh default-feature
workspace gate passed at `14fce2a34`. Native SQLite recovery preserved
WAL mode and the workflow's open visibility row after all four services
were killed. The same SDK workflow resumed, 20 fresh workflows passed,
and all 20 unsupported startup attempts were rejected. This closes the
size experiments for this phase. Development now prioritizes workflow
throughput, CPU cost, and tail latency on the constrained-host benchmark.
[Checksums and reproduction](evidence/compact-sqlite-driver-pruning-20261210.md) ·
[Package comparison and recovery](https://github.com/auenkr/cadence-rust/actions/runs/48495313431) ·
[Workspace gate](https://github.com/auenkr/cadence-rust/actions/runs/48495312861)

The [two-CPU SQLite comparison](https://github.com/auenkr/cadence-rust/actions/runs/48473250796)
passed at `7a4f2b261` with the same all-Rust image and SDK driver in both
arms. Two alternating pairs of 6,000 measured c128 workflows per arm
completed with zero errors. Disk-backed SQLite in WAL mode completed
184.85 and 185.75 workflows/s versus 107.26 and 104.07 for PostgreSQL
(1.72× and 1.78×). Middle-half throughput was 182.93 and 183.02
workflows/s with SQLite, versus 106.90 and 103.33 with PostgreSQL.
Sampled stack memory peaked at 364–370 MiB with SQLite and 878–880 MiB
with PostgreSQL. Both stacks shared two logical CPUs on an Intel Xeon
6975P-C runner. The SQLite stack used an 896 MiB aggregate container cap,
and the PostgreSQL stack used a 1,920 MiB cap.
[Metrics and reproduction](evidence/low-end-sqlite-capacity-20261210.md)

The two-CPU MySQL baseline of 38.99 workflows/s puts the 100× target at
3,899 workflows/s. On two fully available cores that leaves at most
0.513 CPU-ms per completion. The measured SQLite stack used 9.10–9.12
CPU-ms per completion, including about 5.01–5.03 in History. Even
eliminating History CPU entirely would leave roughly eight times the
target CPU budget. The same-run SQLite adapter comparison will measure
the CPU effect of the current patch. The patch passed recovery at
`22f7f8f29`, including acknowledged signals and the same workflow and
visibility files. The CPU figures set a capacity bound. A paired run
against the original MySQL control on the same host is needed to measure
the end-to-end throughput ratio.
[SQLite crash recovery](https://github.com/auenkr/cadence-rust/actions/runs/48486352703) ·
[v0.5.0 data upgrade](https://github.com/auenkr/cadence-rust/actions/runs/48486356857) ·
[SQLite adapter A/B](https://github.com/auenkr/cadence-rust/actions/runs/48509172656)

The first adapter benchmark stopped before measurement because the
Compose fixture hardcoded the candidate image. Commit `0cb921fc3` fixed
per-service image selection and verified the source revision of reused
control binaries. The next preflight completed 20 SDK workflows per arm,
then stopped before measurement because the report expected SDK CPU
and sampled aggregate memory fields. Commit `e38ad09f3` restored the
original collectors for both fields. The candidate Rust tree stayed the
same across both harness fixes.
[First attempt](https://github.com/auenkr/cadence-rust/actions/runs/48486433728) ·
[Second attempt](https://github.com/auenkr/cadence-rust/actions/runs/48500730417) ·
[History CPU profile retry](https://github.com/auenkr/cadence-rust/actions/runs/48509178537) ·
[Activity-heavy retry](https://github.com/auenkr/cadence-rust/actions/runs/48509184469)

At exact workflow head `e38ad09f31e7cc97c7c1039fb06c9ffc4339bf6d`,
the two activity-heavy pairs completed 6,000 workflows with ten
activities each and zero errors. The offered rate was 15 workflows/s.
History CPU per completion fell 2.38–8.41%, stack CPU fell 0.88–6.39%,
and sampled peak stack memory rose about 2.5 MiB. Rate and p99 stayed
close at the capped load. In a separate profiled echo pair, History
CPU per completion fell from 6.664 to 6.332 ms and inclusive SQLite
prepare and parser stacks fell from about 5.2% to 1.9% of sample weight.
The unprofiled saturation comparison completed 48,000 workflows with
zero errors and improved full-window throughput in all four alternating
pairs on an AMD EPYC 7763 runner. Median paired throughput rose 6.82%,
History CPU per completion fell 7.93%, stack CPU fell 5.23%, and p99
fell 7.65%. Peak stack memory rose 0.77% on median. Fresh workspace
CI, same-file SIGKILL recovery, and v0.5.0 SQLite file reopen passed on
the same Rust tree, which was integrated in master at `dc630f576`.
The separate opt-in SQLite-only package comparison completed another
48,000 workflows without errors. Median throughput rose 2.52% and
p99 fell 6.37%, with one pair losing 1.23% throughput. The compact
candidate passed native SIGKILL recovery and measured 46,668,816
installed bytes. Its package workflow is retained on the experiment branch.
[Integration and compact qualification](evidence/sqlite-adapter-integration-20261210.md) ·
[Saturation cells, recovery, and exact hashes](evidence/low-end-sqlite-adapter-20261210.md) ·
[Activity benchmark raw evidence](https://github.com/auenkr/cadence-rust/actions/runs/48509184469/artifacts/16390398337) ·
[History profile raw evidence](https://github.com/auenkr/cadence-rust/actions/runs/48509178537/artifacts/16391581977)

The [packaged tools experiment](evidence/packaged-tool-footprint-20261210.md)
reduced the deterministic tooling archive from 94.3 MB to 48.6 MB. The
Rust binaries had identical SHA-256s, and packaged MySQL and DynamoDB Local
SDK smoke passed. The [assembled image comparison](https://github.com/auenkr/cadence-rust/actions/runs/48474321183)
reduced total compressed layers from 273.4 MB to 227.4 MB (16.8%) with the
same Rust executables. The release workflow enables the qualified Docker
build flag for future packages.

Frontend and Matching passed the packaged MySQL and DynamoDB Local SDK
smoke in one process using History as the bootstrap seed on a single
host. The stock seed list blocked startup when both roles shared a
process. The paired two-CPU capacity run lowered peak Cadence memory
by 5.2 and 10.6 MiB, while throughput changed by −0.5% and +2.4%.
All 24,000 workflows passed. [Startup and capacity evidence](evidence/frontend-matching-colocation-20261210.md)

The local Matching dispatch candidate removes the loopback socket and
HTTP/2 from decision and activity polls when Ringpop routes them to the
co-located Matching service. The candidate uses the existing gRPC codecs,
metadata middleware, and Matching handler. The initial runnable source
`abd05a7bfb28432473ed58774d61456533e9ed99` passed fresh workspace CI.
The mixed gate's Rust Frontend log recorded a Tokio worker stack
overflow. Commit `a275680da86c3e8ec73f91e2a37fe5bdf0065749` runs the
local handler on a separate cancellable Tokio task. The corrected
candidate is under hosted validation.
Both mixed arms passed the SDK and restart checks with the same debug
binary and reproduced the same three ConfigStore assertions. The
SQLite benchmark completed 24,000 workflows with zero errors and the
same running binary hashes. Direct Matching polls lifted throughput by
15.72% and 8.45% across the reverse-order pairs. CPU per success fell
6.27% and 5.25%, and p99 fell 11.55% and 26.86%. The benchmark job
failed its recovery phase because the fixture killed the SDK worker's
shell wrapper. The corrected repeat used the same executable hashes
and passed queued-signal recovery. Across its 24,000 completions,
local throughput changed by −12.99% and +37.58% and p99 by +47.86%
and −46.07%. The network controls differed by 33.4% on that runner.
The CPU savings in the kernel did not translate into a repeatable
end-to-end gain. The branch archived the experiment, preserving the
benchmark and runtime at `923b42c4c` in its history.
[First workspace CI](https://github.com/auenkr/cadence-rust/actions/runs/48501501837) ·
[Stack overflow logs](https://github.com/auenkr/cadence-rust/actions/runs/48501506704/artifacts/16381199117) ·
[Same-binary benchmark and SQLite recovery](https://github.com/auenkr/cadence-rust/actions/runs/48504877247) ·
[Workspace CI](https://github.com/auenkr/cadence-rust/actions/runs/48504876065) ·
[Mixed Go/Rust SDK gate](https://github.com/auenkr/cadence-rust/actions/runs/48504881470) ·
[Mixed network control](https://github.com/auenkr/cadence-rust/actions/runs/48507051075) ·
[Repeat and corrected recovery](https://github.com/auenkr/cadence-rust/actions/runs/48510420510) ·
[Per-cell data and binary hashes](evidence/frontend-matching-local-poll-20261210.md)

The compiler-policy build compared two compact packages at Rust source
`da97f8500a0b45c76318eed2692212b047e9e460` and workflow head
`501f6fb549c4021807f7d46585760446c7b86d2e`. Optimizing History and
Persistence with `opt-level=3` raised the installed ELF from 56,891,280
to 77,870,096 bytes and the archive from 17,338,204 to 22,806,952 bytes.
The package manifest records ELF SHA-256
`587eaef1a8d6c13bcb21d81d335723e761b345f589c12d2aaa54180f1177fb0e`
for the size-optimized control and
`470b8f204b72b33d648892a58bcdf283818ef000b4d2dc665044bcadd89f5b04`
for the candidate. Fresh workspace CI and native SQLite crash recovery
passed, including 20 fresh TChannel SDK echo workflows. The first MySQL
job stopped before measurement when its image layout failed the
hard-link assertion. Workflow head `2f0a978e7` installs the executable
and creates the role links in one image layer. The retry downloads the
original archives, skipping the package build. The retry completed
36,000 workflows without errors. Median paired throughput improved by
10.5% over the full window and 11.2% over the middle half. Median p99
fell 17.1%, and History CPU per success fell 8.0%. Full throughput
rose in all three pairs. The first pair's middle-half rate fell 5.6%
and p99 rose 24.1%.
[Build manifests](https://github.com/auenkr/cadence-rust/actions/runs/48494427966/artifacts/16379104022) ·
[Workspace CI](https://github.com/auenkr/cadence-rust/actions/runs/48494435258) ·
[First run and passing SQLite recovery](https://github.com/auenkr/cadence-rust/actions/runs/48494427966) ·
[MySQL retry](https://github.com/auenkr/cadence-rust/actions/runs/48502444583)

The separate persistence-only `opt-level=2` comparison at `b0b987c6c`
completed 36,000 workflows with zero errors and passed native SQLite
recovery and fresh workspace CI. Paired full throughput changed by
+6.8%, +13.0%, and −21.7%. The middle-half changes were +6.8%, +10.3%,
and −22.3%. The third pair also raised p99 by 19.8% and system CPU per
success by 8.7%. That result leaves a repeatable throughput gain
unverified. The candidate measured 62,635,408 installed bytes and
18,876,404 archive bytes. ELF SHA-256 was
`3bf398932a55a2cb2f7243742c75b46d67aabccffcfc5f4b3b18fd1ffd4bb425`.
[Compiler comparison and exact manifests](evidence/compact-compiler-policy-20261210/README.md) ·
[Benchmark and recovery](https://github.com/auenkr/cadence-rust/actions/runs/48502653891) ·
[Benchmark artifact](https://github.com/auenkr/cadence-rust/actions/runs/48502653891/artifacts/16385174332) ·
[Fresh workspace CI](https://github.com/auenkr/cadence-rust/actions/runs/48502704194)

Frontend CPU profiling attributed about 16% of sampled weight to shared
outbound HTTP/2 and 13–14% to History branch reads inside Frontend.
The two profiled cells added 3.4% and 6.2% Frontend CPU per completion,
so a separate unprofiled release comparison measured the candidate.
Deferring the Thrift schedule callback had a median throughput change
of −0.09% and raised Frontend CPU per completion by 0.49% across four
alternating pairs. All 48,000 workflows succeeded, fresh workspace CI
passed, and the 299-step mixed Go SDK gate was green. The branch retired
the candidate. Its Rust tree matches the pinned master control.
[Profile and release results](evidence/frontend-throughput-profile-20261210.md) ·
[Profile artifact](https://github.com/auenkr/cadence-rust/actions/runs/48507262660/artifacts/16390552720) ·
[Release A/B artifact](https://github.com/auenkr/cadence-rust/actions/runs/48508200100/artifacts/16392163942)

The streaming History encoder produced byte-identical ThriftRW batches
with 39–44% lower isolated encoding CPU. The named encoder accounted for
0.35% of the stock History CPU profile, and `sqlite3_step` accounted for
about 19% of inclusive sample weight. Echo throughput improved by
0.20–0.89% across two pairs, and the ten-activity workload lost
0.92–1.17%. All 30,400 workflows succeeded. Fresh workspace CI, SQLite
crash recovery and v0.5.0 reopen, mixed SDK recovery, and the Go/Rust
History swap passed. The service-level throughput benefit remains
unconfirmed, so the implementation remains on its experiment branch.
[Codec and workflow results](evidence/history-codec-hotpath-20261210.md) ·
[Echo benchmark](https://github.com/auenkr/cadence-rust/actions/runs/48510688082) ·
[Activity benchmark](https://github.com/auenkr/cadence-rust/actions/runs/48510961387)

The low-end SQLite kernel diagnostic measured about 12.3 History
workflow-WAL sync calls per completion in both observed saturation cells.
Their summed syscall time was 4.85–4.86 ms per completion with tracing
enabled, including descheduling. The observer reduced throughput about
6% against adjacent same-binary controls. At 3,899 workflows/s, keeping
the observed call count would require about 48,000 History workflow-WAL
sync calls/s. A single serialized sync stream would have roughly 21 µs
wall time per call even if every other phase were free. This conditional
budget identifies a second scaling constraint beyond the stack CPU bound.
It motivates testing whether storage work can be amortized while retaining
the current durability and acknowledgment guarantees.
[Connection and WAL contention evidence](evidence/sqlite-contention-20261210.md) ·
[Kernel observation](https://github.com/auenkr/cadence-rust/actions/runs/48521447226/artifacts/16392333889) ·
[Low/high concurrency control](https://github.com/auenkr/cadence-rust/actions/runs/48525964117/artifacts/16398317976)

A two-CPU SQLite replay tested whether independent History writes could
share a commit through savepoints. It reduced WAL syncs from about 12.1
to 3.1 per synthetic workflow and reached up to 1.75× eager throughput.
A fault triggered by workflow B's payload preserved workflow A's eager
commit, while shared commit returned errors to both callers and lost
both operations on reopen. Savepoints preserved statement-level conflict
handling but could not isolate an outer commit failure. The experiment
was rejected for runtime use. Its SIGKILL checks cover process loss,
and the replay establishes no SDK throughput gain.
[Replay and fault evidence](evidence/sqlite-write-batching-20261210.md) ·
[Hosted artifact](https://github.com/auenkr/cadence-rust/actions/runs/48534124727/artifacts/16400517351)

The separate Matching reader candidate skips blocking admission only
after a fetched turn has no unread tasks. With identical Rust sources,
fresh workspace CI at `f1194c531` and the corrected SQLite mixed gate
at `d00750d04` passed. The gate confirmed recovery with the existing
Go SDK and durable activity drain across three partitions after the
Matching owner was killed. The standalone Matching binary SHA-256 was
`a17b57238681c5d9009ded86008283f13648bb1f6d3767c516d7dffb462c8d4d`.
The release performance comparisons are pending.
[Workspace CI](https://github.com/auenkr/cadence-rust/actions/runs/48531234629) ·
[Recovery evidence](https://github.com/auenkr/cadence-rust/actions/runs/48535076968/artifacts/16401515538) ·
[Echo comparison](https://github.com/auenkr/cadence-rust/actions/runs/48531234647) ·
[Activity comparison](https://github.com/auenkr/cadence-rust/actions/runs/48531234425)

The Frontend History-read candidate removed three payload copies, and
all 48,128 release benchmark workflows passed. Median Frontend CPU per
completion rose 0.13% in echo and 0.41% in long history. Echo throughput
and tail changes varied substantially, and middle-half throughput fell
in both long-history pairs. The candidate stays archived. In profiled
long histories, decoding accounted for 13.4–15.6% of Frontend CPU sample
weight, making it a larger measured cost than materializing SQL rows
outside SQLite. The profiling runs used separate runners for each page
size, so their figures do not establish the impact of changing page size.
[Release and profiling evidence](evidence/frontend-history-read-cpu-20261210.md) ·
[Echo artifact](https://github.com/auenkr/cadence-rust/actions/runs/48525694590/artifacts/16405984029) ·
[Long-history artifact](https://github.com/auenkr/cadence-rust/actions/runs/48525931335/artifacts/16408095635)

The Matching baseline runs at harness head `710105fb489186f84ee48b89edcc8c355f8b43f1`
completed all 30,000 measured c128 workflows with zero failures. Each
run used identical Rust executable hashes between its two baseline arms.

| Baseline | Control / second arm workflows/s | Control / second arm Matching CPU-ms per workflow | Artifact |
| --- | ---: | ---: | --- |
| Echo, unprofiled | 112.37 / 109.38 | 2.644 / 2.730 | [Report](https://github.com/auenkr/cadence-rust/actions/runs/48530317572/artifacts/16403512095) |
| Echo, profiled | 140.30 / 133.78 | 2.058 / 2.039 | [Report](https://github.com/auenkr/cadence-rust/actions/runs/48530317580/artifacts/16401963548) |
| Ten activities, fixed rate, unprofiled | 14.94 / 14.95 | 7.282 / 7.283 | [Report](https://github.com/auenkr/cadence-rust/actions/runs/48530317456/artifacts/16401672487) |
| Ten activities, fixed rate, profiled | 14.95 / 14.95 | 8.438 / 8.428 | [Report](https://github.com/auenkr/cadence-rust/actions/runs/48530317543/artifacts/16401948401) |

The Matching `cadence-server` SHA-256 was
`bb3d040a9bcfa092c55f60629b8f8002f441fd91cdde85ae0698c4863b0562aa`
for the unprofiled runs and
`dbf29aa0a98aaef3d0c317489595fa4bf49172f9956d0de54f71c21f77a9762d`
for the profiled runs. Per-cell rates and completion counts come from
`paired-benchmark/result-*-c128.json`. Matching CPU comes from the
Matching container's cumulative CPU delta in `resources-*-c128.json`,
divided by successful workflows.

In the 199 Hz Matching perf captures, 51.9–52.7% of echo sample weight
and 60.0–63.7% of activity sample weight had an `h2::` frame anywhere
in the stack. Matching HTTP/2 handling is a substantial area to
investigate. The inclusive weight includes work performed under HTTP/2
and cannot be interpreted as CPU recoverable by removing transport.
Profiled and unprofiled runs used different runners, so the cross-run
rates cannot establish profiler overhead.

The Matching admission comparisons completed at candidate
`f1194c5315a4df1682d3d6633170afce2d18d1ff` against `dc630f576`. The
Matching-only substitution tested 48,000 echo workflows and 6,000
ten-activity workflows, all successful. Each workload had its own
AMD EPYC 9V74 runner with two logical CPUs assigned to Cadence. The
table lists medians of candidate/control changes within alternating
pairs. Middle-half rates use the elapsed time between the 25th- and
75th-percentile successful completion timestamps.

| Workload | Full / middle throughput | Matching CPU per completion | p99 | Sampled stack peak | Verified artifact |
| --- | ---: | ---: | ---: | ---: | --- |
| Echo, four pairs | −4.70% / −6.11% | +1.29% | +8.47% | −0.56% | [Report](https://github.com/auenkr/cadence-rust/actions/runs/48531234647/artifacts/16407554215) |
| Ten activities, two pairs at 15 starts/s | −0.04% / +7.51% | +0.71% | +19.63% | −0.35% | [Report](https://github.com/auenkr/cadence-rust/actions/runs/48531234425/artifacts/16406189097) |

Echo middle-half throughput fell in every pair. Activity p99 rose in
both pairs. The candidate stays off master despite passing workspace
and restart qualification. Both reports used SDK SHA-256
`82c24d811f95644ca5680f2c615ef6058f505449da447d3ba8c666102b237277`,
control Matching SHA-256
`bb3d040a9bcfa092c55f60629b8f8002f441fd91cdde85ae0698c4863b0562aa`,
and candidate Matching SHA-256
`d0cf42057097a1239ca30c46efddb4a256578d873cbce738145670ab7af99385`.
Both downloaded ZIPs matched their GitHub Actions artifact digests.

The History SQLite timer cursor is also retired. The composite seek
used 96.5% fewer VM steps per timer read in the activity diagnostic.
On the compact durable SQLite package, paired middle-half throughput
fell 13.71% for echo and 25.04% for activities. History CPU per
success rose 2.43% and 4.93%, respectively. All 54,400 workflows
succeeded. The full-feature run stopped before measurement, so these
performance results apply to the compact build. Fresh Clippy, 4,094
workspace tests, same-file SIGKILL recovery, v0.5.0 reopen, and mixed
Go peer SDK runs passed. The benchmark ZIP matched the hosted digest.
[Benchmark artifact](https://github.com/auenkr/cadence-rust/actions/runs/48545340522/artifacts/16406639649) ·
[Reproduction and exact hashes](https://github.com/auenkr/cadence-rust/blob/e3f63f0a8/memory/evidence/history-sqlite-hotpath-20261210.md)

History scheduler diagnostics measured 107.70–108.83 Linux context
switches and about 9.49–9.54 Tokio worker-core handoffs per successful
c128 echo. The probes also measured about 8.8 stack CPU-ms per echo with
recording disabled. The two-CPU target of 3,899 workflows/s allows
0.513 CPU-ms per workflow. Removing all measured History CPU would
still leave 4.17–4.19 CPU-ms in the other roles on those runs. In the
separate on-CPU profile, most explicitly attributed scheduler weights
were on stacks with a SQL or sync frame.
[Diagnostic](https://github.com/auenkr/cadence-rust/actions/runs/48538271826) ·
[Exact metrics and reproduction](https://github.com/auenkr/cadence-rust/blob/f9d42e120bf1db08ef6d6c6b32357cf9b7c7f93d/memory/evidence/history-scheduler-handoff-20261210.md)

The scheduler's priority-lookup candidate at `dee9567b` passed the
fresh workspace, SQLite SIGKILL, and mixed Go recovery gates. The
release benchmark completed all 57,000 workflows. Echo performance
varied between pairs. In the three activity pairs, p99 increased in
every pair (median +138.95%) and median stack CPU per completion rose
10.74%. The candidate was reverted. The next experiment targets SQL
blocking handoffs with the existing serialized execution and durability
boundaries intact.
[Verified benchmark artifact](https://github.com/auenkr/cadence-rust/actions/runs/48541881023/artifacts/16415500257)

Matching-to-History channel reuse at `abd777def` saved CPU in each of
four alternating pairs with 48,000 successful echoes. Median Matching
CPU per workflow fell 22.83% and stack CPU fell 7.00%. Full throughput
fell and p99 rose in three pairs. The candidate was archived for its
inconsistent workflow-level results. The corrected stock wire profile
counted 2.065–2.082 new Matching-to-History TCP streams per completion
across 24,000 successful SDK workflows. The stream counts matched the
sum of decision-start and activity-start request headers in each cell.
The mixed Go History churn gate passed all 312 checks, with 1,373
workflows completed during churn.
[Verified paired benchmark artifact](https://github.com/auenkr/cadence-rust/actions/runs/48536270990/artifacts/16410289849) ·
[Verified corrected wire artifact](https://github.com/auenkr/cadence-rust/actions/runs/48572268992/artifacts/16424921592) ·
[Exact hashes and reproduction](https://github.com/auenkr/cadence-rust/blob/1488a6744/memory/evidence/history-link-transport-20261210.md)

The dedicated History SQLite executor moved selected mutable-state
reads off Tokio workers and reduced measured Tokio core transfers
14.5–17.2%. The unprofiled release comparison completed 48,000
echoes and 6,000 ten-activity workflows with zero errors. Median
paired full throughput rose 0.50% and 0.07%, respectively. Median p99
rose 4.92% and 1.77%. The 89-minute job limit left two complete
activity pairs, with the partial third pair excluded. Fresh workspace
Clippy and tests, same-file SIGKILL recovery, v0.5.0 SQLite reopen,
and mixed Go History restart qualification passed. The experiment
restored the starting Rust tree after the benchmark.
[Verified benchmark artifact](https://github.com/auenkr/cadence-rust/actions/runs/48567706330/artifacts/16425181276) ·
[Exact hashes and reproduction](https://github.com/auenkr/cadence-rust/blob/f2876bdc61222c31a7d22d2ed1a80f3e3bc7a333/memory/evidence/history-sqlite-executor-20261210.md)

The next runtime experiment tests whether giving Matching's durable
task-list transactions an independent SQLite WAL reduces contention
with History. The prior shared-file capture recorded WAL write-lock
conflicts on roughly 60% of Matching's attempts at saturation. A
separate benchmark lane tests the load generator. Its measured
1.609–1.616 CPU-ms per workflow projects a ceiling of about 1,240
workflows/s on two dedicated client CPUs. Certification of 3,899
workflows/s needs confirmed client headroom while preserving the
public SDK calls and reserving the same two CPUs for Cadence.
[SQLite contention](evidence/sqlite-contention-20261210.md) ·
[SDK capacity and target](evidence/low-end-sqlite-capacity-20261210.md)

The durable Go/MySQL SDK CPU intervention completed 16,000 workflows
without errors across its four completed cells. With two stack CPUs,
reducing the client from two CPUs to one changed full throughput from
45.04 to 43.34 workflows/s, with the single SDK CPU at 7.3% utilization.
With two client CPUs and one stack CPU, throughput was 21.94 workflows/s
and the stack was 99.3% busy. The overall job failed after a separate
repeat recorded one `START_TO_CLOSE` timeout. These cells establish
the bottleneck at the observed rate. The clean Go/MySQL client costs
project 6.55–7.85 SDK CPU equivalents at 3,899 workflows/s if the
cost per completion holds. Target-rate client capacity is still to be
measured, and the unchanged-runtime SDK comparison is running.
[Verified CPU intervention artifact](https://github.com/auenkr/cadence-rust/actions/runs/48591003531/artifacts/16427716799) ·
[SDK comparison](https://github.com/auenkr/cadence-rust/actions/runs/48594731723)

## Prioritize changes that remove repeated workflow work

The two-CPU performance effort prioritizes durable write costs and
internal service hops. The prior diagnostic used about 8.8 stack CPU-ms
per echo, versus a 0.513 CPU-ms budget for 3,899 workflows/s. Individual
timer, scheduling and transport tweaks did not yield consistent
workflow-level improvements. The split-WAL comparison measures whether
Matching and History can progress independently in the existing durable
protocol. Next candidates should measure substantial changes to entire
call paths or physical write costs. Keep each operation's visibility,
fencing, failure and acknowledgment behavior, and keep remote Go and Rust
peers on their supported transport. Evaluate gains at the SDK workflow and
recovery level. Standalone cache and tuning experiments are secondary to
this work.
[Split-WAL benchmark](https://github.com/auenkr/cadence-rust/actions/runs/48604605908) ·
[Durable operation boundaries](evidence/history-mysql-durable-write-bound.md) ·
[Earlier single-hop experiment](evidence/frontend-matching-local-poll-20261210.md)

The stock wire captures identify the first set of calls for an
end-to-end co-located History dispatch experiment. Each echo sent about
five Frontend-to-History requests (start, two decision completions,
activity completion and mutable-state poll) and about two
Matching-to-History decision starts. The three-role profile attributed
approximately 0.47–0.50 CPU-ms per workflow to named History transport
frames after scaling each role's share by its own measured CPU. That
estimate covers visible stacks and misses work such as cross-thread
wakeups. It limits the case for another single-link cache or socket
change. A broader candidate should route typed calls to the existing
History service only after resolving exact local shard ownership, with
normal gRPC on redirects and remote peers. Retain caller metadata,
admission, deadlines, cancellation, message limits, error mapping and
the same History handler. Measure removed encode/decode, wakeups, stack
CPU and workflow tails against a same-process control that keeps gRPC.
With the current measured CPU gap, durable storage work remains the
first priority.
[Wire and CPU profiles](https://github.com/auenkr/cadence-rust/blob/1488a6744/memory/evidence/history-link-transport-20261210.md)

The SDK capacity benchmark finished with the existing Go and Rust
server source trees unchanged. On one AMD EPYC 9V74 runner, all 7,200
closed-loop MySQL echoes at c32 completed. The single frozen-driver
cell per implementation measured 34.28 workflows/s for Go and 54.37
for Rust with two logical CPUs assigned to each stack. Driver variants
were single runs and showed no consistent client CPU saving. At a
fixed 22 starts/s, two shards completed all 1,760 workflows across
Go and Rust with shared and separate task queues, no SDK errors or
generator drops, and p99 generator lag below 1.1 ms. One successful Go
workflow completed during drain. The new driver's closed-loop CPU cost
projects 8.13–8.19 client CPU equivalents for 3,899/s. The launch
recipe allocates ten client CPUs across five shards, separate from the
two service CPUs. The experiment qualifies the harness at the observed
rate, and its capacity at the target remains unmeasured.
[Verified compatibility artifact](https://github.com/auenkr/cadence-rust/actions/runs/48594731723/artifacts/16433448981) ·
[Evidence and launch recipe](https://github.com/auenkr/cadence-rust/blob/10bcf05af/memory/evidence/sdk-client-capacity-20261210.md)

## Splitting Matching's WAL reduced contention at saturation

The same-binary, two-CPU SQLite comparison at `6a5c1861d` completed
40,584 Go SDK workflows without errors across 24 cells. Matching's observed
WAL write-lock retries fell from 427 of 643 attempts to zero of 1,252.
Saturated throughput rose 2.6–7.2% for echoes and 6.1–6.2% for
ten-activity workflows, with lower p99 in both pairs for each workload.
Stack CPU per success rose 0.7–1.9% for echoes and 3.8–4.9% for
activities. Middle-half backlog drain throughput fell 0.4–4.4% and
fixed-rate p99 moved in both directions.

Both layouts recovered 24 durable tasks after Matching SIGKILL, advanced
the decision lease range from 1 to 2, and executed every indexed activity
once. The split layout still held one physical decision-task row at the
immediate post-drain snapshot. Default v0.5.0 reopen and fresh Clippy and
4,093 workspace tests passed. The result is retained as a CI fixture.
It does not qualify queue data migration or mixed ownership of the split
store. The verified measurement archive SHA-256 is
`743e9d413f735ace6cd6031e4d3b2d8bd3c0c27f2503621fa6701e1d72d109d5`.
[Run](https://github.com/auenkr/cadence-rust/actions/runs/48606669647) ·
[Report and runtime hashes](https://github.com/auenkr/cadence-rust/blob/235b29dac/memory/evidence/matching-sqlite-split-20261210.md)

The next durable-write experiment tests whether independently recoverable
log records can share a physical flush while preserving Cadence's separate
append and fenced mutation outcomes. Its first gate is fault injection,
including targeted write failure and ambiguous flush failure, before replay
throughput is used to decide whether to develop a runtime candidate.

## Independent History log replay

The replay at `90ec8acfe` passed 14 modeled fault and process-crash
cases. A shared `fdatasync` returned the same EIO whether A's record
survived or disappeared after B failed. Independent shard files let A
acknowledge while B was still paused at an injected write or sync fault.
The parallel replay recovered 351–416 completions/s on two logical CPUs
across two alternating pairs, at 0.550–0.553 process CPU-ms and twelve
sync calls per completion. The replay alone exceeds the full 0.513
server CPU-ms budget at 3,899 SDK completions/s. Tail latency moved in
both directions. The runner used ext4 `nobarrier`; recovery results
cover SIGKILL and injected faults. The experiment stays in evaluation,
with the production Rust tree unchanged.
[Run](https://github.com/auenkr/cadence-rust/actions/runs/48613389014) ·
[Report and raw measurements](https://github.com/auenkr/cadence-rust/blob/ab7377b8b/memory/evidence/independent-durable-append-20261210.md)

The next History execution experiment investigates work repeated across
full decision and activity mutations. It starts by measuring repeated
mutable-state materialization or fetches within a single authorized
mutation, with the existing append, fencing and acknowledgment boundaries.

The co-located History experiment's separate remote-compatibility gate
passed 312 checks with Rust Frontend and Matching and the original Go
History and Worker. It restarted Go History and completed an SDK workflow
through the Rust Frontend restart. The artifact records Rust source
`a4384688f`, harness `b680e4983`, and debug executable SHA-256
`66fc82afbeac1ef1bf86dd94c3ccde32e32fb644389f35a19374713d35dd6ebf`.
The downloaded artifact matched SHA-256
`d8e5ed2b97f4b231a7fcf95da8d20a71f44cbc086258acbd6fac8f92747e8f61`.
This gate covers remote peers. Local dispatch throughput, CPU and
crash recovery are measured in the separate release benchmark.
[Mixed gate artifact](https://github.com/auenkr/cadence-rust/actions/runs/48611178760/artifacts/16435294833) ·
[Local dispatch benchmark](https://github.com/auenkr/cadence-rust/actions/runs/48610801730)

The History mutation evaluation tested folding a concrete generation read
into the guarded SQLite UPDATE under the existing writer lock. The
synthetic WAL/FULL probe preserved the modeled stale, missing, encoding
failure, and reopen outcomes. In two alternating pairs, candidate CPU
changed from 83.86 to 85.19 and from 83.67 to 81.74 µs per mutation.
The probe found no repeatable CPU saving, so it remains outside the
runtime patch. Verified artifact SHA-256
`2f4ffa1cdfc6c2d26a40c07c464dcfb11a12ef351498c3a475d95c349de7f466`.
The History-only state-copy patch passed targeted Clippy and tests and
has one release comparison for both echo and ten-activity workflows.
[Guarded UPDATE evidence](https://github.com/auenkr/cadence-rust/blob/b89b733ec/memory/evidence/history-state-materialization-20261210.md) ·
[Targeted CI](https://github.com/auenkr/cadence-rust/actions/runs/48618175780) ·
[Release comparison](https://github.com/auenkr/cadence-rust/actions/runs/48619797183)

## Co-located History dispatch improved both saturated workloads

The release echo and ten-activity jobs at harness `b680e4983` compared
network dispatch and typed local dispatch with the same server and Worker
binaries. Both workloads ran on two stack CPUs with two reverse-order
pairs and fresh durable SQLite files. Across 30,000 successful SDK
workflows, median paired full throughput improved 24.67% for echo and
15.68% for ten activities. CPU per completion fell 20.16% and 21.45%,
and SDK p99 fell 11.79% and 12.14%, respectively. The best echo cell
reached 163.03 workflows/s. Local echo used 7.82–7.88 stack CPU-ms per
completion against the target budget of 0.513.

All six typed paths were exercised. The same-file SIGKILL gate resumed
the same workflow and advanced its completed decision count from 1 to 2.
The server SHA-256 before and after the kill was
`8c0435197f82ddffb9554e8778363f13c4d8e238c1333af2ce9d25ed2e3f511c`.
The separate remote Go History churn gate passed 320 checks and
recorded live process hashes. The echo, activity, and mixed gate archives
were verified against their registered SHA-256 digests. The candidate
remains experimental pending the local dispatch semantics audit and
profiling replay.
[Echo evidence](https://github.com/auenkr/cadence-rust/actions/runs/48610801730/artifacts/16442816094) ·
[Activity evidence](https://github.com/auenkr/cadence-rust/actions/runs/48610801730/artifacts/16440928976) ·
[Mixed gate evidence](https://github.com/auenkr/cadence-rust/actions/runs/48614410600/artifacts/16439227230)

The final mixed-ownership replay used the measured release binaries. Rust
held seven of 16 History shards initially, held all 16 after Go History
was killed, and returned to seven after Go restarted. Each phase
completed 800 SDK echoes without errors, and the original SQLite inodes,
WAL modes, and schema versions matched at both ends. The profile found
the largest sampled reduction in HTTP/2 frames. The original benchmark
workflow was cancelled after its echo, activity, and recovery jobs passed
when the separate profile replay superseded its profiling job.

The audit found a remaining contract difference. Typed calls bypass
Hyper's 16 KiB HTTP/2 header-list limit. The archived prototype also
couples three role lifetimes and requires a local History bootstrap seed.
The follow-up tests whether conservative typed-route eligibility and
wire fallback preserve remote admission and status behavior at the
metadata boundary while retaining the measured CPU reduction.
[Completed experiment and profile](https://github.com/auenkr/cadence-rust/blob/33985424d/memory/evidence/frontend-history-colocation-20261210.md) ·
[Verified ownership replay](https://github.com/auenkr/cadence-rust/actions/runs/48623868290/artifacts/16444157153)

The SDK differential reproduced the gap on the archived release
binary. With the 17,000-byte test header, the wire arm returned
`DeadlineExceeded` and created no workflow row. The typed arm returned
a run ID for the same input. The failed parity run therefore establishes
a behavioral difference under the original guard. Its downloaded
archive matched SHA-256
`068bb7f7ad6043d3ed383e81f27e2f8cb9f9dc76ceca63748caf27a8abf32e45`.
[Differential evidence](https://github.com/auenkr/cadence-rust/actions/runs/48628798519/artifacts/16447935186) ·
[Guarded candidate validation](https://github.com/auenkr/cadence-rust/actions/runs/48628783055)

## History state-copy patch retired after paired release benchmarks

The History-only candidate at `0273d3472` completed 30,400 SDK
workflows with no errors on one two-CPU runner, with unchanged peers
and verified process executable hashes before and after each cell.
Echo throughput fell 10.51% and 6.21%, and p99 rose in both pairs.
History CPU fell 1.80% and 6.74% on ten-activity workflows, while
throughput moved in opposite directions. The candidate was removed from
the branch tip. It passed targeted CI; fresh workspace, reopen,
SIGKILL and mixed qualification were skipped after the tracking
benchmark rejected it. The downloaded measurement archive matched
SHA-256 `1325f6c5b5766d1dd45e7e19e0c9bde22510e52a3f313d286c067260898ab456`.
[Benchmark artifact](https://github.com/auenkr/cadence-rust/actions/runs/48621643044/artifacts/16449169618) ·
[Retained evidence](https://github.com/auenkr/cadence-rust/blob/5d210b85d/memory/evidence/history-state-materialization-20261210.md)

The follow-up durable I/O evaluation tests individually acknowledged
data-synchronous writes. It measures whether removing the separate
flush syscall improves the independent-shard replay enough to warrant a
runtime follow-up. The failure checks and two-CPU budget still apply.

## Per-write durability replay stopped below the target

The `O_DSYNC` replay at `8218e1373` passed 31 injected fault and
SIGKILL cases. With 32 shard writers, it recovered 885–976 synthetic
completions/s on two logical CPUs, with 12 data-synchronous writes per
completion and no separate operation flush syscall. The best cell
reached 11,712 operations/s, one quarter of the 46,788 operations/s
implied by the SDK target. Replay process CPU alone used 0.330–0.346
ms per completion. A confined write error allowed independent success
on another shard. The shared-device fault model still produced
ambiguous outcomes. The ext4 `nobarrier` runner qualified same-mount
process recovery, with power-loss durability unmeasured. No runtime
change was retained. The downloaded archive matched SHA-256
`3b2fa254ee222954fc38b3e4b38fdb9fb3cd9c2e0b4455458ab662d3e547663a`.
[Run artifact](https://github.com/auenkr/cadence-rust/actions/runs/48637754426/artifacts/16450944947) ·
[Method and results](https://github.com/auenkr/cadence-rust/blob/c132622ee/memory/evidence/durable-io-20261211.md)

The next two experiments keep the existing gRPC and SDK paths. One
measures whether sharing a Tokio executor across co-located services
improves scheduling and throughput. The other isolates physical storage
latency with a RAM-backed SQLite diagnostic and compares it with the
same disk-backed WAL/FULL workload. That arm measures remaining
execution cost and cannot qualify durable production throughput.

The first matched media comparison at `ae6f3257d` completed 31,200 SDK
workflows without errors across eight cells on one Xeon 8573C runner.
In reverse-order pairs, disk-backed echo ran at 103.0 and 104.4
workflows/s versus 169.6 and 168.6 on tmpfs. Ten-activity throughput
rose from 22.8 and 22.7 to 33.6 and 33.8 workflows/s. RAM-backed echo
still used 11.46–11.51 aggregate server CPU-ms per completion. History
alone used 5.78–5.79 ms, Frontend about 3.50 ms, and Matching
2.15–2.20 ms. Each role alone exceeds the entire 0.513 ms target.
The isolated SDK stayed below 15% of its CPU allocation.

The paired job passed and its downloaded archive matched SHA-256
`d0b4d637fa29079d6edae936208b78d8b396ddeb44648440d02821c89c604dc5`.
The first profiling job failed. Corrected diagnostics and two independent
runner replications completed. Across the three runners, all 93,600
SDK workflows and 24 same-file SIGKILL/reopen checks passed. Echo
throughput rose 28–65%, reaching 256.6 workflows/s in the fastest
tmpfs cell. Echo still required 7.24–13.14 stack CPU-ms. The peers
alone accounted for 3.71–6.60 CPU-ms per completion.

The syscall diagnostic measured about 14.4 History syncs per echo on
both filesystems. Their elapsed time fell from 2.857 to 0.009 ms,
mostly off CPU. On-CPU sync time fell from 0.312 to 0.009 ms. The
profile's tmpfs samples included HTTP/2 frames in about 13.4% of weight
and scheduler or mutex frames in about 15.0%. These categories overlap,
and incomplete ext4 History samples preclude paired profile attribution.
Tmpfs is diagnostic and ext4 used `nobarrier`; production power-loss
durability was outside this comparison. The next workflow experiment
targets the post-commit History-to-Matching decision handoff while
preserving the original task row, fences and acknowledgment behavior.
[Primary paired artifact](https://github.com/auenkr/cadence-rust/actions/runs/48640697536/artifacts/16453629805)
· [Replication artifact](https://github.com/auenkr/cadence-rust/actions/runs/48642449802/artifacts/16456736983)
· [Syscall artifact](https://github.com/auenkr/cadence-rust/actions/runs/48645389117/artifacts/16454683520)
· [Full methods and results](https://github.com/auenkr/cadence-rust/blob/b1a99c65a/memory/evidence/sqlite-media-wait-20261211.md)

## Shared Tokio scheduling cut switches without a consistent throughput gain

The paired release comparison at `85e8d13a7` replayed the same
executable from `694646f73` across split roles, co-located roles with
isolated executors, and a shared executor. All 45,000 measured SDK
workflows succeeded. Compared with isolated executors in one process,
sharing cut median context switches by 32.0% on echoes and 34.3%
on ten-activity workflows. Stack CPU per completion fell 4.9% and
5.9%. Throughput changed direction across pairs, and ten-activity p99
rose in both pairs. One async worker reduced switches further but
slowed both echo pairs. Best release echo reached 193.29/s.

Same-file SIGKILL and graceful restart recovered the queued workflow,
and the release mixed Go History ownership gate completed 2,400 SDK
workflows. The benchmark artifacts verified against the recorded
digests. The shared executor remains an evaluation because the CPU
savings did not translate to reliable throughput and latency gains.
Against split processes, isolated executors in the same process
improved median full throughput 6.7% on echoes and 39.2% on
ten-activity workflows. A separate replication will check whether
this process-placement effect holds against the normal split launcher
with matched blocking policy and across runners.
[Release paired run](https://github.com/auenkr/cadence-rust/actions/runs/48646202806) ·
[Mixed ownership](https://github.com/auenkr/cadence-rust/actions/runs/48646202395) ·
[Report and exact identities](https://github.com/auenkr/cadence-rust/blob/980ddcc67/memory/evidence/shared-runtime-scheduling-20261210.md)

The placement replication reused the exact release executable and
completed 324,000 workflows in accepted cells. Saturated echo effects
varied across runners. The largest apparent echo benefit coincided
with a split cell that spent 13.5% of wall time in full I/O pressure,
versus 6.2% in its repeat. At 12 ten-activity starts/s, isolated
co-location raised p99 by 19–111% in three of four pairs. One echo
runner missed the 120/s pacing gate and was excluded. Both 80/s
repeat runners sustained their offered load. Direct tests of one
jemalloc arena and a wider History blocking pool established no
repeatable split-runtime improvement.

The best durable echo cell reached 205.36/s. Exact-ELF crash/graceful
recovery and Go History ownership passed. The experiment was archived
and the normal split deployment retained. The separate gRPC lane now
tests whether reusing a small set of channels can remove repeated
Matching-to-History connections while preserving independent stream
progress under load.
[Qualification record](https://github.com/auenkr/cadence-rust/blob/06ecc265e/memory/evidence/isolated-executor-qualification-20261211.md) ·
[Stock crossover](https://github.com/auenkr/cadence-rust/actions/runs/48649059456) ·
[80/s repeat](https://github.com/auenkr/cadence-rust/actions/runs/48650257521)

## Post-commit decision transfer, 2026-12-11

Stock History already supplies typed transfer tasks from the committed
execution update to its immediate queue cache. The steady-state trace
recorded no cache misses. Three opt-in prototypes reused the virtual
slice tail, batched covered cache pages, or skipped repeated offer and
diagnostic formatting. Batching removed 2.0 in-memory reads per echo
and 5.3 per ten-activity workflow. Its paired full-throughput changes
were +0.6% to +3.2% for echo and +3.9% to +4.7% for ten activities,
with mixed p99. Tail reuse increased ten-activity p99 in both pairs.
Offer preparation improved echo p99 in both pairs, with mixed stack
CPU. The experiments remain opt-in.

All 101,700 measured SDK workflows and 36 same-file SIGKILL checks
passed. Both queue prototypes recovered the original 11-event histories
after targeted crash and stale-range cases. Fresh workspace Clippy and
tests and the original Go peer gates passed. The fastest candidate echo
reached 183.49/s full and 182.38/s in the middle half. It used 9.32
server CPU-ms per echo, including 4.13 ms in peers alone, against the
whole-server budget of 0.513 ms at 3,899/s. WAL/FULL recovery was measured
after process loss. Physical power-loss durability was outside the test.
[Evidence and executable hashes](https://github.com/auenkr/cadence-rust/blob/2a2779ac6/memory/evidence/durable-transfer-handoff-20261211.md) ·
[Cache pages](https://github.com/auenkr/cadence-rust/actions/runs/48651154068) ·
[Tail reuse](https://github.com/auenkr/cadence-rust/actions/runs/48649236766) ·
[Offer preparation](https://github.com/auenkr/cadence-rust/actions/runs/48657784007)

## Go and Rust throughput and executable size, 2026-12-11

The SDK capacity comparison used two server logical CPUs, separate
client CPUs, MySQL, and a concurrency-32 closed-loop echo. With the
unchanged Go SDK driver, Go completed 34.28 workflows/s at 1,719 ms p99
and Rust completed 54.37 workflows/s at 807 ms p99. Both cells completed
all 1,200 measured workflows. This is one matched runner. The frozen
multi-runner comparison remains the evidence for repetition across
concurrency levels and hardware.
[Latest comparison](https://github.com/auenkr/cadence-rust/actions/runs/48594731723) ·
[Exact source and results](https://github.com/auenkr/cadence-rust/blob/10bcf05af/memory/evidence/sdk-client-capacity-20261210.md) ·
[Frozen comparison](evidence/frozen-benchmark-20261209.md)

The successful hosted footprint job at
`8303a62708fc1f4ceb08446e46c58757b35886ab` rebuilt the same Go server
ELF. Its SHA-256
`62018e9ee0ab8ad472a2540823d14cfe17ba592f427c7d636832c73b9e8813d1`
matched the one in the MySQL comparison. The ZIP's SHA-256 matched
GitHub's artifact digest
`bd0363141b5f8099f1748d8bd7b616bb8d5d252e65072e1a095375d141ac6891`.
All sizes below count only server executables on Linux amd64. The tar
archives use the same deterministic metadata and `xz -T1 -6`.

| Build | Installed bytes | Tool-free tar.xz bytes |
| --- | ---: | ---: |
| Pinned Go benchmark server | 165,156,402 | 53,043,536 |
| Published Rust v0.5.1, three full-feature executables | 506,715,080 | 95,637,812 |
| Published Rust v0.5.1 executables with symbols stripped for the packaging control | 355,732,296 | 83,272,260 |
| Qualified opt-in Rust SQLite-only ELF | 46,668,048 | 14,182,280 |

The Go server uses one executable for all service roles. The compact
Rust archive has three launch names hardlinked to a single ELF and
supports SQLite. The Go archive SHA-256 is
`8bde95d0c2f7f174a3ef4114ea86c0df40b7601c32221077f175879c9b9a5d64`.
[Go footprint run](https://github.com/auenkr/cadence-rust/actions/runs/48666427879) ·
[Footprint artifact](https://github.com/auenkr/cadence-rust/actions/runs/48666427879/artifacts/16466110360) ·
[Published Rust package control](evidence/compact-package-baseline-20261210/README.md) ·
[Compact SQLite package](evidence/compact-sqlite-driver-pruning-20261210.md)

## Matching-to-History gRPC connection reuse qualification

The four-channel pool keeps the existing ownership lookup and gRPC
route. The mechanism run observed four warm connections and zero new
Matching-to-History TCP connections in each pooled measurement window.
Stock Matching opened 5,181 and 5,196. The separate recorder-free echo
run completed all 48,000 SDK workflows. Full throughput improved
5.31% to 11.19% across four alternating pairs, with a median gain of
7.12%. Median stack CPU per completion fell 7.82%, Matching CPU fell
25.27%, and p99 fell 9.80%. One pair's p99 increased from 1,479 to
1,642 ms. The benchmark ZIP matched its registered SHA-256
`724a80143feb28d83a891e3155eeacbe32ae7f2c3f90e164c43bb375caa10a2e`.
[Recorder-free echo](https://github.com/auenkr/cadence-rust/actions/runs/48667344448) ·
[Wire mechanism](https://github.com/auenkr/cadence-rust/actions/runs/48657738314)

The recorder-free ten-activity run completed all 12,000 SDK workflows.
Full throughput rose 9.23% to 11.13% in the four pairs, a median gain
of 10.47%. Stack CPU per completion fell 12.71% and p99 fell 7.43%
at the median, with both improving in every pair. The benchmark ZIP
matched its registered SHA-256
`73823ff3c6bd839f4d9734ea9cf25df6da97e0a3c22bfa71bf80ee1bbbee22b2`.

The same Rust source passed the two-member Matching SQLite gate.
All three durable activity rows survived SIGKILL, drained once, and
the recovered partitions advanced their persisted range from 1 to 2.
The original Go History mixed gate passed 317 assertions and completed
1,234 workflows while ownership moved from 6/10 shards to 16 and
back to 6/10. The integration branch at `8eb5faed7` carries one
Matching source file and exactly reproduces tested Rust tree
`2f9ff9347f9490ebfccb294c7ce3fcbc1f46c127`. Fresh uncached workspace
formatting, Clippy and 4,094 tests passed. The exact Rust tree landed
on master at `544ec4b9d`. The compact qualification branch
layers only the measured Matching source over the qualified compact
History SQLite adapter. Its packaging and paired runs verify the
artifact identities and measure size, restart, throughput, CPU and
tail effects on that deployment.
[Queued recovery](https://github.com/auenkr/cadence-rust/actions/runs/48660738917) ·
[Go History ownership](https://github.com/auenkr/cadence-rust/actions/runs/48661553030) ·
[Activities](https://github.com/auenkr/cadence-rust/actions/runs/48667344518) ·
[Fresh workspace](https://github.com/auenkr/cadence-rust/actions/runs/48669678502) ·
[Full qualification and measurements](evidence/matching-history-peer-pool.md) ·
[Compact package](https://github.com/auenkr/cadence-rust/actions/runs/48669912655) ·
[Compact pairs](https://github.com/auenkr/cadence-rust/actions/runs/48670083508)

The fastest candidate reached 198.61 echoes/s. In the four pooled
cells, the median stack used 7.917 CPU-ms per completion, including
about 4.358 ms in History, 2.437 in Frontend, 1.094 in Matching and
0.016 in Worker. At fixed per-role costs, removing all remaining
Matching CPU would still leave about 6.8 CPU-ms, and removing all
History CPU would still leave about 3.55 CPU-ms. The target allows
0.513 CPU-ms for the whole stack. The decision-history investigation
found that the normal decision-start route passes metadata and branch
bounds to Frontend without reading the same persisted event page.
On its separate stock runner, the generous overlapping estimate for
all named Frontend branch reads and decoding was 1.11% of stack CPU
for echo, 1.24% for ten activities and 3.37% for 400-activity replay.
Repeated-batch counts still need the route diagnostic. These CPU
measurements put the next high-impact effort across service boundaries
and the durable execution path.
[Decision-history source audit and stock profile](evidence/decision-history-read-dedup-20261211.md) ·
[Repeated-batch diagnostic](https://github.com/auenkr/cadence-rust/actions/runs/48668314260)

The repeat diagnostic then completed 2,332 workflows. Each echo
reread three events. Ten-activity workflows reread 70.9% of their
decision batches, and the long replay shape reread 96.3%. Every
measured decision page still contained newly seen batches. All 32
post-close replay queries repeated their entire page, while the
close-only SDK result pages contained no repeats when read. The
CPU profile and diagnostic together completed 10,196 workflows.
The measured CPU ceiling and the need for a new committed range and
cursor contract led to stopping before a runtime cache prototype.

The compact-to-frozen comparison was dispatched at `a4b4975f9` on
`t3/compact-peer-pool-frozen-comparison`. Four alternating c128 pairs
reuse the exact original MySQL study binaries from `ee30505d7`, verify
the frozen SDK SHA-256, and compare the stock durable MySQL stack with
the new compact package from `cbfaef1cf` on fresh disk-backed SQLite.
Both arms use the same two server logical CPUs and keep the SDK on
separate CPUs. The benchmark verifies live binary identities, reports
tail latency, CPU per completion and memory, and records the exact
package sizes. This is a deployment comparison that includes the
backend change. The separate SQLite-to-SQLite pairs isolate the pool
within the compact package.
[Frozen control comparison](https://github.com/auenkr/cadence-rust/actions/runs/48673832392) ·
[Frozen executable inputs](https://github.com/auenkr/cadence-rust/actions/runs/48492606403/artifacts/16379603282)

The compact peer-pool package and its native recovery job passed
at `cbfaef1cf`, Rust tree `a9204b143dbbbaa65440cdf9fc93e4400c2ba367`.
The single hard-linked ELF is 46,683,920 installed bytes (44.52 MiB)
and the tool-free archive is 14,190,520 bytes (13.53 MiB). Relative
to the compact History adapter control, these are increases of
15,104 and 9,876 bytes. The installed package still exceeds the
earlier 35,578,183-byte footprint target. ELF SHA-256 is
`8867b7f47225668d63d6f9d445f099006b85bd2506d6fdddc62c01f7b51e4f57`
and archive SHA-256 is
`ddb2a2a2b79402155fc08711d121ddb5def08837a25e64310d981c367cc45222`.
Native recovery killed all four services, kept both database inodes
and WAL mode, resumed the original signal-counter run from one to
two completed decisions, and then completed 20 fresh SDK echoes.
[Size and hashes](https://github.com/auenkr/cadence-rust/actions/runs/48669912655/artifacts/16469210915) ·
[Native recovery](https://github.com/auenkr/cadence-rust/actions/runs/48669912655/artifacts/16469086411)

The compact pool improved throughput and CPU per workflow in all
eight SQLite-to-SQLite pairs. Median full throughput rose 5.64% for
echo and 9.73% for ten activities. The exact frozen-control deployment
comparison completed 48,000 echoes with zero errors. The current
compact package delivered 2.025× median paired full throughput and
used 61.45% less stack CPU per completion and 72.29% less sampled
peak stack memory. The compact cells reached 93.14–95.16 echoes/s
on that runner. The comparison includes the change from MySQL to
SQLite. The 3,899/s goal remains open.
[Paired results and verified identities](evidence/matching-history-peer-pool.md#compact-sqlite-versus-the-frozen-mysql-deployment) ·
[Frozen comparison](https://github.com/auenkr/cadence-rust/actions/runs/48673832392)

## Unix gRPC across four local service links

The same-binary release pairs confirmed that the four local
Frontend, Matching and History connections used Unix streams in
the treatment. Host outbound TCP segments per completion fell
75–77%, and system CPU improved in all eight pairs. All 60,000
SDK workflows passed. Median full throughput gained 1.38% for
echo and 0.80% for ten activities. Median stack CPU per workflow
fell 1.40% and 2.87%. Ten-activity p99 regressed in three of four
pairs, and one pair lost 7.85% throughput. The experiment was
archived. The separate-process TCP deployment remains in use.
[Hosted release](https://github.com/auenkr/cadence-rust/actions/runs/48674841065) ·
[Reproduction, hashes and measurements](evidence/unix-grpc-streams-20261211.md)

The fastest cell reached 238.09 durable echoes/s with only 0.35 s
of full I/O pressure over about 25.2 s. Its 7.21 stack CPU-ms per
completion included 3.79 ms in History and 2.33 ms in Frontend.
Even with all History CPU removed in that cell, the remaining
3.42 ms would be about 6.7 times the target's entire CPU budget.
Prioritize whole-operation changes that reduce the cost of a
durable transition from state application and fencing through task
handoff. Preserve independent outcomes and exact append-before-
mutation failure visibility. Measure by transition class before
choosing which phase to change.

## Priorities for the two-CPU target

The latest matched Go/MySQL versus Rust/MySQL echo run remains
34.28 versus 54.37 workflows/s at concurrency 32, with p99 of 1,719
versus 807 ms. The newer 2.025× compact benchmark compares two Rust
deployments and includes a persistence backend change. Keep these
comparisons separate. The current compact ELF is 71.7% smaller than
the pinned Go benchmark ELF. The opt-in package supports SQLite,
while the published full-feature Rust v0.5.1 package installs three
executables and is 3.07× the size of the pinned Go ELF.
[Matched Go benchmark](https://github.com/auenkr/cadence-rust/actions/runs/48594731723) ·
[Go executable footprint](https://github.com/auenkr/cadence-rust/actions/runs/48666427879) ·
[Current compact footprint](https://github.com/auenkr/cadence-rust/actions/runs/48669912655)

At 7.21 CPU-ms per echo, reaching 0.513 CPU-ms requires eliminating
92.9% of total server CPU in the measured cell. History and Frontend
together accounted for 6.12 ms. Even eliminating both roles' entire
measured cost would leave 1.09 ms, about twice the target budget.
Use the durable transition attribution and SDK handoff census to
identify whole operations that can be removed across roles. For each
candidate, count the operations it removes on the fixed SDK workload,
then measure durable throughput and total stack CPU per completion.
Keep crash recovery, task ownership, append-before-mutation visibility
and independent failure outcomes as acceptance checks. This sizing
uses one experimental cell and guides prioritization.
[Per-role cost](evidence/unix-grpc-streams-20261211.md) ·
[SDK handoff census](https://github.com/auenkr/cadence-rust/actions/runs/48675704788)

The finished census counted 12.156 History event-append and execution
commit boundaries per fixed echo and 60.834 per ten-activity workflow.
Rust already dispatched 92.2% of echo activities and 53.1% of the ten-
activity executions locally. Every fallback activity and ordinary decision
reconciled to one Matching submission and one standalone History start.
The unchanged non-sticky SDK requested zero eager successors. The
separate sticky diagnostic delivered all 61 eligible successors inline.
The hosted run completed 2,700 workflows and four same-file recovery
checks. These counts close the SDK admission investigation and give the
durable transition experiment observed denominators for per-operation
cost. At 3,899 echoes/s, the measured echo mix would require about
47,396 logical History commit boundaries/s before queue and visibility
work. A logical commit count does not specify physical sync count.
[Exact counts and verified live executable hashes](evidence/local-activity-dispatch-20261211.md)

Continue with durable History transition attribution and a separate
Frontend request-path attribution. The latter covers public TChannel
handling, request conversion, ownership routing and internal RPC. The
existing profile bounds the entire Frontend branch-read path at about
1.1% of stack CPU for echo, making that path a lower priority.

The Frontend attribution finished at stock Rust tree `2f9ff9347`.
The hosted run passed all 15,000 SDK workflows and accounted for about
95% of measured Frontend CPU in the recorder cells. The identifiable
internal gRPC conversion bridge used below 0.3% of stack CPU in both
workloads. Removing all identified conversion, routing, public framing
and wire codec work would save at most 2.37% of sampled stack CPU for
echo and 2.90% for ten activities in those cells. Most samples could
not be assigned to a specific RPC route. These estimates apply to named
groups and do not bound the entire Frontend process. Archive the lane
without a runtime candidate. [Stock profile, caveats and executable hashes](evidence/frontend-cpu-attribution-20261211.md)

The next operation-count experiment is the workflow event notification
path. Each History long-poll watch opens an intermediary channel and
spawns a forwarding task before awaiting the original subscriber's
notifications. Measure the extra scheduling and messages on the fixed
workload before changing the path. Any candidate needs to preserve
subscription recheck, timeout, cancellation and branch-change behavior.

The History transition profile finished on the same stock Rust tree.
The two runs completed 30,000 durable SDK workflows with zero errors.
Stock echo reached 215.10/s with the recorder off. In its recorder-on
cell, 4.48 of 8.11 stack CPU-ms per echo ran in History. The append and
fenced write accounted for 0.50 and 0.84 ms respectively. Eliminating
both measured scopes entirely would still leave 6.77 stack CPU-ms per
echo, about 13.2 times the target budget. The narrower condition checks,
current-row write and execution encoder add up to 0.179 CPU-ms, and
those scopes include required work. The lane ended without a runtime
candidate. [Stock and tagged profiles](evidence/history-transition-cpu-20261211.md)

Measure the in-process execution CPU cost with the production state
logic and codecs on the recorded echo transition sequence. This gives
an independent budget for state application and encoding before paying
for storage, transport or scheduling. Verify replay output against the
captured event and state invariants before using the result to select a
structural change. The replay is a diagnostic, and the end-to-end goal
still requires the fixed SDK on two CPUs with durable storage.

The notification census measured one intermediary task and two channels
per workflow, with 11.14 receiver wake callbacks for echo and 60.61 for
ten activities. The detached forwarder accounted for 0.10% and 0.16%
of sampled stock stack CPU. A direct receiver could drop messages that
the existing relay would buffer. Both censuses passed all 2,700 SDK
workflows and sampled same-file SIGKILL recovery. The lane ended without
a runtime candidate. [Notifier report and binary identities](evidence/history-notifier-scheduling-20261211.md)

Evaluate asynchronously submitting independent durable writes alongside
the in-process replay. The previous synchronous `O_DSYNC` diagnostic
peaked at 976 synthetic completions/s, 11,712 operations/s and used
0.330–0.346 process CPU-ms per replay. An asynchronous implementation
would need to lower CPU and increase operation rate while preserving
per-file write order and individual durable completion. Keep the SDK
target separate from replay rates and include system CPU in the bound.
[Prior synchronous replay](https://github.com/auenkr/cadence-rust/blob/c132622ee/memory/evidence/durable-io-20261211.md)

The asynchronous experiment passed all 32 modeled fault and process-crash
cases. Its queued `O_DSYNC` arm completed 788–798 synthetic replays/s,
versus 935–1,102/s for the same-runner blocking control, with 19–28%
more process CPU per replay. Its best 9,575 writes/s reached about 20%
of the 46,788 writes/s that the target would require at 12 replay writes
per workflow. The measured guest-wide busy CPU exceeded the entire
server target budget in both queued cells. Archive this queue design.
[Matched replay, CPU and fault results](evidence/durable-uring-20261211.md)

The next transport experiment compares same-process TCP with in-memory
streams through the existing Tonic and HTTP/2 stack. Hold role placement,
executors, remote routing and SQLite durability fixed. The previous
typed call prototype changed transport behavior, and the Unix socket
experiment found only a small throughput gain. Require measured use
of the local path and a repeatable full-workflow improvement before
considering runtime integration.

The native replay of both observed SDK activity routes matched the
captured event sequence, batch boundaries, payloads and closed state.
Weighted by the fixed SDK's measured route mix, the History engine
and execution-row encoder used 0.246 CPU-ms per echo, with a paired
range of 0.244–0.292. That leaves 0.267 CPU-ms at the median for all
work outside the replay. History batch encoding alone accounted for
about 0.006 ms and was already included in the engine cost. The replay
exercised conflict, stale ownership and rollback. Fresh workspace
Clippy and 4,095 tests passed. [Replay evidence and binary hashes](evidence/history-native-replay-20261211.md)

Start the shard-owner journal prototype with those captured transition
rows on initialized extents. Keep separate, independently recoverable
history append and fenced execution receipts. Stage ready tasks from
the durable mutation and verify that restart sees the original task IDs.
The synthetic prototype must establish a credible two-CPU storage and
publication budget before a real SDK integration can be justified.

The initialized shard-owner prototype reached about 1,610 synthetic
replays/s and 19,600 independently acknowledged records/s. It matched
the captured batch, execution and task bytes and recovered the original
task IDs after both post-mutation SIGKILL checkpoints. A stale or rejected
mutation left its preceding append readable and published no tasks.
Fresh workspace Clippy and 4,094 tests passed. This remains evaluation
code. [Prototype evidence and recovery](evidence/shard-owner-20261211.md)

At 32 owners, initialized cells used about 17% of the selected CPU pair.
More independently active shard owners could expose additional device
concurrency. Run a same-CPU, same-record and same-durability depth
sweep before attributing the 19,600-record/s result to the device.
The projected sum with native History was already 0.470–0.473 CPU-ms
per replay using process accounting and 0.513–0.542 ms using guest-wide
busy time. The depth sweep therefore needs both throughput and total
CPU evidence. It cannot establish live SDK capacity on its own.

The completed memory transport experiment kept Tonic and HTTP/2 active
on all four internal links. Across four echo pairs, median full rate
fell 5.17% and p99 rose 8.87%, while system CPU per completion fell
16.33%. Ten-activity median throughput improved 16.45%, with one pair
regressing. All 60,000 release workflows and 1,137 focused Matching
tests passed. Keep the result as an experiment because the fixed echo
workload regressed. [Paired measurements and live binary hashes](evidence/in-process-memory-grpc-20261211.md)

Measure state preparation in the native replay next. Creation and the
two decision completions account for about 65% of the clocked local
route. Split production state and task preparation from fixture and
request construction cost before selecting a change. This experiment
runs independently of the journal depth sweep and preserves both live
SDK routes and the existing persistence and failure boundaries.

Hosted History state-preparation attribution found 26.34 µs per echo
in the cached replay's transaction preparation, 11.41 µs in state apply
and validation, and 1.62 µs in task derivation and ID allocation. Timer
selection and other independently removable parts were much smaller.
Both fixtures passed byte and state checks, stale ownership, condition
retry, and decision rollback. Cached and cold measurements were on
separate runners, and neither establishes a cache speedup or a new
durable-workflow CPU budget. The lane ended without a production patch.
[History state-preparation evidence](evidence/history-state-preparation-20261211.md)

The journal depth sweep reached 33,548 durable records/s on the Amazon
mapper runner at 32 owners, 71% of the 47,396 records/s target. The two
Microsoft NVMe runs approached 19,600 records/s. Moving to 128 owners
increased device wait and p99 without raising sustained throughput.
All 37 cells recovered their ordered task IDs, and the fault outputs
matched byte for byte. These are guest storage results for 4 KiB records.
The next journal fixture measures the actual block impact of writing
shorter captured frames to disjoint initialized slots. Separately,
audit whether independent SQLite workflow files can remove History WAL
writer serialization in the live SDK path, including every reader,
ownership fence and recovery route. [Depth results and device data](evidence/shard-owner-depth-20261211.md)

The live SQLite audit found that per-shard workflow transactions can
keep their shard row, execution state and tasks together, but Frontend
reads and Worker scans also need explicit routing. The history scavenger
performs a globally ordered cross-shard scan today. The stock two-CPU
echo spent 3.59 CPU-ms per success outside History. At fixed peer cost,
even eliminating all History CPU implies at most about 557 echoes/s.
The audit ended before a striped runtime or recovery benchmark. This
bound does not measure the effect of striping. [Routing and baseline evidence](evidence/history-sqlite-striping-20261211.md)

Build a capture-derived Frontend replay using the real public TChannel
and handler path with deterministic downstream replies. The earlier
stock profile left roughly 90% of CPU samples unassigned to an RPC
route. This diagnostic aims to measure public ingress and handler CPU
separately from internal calls and scheduling on the fixed SDK sequence.
Use the result to choose a structural Frontend change, and require a
durable SDK benchmark before claiming end-to-end speedup.

The shorter journal writes reduced userspace bytes by 60.8%, from
4,096 to about 1,604 per record. Each record still caused about one
4 KiB guest block write. In the stable Microsoft NVMe ABBA, median
rates were 19,573 short and 19,531 padded records/s, with p99 around
57–58 ms. Both hosted runs passed differential, fault and same-mount
SIGKILL recovery checks. The short arm reached 41.3% of the target,
and the observed block size leaves IOPS and bandwidth limits coupled.
Archive the experiment. [Short-frame evidence](evidence/shard-owner-short-frame-20261211.md)

Run a compact-package PGO comparison in parallel with the Frontend
replay. Train on both durable SDK shapes, verify each role contributed
profile data, and compare an independently measured use-profile build
with an otherwise identical control. Keep the generic ISA and compact
package contents, report installed and archive bytes, and measure
stack CPU and completion rate under the fixed two-CPU workload.

The Frontend fixture completed 320,000 captured-shape echoes with the
observed local-dispatch and Matching-fallback mix. With the public
TChannel listener held fixed, loopback gRPC peer exchanges added a
paired median 0.758 CPU-ms per echo. The remaining public listener,
handler and inline typed fixtures used 0.713 CPU-ms. Socket-free
dispatch with the same typed peers used 0.501 CPU-ms. These are CPU
envelopes for the tested handlers and fixture, not protocol floors or
durable SDK throughput. The pinned Go SDK verified responses and full
histories for both routes. Policy checks and fresh Clippy/workspace
tests passed. [Fixture scope and paired results](evidence/frontend-cpu-budget-20261211.md)

Prototype typed request/response handling at a narrow public Frontend
seam using the verified replay as control. Measure any removed JSON
round-trips and response shaping together at the whole-echo boundary.
Preserve the wrapper's policy and error ordering, public Thrift bytes,
history bounds, and deadlines/cancellation. Carry a candidate forward
only if the fixture shows a meaningful CPU saving and equivalent SDK
and policy results. The compact PGO experiment remains independent.

The previously qualified SDK capacity harness now lives with the main
evaluation tools. Its opt-in build uses the same 1 KiB nonsticky
workflow and pinned Go SDK. Synchronized clients record every offered
arrival and result. Qualification checks the full and center completion
windows, generator lag, drops, SDK errors and sampled histories. The
standard runner can verify the harness at a lower rate. The earlier
client CPU measurements project roughly 8.2 logical client CPUs at
the target, separate from the two server CPUs. The cross-host launch
recipe keeps the common clock, source and binary identities explicit.
[Qualification harness](../evals/benchmark/sdk-capacity/README.md) ·
[Go and Rust pacing evidence](evidence/sdk-client-capacity-20261210.md)

The compact LLVM PGO candidate saved stack CPU in all eight durable
pairs, with median gains of 23.9% for echo and 21.9% for ten activities.
Echo throughput rose 20.8%. Ten-activity throughput rose 5.7% at the
median and fell in two pairs, while median p95 and p99 rose 17.6%.
Installed and archive bytes grew 16.0% and 19.7%. Archive this package
and test size-aware LLVM profile use with the same training evidence,
generic ISA and workload. [PGO metrics and hashes](evidence/compact-llvm-pgo-20261211.md)

Typed Frontend replies removed five JSON round-trips per fixture echo
and reduced public TChannel CPU 12.6% in all matched pairs. The measured
1.106 CPU-ms per echo still exceeded the 0.513 ms whole-stack budget.
Both arms matched the 33 wire/error oracles, SDK result and full history,
and Matching poll cancellation. Keep the seam test-only. Next check
whether real workflow logic and delivery can be exercised with existing
in-memory persistence paths to isolate SQL CPU without scripted replies.
[Typed Frontend replay](evidence/frontend-typed-dispatch-20261211.md)

The integrated in-memory audit found that the available History fixture
does not enforce the production shard-range write fence or provide the
paged transfer and timer queues. Embedded Matching uses a different
delivery runtime, and Frontend needs to read the same live branch state.
A faithful integrated comparison would need new store implementations,
so this lane ended at source feasibility without a new hosted run.
[In-memory store audit](evidence/inmemory-integrated-feasibility-20261211.md)

Test whether live History gRPC mutations can complete inline and spawn
a continuation only if their caller disconnects. The current unconditional
task spawn intentionally lets admitted work finish after Tonic cancels
the request and prevents losing task publication. A candidate must keep
deadline, panic, write, cancellation and publication behavior across
those boundaries before any two-CPU performance comparison.
[Original recovery fix](evidence/fix-restart-lost-wf-20261126.md) ·
[Earlier TChannel change](evidence/perf-write-overhead-20261130.md)

## Performance closeout, 2026-12-11

The user accepted the measured performance and requested final eval, test
and benchmark verification. The retained standard runtime is the
Matching-to-History connection pool on master. The opt-in compact
SQLite package at `cbfaef1cf` remains the measured low-footprint option.
The 3,899/s research target is unachieved.

The tuned compact LLVM PGO experiment saved 24.0% server CPU per echo
and 25.1% per ten-activity workflow at the median. Installed and compressed
size grew 15.74% and 19.13%, and the worst activity p99 rose 37.2%.
The package stays archived. The History inline continuation experiment
also stays archived because a synchronous persistence poll can return
after the transport deadline under inline polling.
[PGO results](evidence/compact-llvm-pgo-sizing-20261211.md) ·
[History continuation audit](evidence/history-inline-continuation-20261211.md)

The final hosted pass launched against
`e092ede11a15be34d673b1fe82f06595ab3ed7c9`, Rust tree
`2f9ff9347f9490ebfccb294c7ce3fcbc1f46c127`. The compact comparison
reuses its original package and frozen MySQL archives.
[Clean workspace](https://github.com/auenkr/cadence-rust/actions/runs/48727283520) ·
[Go/Rust SDK benchmark](https://github.com/auenkr/cadence-rust/actions/runs/48727283624) ·
[SQLite and v0.5.0 reopen](https://github.com/auenkr/cadence-rust/actions/runs/48727283463) ·
[Matching mixed gate](https://github.com/auenkr/cadence-rust/actions/runs/48727391765) ·
[Frontend-only mixed gate](https://github.com/auenkr/cadence-rust/actions/runs/48727483492) ·
[History socket recovery](https://github.com/auenkr/cadence-rust/actions/runs/48727391801) ·
[Docker drop-in](https://github.com/auenkr/cadence-rust/actions/runs/48727392107) ·
[Canary](https://github.com/auenkr/cadence-rust/actions/runs/48727283477) ·
[Advanced canary](https://github.com/auenkr/cadence-rust/actions/runs/48727283737) ·
[Compact comparison replay](https://github.com/auenkr/cadence-rust/actions/runs/48673832392/attempts/2)

The closeout workspace passed 4,094 tests with zero failures and 45
ignored. The separate Worker SQL queue test, all four isolated Rust
service checks with Go peers, the Docker drop-in restart, the SQLite
v0.5.0 reopen, and both canaries passed. The first MySQL benchmark
dispatch hit the build time limit. The retry verified the same Rust
release binaries used in the Docker and canary gates. It measured
42.14 Go versus 67.55 Rust echoes/s on MySQL, with p99 of 1,239
versus 669 ms. The compact replay delivered 2.555× the paired
throughput of the frozen Rust/MySQL deployment and measured
44.52 MiB installed and 13.53 MiB compressed.
[Closeout evidence, hashes, and run conclusions](evidence/performance-closeout-20261211.md) ·
[Completed Go/Rust benchmark retry](https://github.com/auenkr/cadence-rust/actions/runs/48737041101)

The scoped compact PGO experiment applied the sealed training profile to
History and persistence, keeping the other crate invocations on the
control flags. It saved 6.0% median stack CPU per completion on both
workloads. Median throughput rose 4.4% for echo and 2.1% for ten
activities. The package grew 3.12% installed and 4.98% compressed, well
below the tuned whole-build PGO growth, while echo p99 rose 3.9% at the
median. All 41,600 SDK workflows and 128 live ELF digest checks passed.
CPU savings fell below the qualification criterion, so the experiment
is archived on `t3/llvm-pgo-history-scope`. The fastest echo reached
112.37 workflows/s at 14.64 stack CPU-ms per completion against the
3,899/s two-CPU target.
[Report and hashes](evidence/compact-llvm-pgo-history-scope-20261211.md) ·
[Paired run](https://github.com/auenkr/cadence-rust/actions/runs/48739635026)
