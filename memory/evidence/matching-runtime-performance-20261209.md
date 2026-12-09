# Matching native RPC forwarding at c64 and c128

Frozen Rust control `4c1c0b72405e9671200f344235df800824bad0fe`, pinned Go source `1942827eba428917911824b8b701d0ff9861fb73`, candidate `35ca9b9378cc64f73474c63204d1e9665e990308` on `t3/matching-runtime-performance`.

## Profile and source trace

The Matching frame-pointer profile from [48121021362](https://github.com/auenkr/cadence-rust/actions/runs/48121021362) used all-Rust MySQL echo, 1,000 workflows per concurrency. Rebucket the weighted `profile-00-rust-c*.folded` stacks by the leaf and its immediate parent. At c64, `memcpy` was 7.48% of Matching CPU, including 1.75% with the `SharedNativeMatching` native decision-poll future as its immediate parent and 0.31% with the native add-decision future. These two sites represent about 0.057 Matching CPU-seconds per 1,000 workflows at the observed 2.786 CPU-seconds. All other profiled copies are outside those two forwarding frames. The HTTP/2 inclusive share was 50.33% and kernel syscall stacks were 28.54%, with overlap. Matching consumed about 0.139 CPU cores and had zero quota throttling on this profile; MySQL reported 23.248 seconds in its throttled cgroup counter. The candidate tests a Matching CPU opportunity with limited expected effect on cluster throughput.

`SharedNativeMatching` is the gRPC adapter around the same native handler used by HTTP Thrift and TChannel. The SDK benchmark enters Frontend over TChannel. Internal Frontend-to-Matching and History-to-Matching gRPC paths account for the adapter's presence in the profile. Tonic's generated adapter awaits the `NativeMatchingApi` trait, which already returns a boxed future. Previously, the `SharedNativeMatching` trait implementation created a second boxed future that moved the request into the handler and forwarded the result through another await. The patch returns the handler's existing future directly on pass-through methods. The traced `ListTaskListPartitions` still boxes its tracing future. One forwarding allocation and one layer of future polling are removed per pass-through RPC by construction. Copies can still occur in the caller or handler after code generation, so treat the profile share as a target and measure the net effect.

The native handler retains the original request and context and performs every existing admission and dispatch operation. Queue lookup still checks the async shard admission callback and sampled cached-owner flag, validates the deadline, and rechecks stopped state and ownership in the cached fast path. Dispatch still uses the detached delivery worker and oneshot receiver to distinguish cancel-before-claim, in-flight RecordStarted, and receiver loss. This includes task recovery, lease and acknowledgement checks, and FIFO selection. The wrapper neither owns a task nor performs persistence. The existing native shared-transport test exercises raw Thrift and gRPC against the shared handler, including byte values and status metadata.

The [prior append-copy change](perf-matching-latency.md) removed a task clone but had no source-identical before arm. The [cached registry admission change](eff-matching-v2.md) removed a per-lookup blocking thread-pool hop without changing ownership checks. Its one [matched CPU-model comparison](eff-matching-ab.md) suggested about 12% lower Matching CPU, with different runners and a single usable before sample. These measurements do not isolate a gain at c64/c128. The [c1 hop trace](perf-c1-hop-trace-20261128.md) measured about 0.75 ms p95 from the two AddDecision sends to their RecordStarted receives. The 40–100 ms tail was mainly before this hop, waiting for History queue admission at the Go-compatible per-shard limit. This patch does not touch that limit, Matching poll limits, database settings, or benchmark code.

## Hosted runs

| Run | Head | Purpose |
| --- | --- | --- |
| [48231368648](https://github.com/auenkr/cadence-rust/actions/runs/48231368648), [48231372680](https://github.com/auenkr/cadence-rust/actions/runs/48231372680), [48231377278](https://github.com/auenkr/cadence-rust/actions/runs/48231377278) | `4c1c0b724` | Frozen baseline sample runs |
| [48231772031](https://github.com/auenkr/cadence-rust/actions/runs/48231772031) | `35ca9b937` | Success. `cadence-matching` fmt, clippy, 1,136 tests passed, 14 ignored. Fresh `/home/runner/work/_temp/cargo-target-final`. |
| [48231979097](https://github.com/auenkr/cadence-rust/actions/runs/48231979097) | `35ca9b937` | Success. 40,000/40,000 workflows across the Rust candidate, frozen Rust control, pinned Go, and identical candidate repeat. |
| [48232213696](https://github.com/auenkr/cadence-rust/actions/runs/48232213696) | `6790635fd` | Success. Clean workspace fmt, clippy, 4,090 tests passed, 45 ignored. Same Rust source as `35ca9b937`. |
| [48232213688](https://github.com/auenkr/cadence-rust/actions/runs/48232213688) | `6790635fd` | Success. Fresh MySQL mixed Matching probe with Go Frontend/History/Worker, two Rust Matching nodes, Go SDK workflows, restart, graceful drain, idle eviction and crash recovery. |

The mixed probe ran `cadence-matching` SHA256 `886d92f3e971550f12d3ae7fffc0eeb76fc776710982bb5441da7ce77d9832ee`. `gate/run/results.json` records `goMatchingStarted=false`, `probeExitCode=0`, `goServicesAliveAfterProbe=true` and `acceptanceEligible=false`. Runtime checkpoints and SDK logs are in `gate/run/rust-matching/`. The successful probe covers this change's restart and recovery validation within its tested topology. The harness classifies the run as preliminary for overall Matching service acceptance.

The candidate comparison uses the existing unprofiled TChannel MySQL echo workload, c64/c128, five rotated repetitions, 1,000 measured workflows and 10 warmup workflows per concurrency, fresh builds and fresh databases. Read successful throughput, p95/p99, and failures from `result-*.json`. Compute CPU-seconds per 1,000 as `resources-*.json` container `cpu_seconds` multiplied by 1,000 / `successful`. Use `peak_cgroup_memory_bytes` for the monitor's sampled peak. Validate all four Rust service identities, the control head and binary SHA256s before comparing. Compare per-repetition candidate/control differences with candidate/identical-repeat differences on the same runner.

## Frozen baseline samples

All three unprofiled runs passed artifact verification and had zero workflow errors. Go SHA256 `1bacf2b3eb8ee224e235deb2f71b2178491f00cdc76cc986ea74e2a598aae98d`. Rust SHA256s for Frontend/Matching, History and Worker were `2c8cb7d582386febedb713ddaf72c27154c114a9f0a72d424199ef35a79d1e26`, `83c9c4b91cd07ff6f7ee1d682ecbe70b18e6a1435def2a878fb70ea1d2628fee`, and `b6ffe9cf82241dbcf8034556a6a96789b9162ad42578620ec8a19a12226bf026`, respectively.

| Run and CPU | Concurrency and reps | Go / Rust workflows/s | Go / Rust Matching CPU-s/1,000 | Go / Rust Matching peak MiB | Go / Rust p95 ms | Go / Rust p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| [48231368648](https://github.com/auenkr/cadence-rust/actions/runs/48231368648), EPYC 9V45 | 64 × 5 | 21.278 / 73.608 | 3.796 / 2.306 | 36.215 / 23.914 | 4282.193 / 1316.776 | 5251.247 / 1393.213 |
| [48231372680](https://github.com/auenkr/cadence-rust/actions/runs/48231372680), EPYC 9V74 | 64 × 5 | 19.321 / 54.704 | 3.938 / 2.554 | 35.953 / 24.273 | 5414.311 / 2266.113 | 6386.521 / 2937.709 |
| [48231377278](https://github.com/auenkr/cadence-rust/actions/runs/48231377278), EPYC 9V74 | 128 × 3 | 36.612 / 55.309 | 3.283 / 2.287 | 34.199 / 27.117 | 5587.922 / 4638.155 | 5992.912 / 5164.379 |

For the identical frozen c64 binaries, Rust varied across repetitions from 60.296 to 77.916 workflows/s and 2.031 to 3.197 Matching CPU-s/1,000 on EPYC 9V45, and from 46.940 to 64.660 workflows/s and 2.474 to 2.617 Matching CPU-s/1,000 on EPYC 9V74. At c128, Rust varied from 46.053 to 61.404 workflows/s and 2.231 to 2.343 Matching CPU-s/1,000, with zero Matching cgroup quota throttling in all three repetitions. These are descriptive ranges without an A/A arm. Even the narrower c128 CPU range is about twice the estimated 0.057 CPU-s opportunity from the two c64 profile copy sites.

## Same-run candidate comparison

EPYC 7763, five repetitions on fresh MySQL databases per arm. Verified the candidate and control heads, the control and Go hashes against the frozen samples, and each service's image ID across all five repetitions. The repeat used the same image IDs as the candidate. All 40 measurement windows reported 1,000 successful workflows and zero failures. Rust Matching used at most 0.197 average cores in any window, with zero quota throttling. The candidate MySQL median was 3.86/3.89 seconds throttled at c64/c128, with 3.54/3.40 for the frozen Rust control and 3.78/3.76 for the identical candidate repeat. [Run 48231979097](https://github.com/auenkr/cadence-rust/actions/runs/48231979097)

| Concurrency | Arm | Median workflows/s | Matching CPU-s/1,000 | Four service CPU-s/1,000 | Matching sampled peak MiB | p95 ms | p99 ms | Errors |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 | Go | 43.161 | 4.498 | 31.008 | 33.949 | 1949.119 | 2153.701 | 0 |
| 64 | Frozen Rust | 61.918 | 3.059 | 17.643 | 25.965 | 1338.215 | 1409.912 | 0 |
| 64 | Candidate | 61.973 | 3.103 | 17.886 | 27.230 | 1348.817 | 1424.054 | 0 |
| 64 | Candidate repeat | 63.479 | 3.009 | 17.614 | 25.770 | 1330.424 | 1390.785 | 0 |
| 128 | Go | 34.390 | 4.534 | 37.604 | 35.492 | 6966.524 | 7240.704 | 0 |
| 128 | Frozen Rust | 61.107 | 3.078 | 18.623 | 27.895 | 2727.942 | 2965.286 | 0 |
| 128 | Candidate | 60.695 | 3.158 | 18.678 | 28.754 | 2747.335 | 2947.025 | 0 |
| 128 | Candidate repeat | 60.501 | 3.091 | 18.617 | 26.777 | 2693.816 | 2936.225 | 0 |

Each ratio below is computed within the repetition. Its median can differ from the ratio of arm medians above. A/A is candidate divided by its identical-image repeat.

| Concurrency | Metric | Candidate vs frozen Rust, median [min, max] | A/A, median [min, max] |
| ---: | --- | ---: | ---: |
| 64 | Throughput | −0.09% [−4.40%, +2.64%] | −1.41% [−3.76%, +1.44%] |
| 128 | Throughput | +0.98% [−2.93%, +1.71%] | −0.17% [−1.39%, +0.75%] |
| 64 | Matching CPU-s/1,000 | +0.38% [−4.86%, +5.92%] | −0.52% [−0.59%, +5.63%] |
| 128 | Matching CPU-s/1,000 | −3.77% [−4.84%, +3.70%] | −0.72% [−2.28%, +2.24%] |
| 64 | Matching sampled peak | +4.92% [+0.27%, +11.96%] | +4.12% [+3.86%, +12.54%] |
| 128 | Matching sampled peak | +2.52% [+0.33%, +11.47%] | +7.05% [+3.21%, +16.12%] |
| 64 | p95 / p99 | +1.89% / +0.19% | +3.58% / +1.41% |
| 128 | p95 / p99 | +2.20% / −1.30% | +2.56% / +0.46% |

The candidate ran 43.33% and 75.78% faster than Go in the median c64/c128 pairs. Against frozen Rust, throughput and tails show no consistent improvement. c128 Matching CPU decreased in four pairs (−3.77%, +3.70%, −1.41%, −4.84%, −3.90%). The median exceeds the observed A/A spread in the favorable direction, but one pair exceeds it in the other direction, the absolute arm median is higher, and c64 shows no corroborating reduction. At both concurrencies, the first candidate arm reported higher sampled peak memory than its identical-image repeat, limiting attribution of the observed peak difference. These are one-runner observations. The patch removes one wrapper allocation by construction. The candidate branch retains the experiment without a demonstrated throughput or CPU improvement.

Candidate SHA256s were `d4989f9e0257fb490b297eccff28f5f5072c75288fdae9f6d1c861a09f6ab2d8` for Frontend/Matching, `b84b1f04566e308efc2aec7e4b496e6f7785e71f5a2c49644a7c87c77351ea73` for History, and `b6ffe9cf82241dbcf8034556a6a96789b9162ad42578620ec8a19a12226bf026` for Worker. The History binary hash differs in the full workspace release build although the source diff is confined to the Matching transport adapter. Matching CPU is measured from its own cgroup. Treat cluster throughput and aggregate CPU as whole-build measures.

## Dispatch and admission follow-up

To test the c128 CPU observation independently, run the same four-arm workflow with `concurrency=128`, `repetitions=5` on a second standard hosted runner. Use the same binary manifests and compare candidate/control Matching CPU-s/1,000 with A/A and per-pair direction. To verify the allocation directly, a hosted in-process replay can call decision poll on the `SharedNativeMatching` wrapper with the same synthetic handler and request on both commits, counting allocations on the caller thread after warmup. Keeping the allocation measurement separate leaves SDK workflow timing and MySQL contention out of that measurement.

In the existing c64 Matching profile, registry lookups consumed 1.36% inclusive. Poll lifecycle and delivery-loop stacks consumed 12.01% and 10.77% inclusive, respectively, with overlapping work. Those percentages do not establish the cost of detaching a worker, waiting for a reader, or admitting a queue. Removing detached delivery would require preserving the separate lifetimes of the poll request, queue claim, and in-flight History start. A fresh measurement should first determine how much time those boundaries consume at c128.

Use the frozen control with unmodified MySQL echo c64/c128 settings. In a diagnostic build, sample by workflow run ID at Matching add entry, admission return, sync offer completion or durable enqueue completion, poll claim, and History RecordStarted send/return. Count the sync, backlog and forwarded claims separately, with explicit counters for cached owners, cancelled polls and stale claims. Correlate timestamps with the History AddDecision/RecordStarted trace and use a second uninstrumented measurement for throughput. At the same resource limits, this separates latency waiting for admission or a poller from time spent after the claim. It also avoids drawing a design conclusion from inclusive stack counts or from a c1 History limiter trace.
