# Native Matching CPU and exhausted reader turns

Base `dc630f5760f3830426da56c97ba3460acffe5542`, Rust tree `cfe29815aab3dab05b81c2a77f2b0819e584e8b6`. The earlier two-CPU SQLite run measured 1.477–1.480 Matching CPU-ms per successful echo workflow. The first-stage MySQL trace placed most decision delivery tail time in the queue between discovery and the dispatch head. That trace measures elapsed time and predates the SQLite adapter integration. [Two-CPU capacity](low-end-sqlite-capacity-20261210.md) · [Matching delivery trace](matching-decision-trace-20261209.md)

The native reader submitted a blocking admission job after every fetch, including empty results, and another after each fetched batch was fully admitted. On both paths `ReaderTurnBytes::next` returns `Ok(None)` immediately. It reads neither the wall clock nor the queue state. The candidate skips this submission when there are no fetched tasks left. A nonempty turn still calls the existing admission and expiry logic. The reader permit is held across buffer sends and dropped at the same point. The `scan_pending` result still controls the immediate rescan. Ack, GC, read and write limits, and the dispatcher are unchanged. [Candidate source](https://github.com/auenkr/cadence-rust/commit/f1194c5315a4df1682d3d6633170afce2d18d1ff)

## Reproduce

The benchmark checkpoints reuse the tested two-CPU SQLite harness from `e38ad09f31e7cc97c7c1039fb06c9ffc4339bf6d`. The sampled runs target the Matching process and its threads at 199 Hz with frame pointers. Each profile and unprofiled baseline is a same-binary A/A pair on a standard GitHub Ubuntu runner. The benchmark disables sticky execution and uses the SDK's default decision/activity pollers and 1,024-byte echo/activity payload. Each cell starts from fresh, disk-backed SQLite workflow and visibility databases in WAL mode. Cadence shares two logical CPUs, with 896 MiB in aggregate memory limits and swap disabled. The SDK driver and resource sampler use the other CPU set.

Use `.github/workflows/frontend-matching-benchmark.yml` with `database=sqlite-compare`, `control_ref=dc630f5760f3830426da56c97ba3460acffe5542`, `rust_services=all`, `mysql_args=none`, `fresh_build=true`, and `concurrency=128`. At baseline head `710105fb489186f84ee48b89edcc8c355f8b43f1`, use `repetitions=1`, `trace_decision=low-end-sql` and `profile=matching` or `profile=0`. Use `shape=echo`, `requests=6000`, `warmup=200`. For activities use `shape=activities`, `requests=1500`, `warmup=80`, `target_rate=15`. Each activity workflow does five sequential and five parallel activities.

At candidate head `f1194c5315a4df1682d3d6633170afce2d18d1ff`, use `trace_decision=matching-role-ab`, `profile=0`, and four repetitions for echo or two for activities. Alternating control/candidate and candidate/control order repeats the comparison on one runner. Only the Matching process uses the candidate executable. Frontend, History, and Worker run from the baseline image in every cell. The runner verifies the image identity, executable SHA-256, and effective cgroup limits per role. Compare matching and stack CPU per successful workflow, full and middle-half throughput, p99, sampled peak memory, and SDK errors. For the capped activity workload, CPU per success and latency are the useful pair outcomes; both arms can reach the configured rate.

## Hosted checkpoints

| Run | Head | Validation |
| --- | --- | --- |
| [48530317580](https://github.com/auenkr/cadence-rust/actions/runs/48530317580) | `710105fb4` | Baseline Matching-only perf, c128 echo A/A |
| [48530317543](https://github.com/auenkr/cadence-rust/actions/runs/48530317543) | `710105fb4` | Baseline Matching-only perf, c128 activities A/A |
| [48530317572](https://github.com/auenkr/cadence-rust/actions/runs/48530317572) | `710105fb4` | Unprofiled c128 echo A/A |
| [48530317456](https://github.com/auenkr/cadence-rust/actions/runs/48530317456) | `710105fb4` | Unprofiled c128 activities A/A |
| [48530801765](https://github.com/auenkr/cadence-rust/actions/runs/48530801765) | `a5815fa57` | Baseline mixed restart build, cancelled by the candidate dispatch |
| [48531234647](https://github.com/auenkr/cadence-rust/actions/runs/48531234647) | `f1194c531` | Matching-only echo A/B, four alternating pairs |
| [48531234425](https://github.com/auenkr/cadence-rust/actions/runs/48531234425) | `f1194c531` | Matching-only activities A/B, two alternating pairs |
| [48531234629](https://github.com/auenkr/cadence-rust/actions/runs/48531234629) | `f1194c531` | Fresh uncached workspace Clippy then workspace tests |
| [48531234211](https://github.com/auenkr/cadence-rust/actions/runs/48531234211) | `f1194c531` | The Go SDK resumed the pre-restart workflow and activity. The extra three-partition probe failed during owner lookup because the lane omitted `--probe-list-partitions`, which installs the fixture-scoped partition settings. |
| [48533428938](https://github.com/auenkr/cadence-rust/actions/runs/48533428938) | `4d1e7ffd1` | The three partitions drained after the kill. The lease assertion failed because the SQLite observer returned row counts for both range and backlog queries. |

The first mixed run launched standalone Matching SHA-256 `98494f4702f4724903db6cfa6ff78c79961addab2d60a99f97bd2ebbd67c2fa0`. Its SDK log and topology record show the pre-restart workflow/activity completed with the original Go peers and no Go Matching. The three-partition test stopped before the kill because both members' listings lacked child partition 1. The retry supplies the same fixture flag used by the existing PostgreSQL and MySQL probes.

The second run launched SHA-256 `7610319acd23a4981bad9b3a04a4fe2dfdd0cb0ab7d79a1915aab8129cd38041`. The production recovery checkpoint recorded one workflow completion after owner loss, lease advancement from 1 to 2 and zero queued rows after completion. The subsequent three-partition probe reached its final lease assertion after delivering all three activities and confirming zero queue rows. Its SQLite fallback ignored the range selector, comparing row count before the kill (1) with row count after the drain (0). A read of the captured database found root range 2, both child ranges 1, and zero tasks across all three partitions. The observer now selects `task_lists.range_id` when requested, with the existing count query preserved for backlog.

The candidate remains experimental until the pairs show replicated Matching CPU savings without a systematic throughput, latency, memory, or correctness regression. CI formatting, fresh Clippy and workspace tests, the mixed Go SDK, and durable restart must all pass. The mixed gate records the standalone Matching binary SHA-256 independently of the benchmark server role executable.
