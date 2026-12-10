# History scheduling on the durable two-CPU SQLite stack

This lane starts from master at \`7145ea38b\`. Its Rust, Go, and Go overlay inputs match the serialized SQLite adapter in hosted profile [48509178537](https://github.com/auenkr/cadence-rust/actions/runs/48509178537). The throughput goal is 3,899 durable SDK completions per second on two CPUs, equivalent to 0.513 stack CPU-ms per completion.

## Checkpoint

- \`841d172a8\` adds a diagnostics-only build. [48538271826](https://github.com/auenkr/cadence-rust/actions/runs/48538271826) runs the same binary twice with the recorder off and on, recording actual Tokio worker-core offers and reclaims, queue turns and empty outcomes, and Linux cgroup context switches. The scheduler receives only the two stack CPUs. SQLite durability, service images, live binary hashes and SDK outcomes are checked by the shared harness.
- \`4cee95688\` is the separately reversible candidate. Task submission awaits the priority lookup in the existing future. The normal cached-domain lookup can resolve without allocating a blocking handoff, while the existing queue adapter still handles pending submissions. This retains priority classification, the scheduler and rate limits, the commit and task-write gates, and the active-active policy lookup.

## On-CPU attribution of the SQLite adapter baseline

I verified the downloaded profile archive against GitHub's SHA256 `0b3426f0fde677a93663b9e3eda52d89964b972bd25b369ad86727175d909ae5`. The adapter arm completed 6,000 SDK echoes at concurrency 128, with 160.81 full-window workflows/s, 6.332 History CPU-ms per completion, and 10.793 total stack CPU-ms per completion. The sampled History SHA256 was `4df1e46ac39dccaef4ab0182a4fd748debc44ae46e552de102d873ce14657703`. [Profile archive](https://github.com/auenkr/cadence-rust/actions/runs/48509178537/artifacts/16391581977)

| Symbol criterion | Adapter-arm folded weight share |
| --- | ---: |
| Any named `block_in_place` ancestor | 85.04% |
| Kernel scheduler subtrees rooted at named switch or wake functions | 8.90% |
| Tokio runtime non-poll leaf frames | 2.76% |
| Union of the preceding two scheduler categories | 11.65% |
| Scheduler union on stacks also carrying a named SQL or sync frame | 9.06% |
| Tokio blocking pool task submission subtree | 0.46% |
| Task-priority assigner subtree | 0.53% |
| Task-priority assigner subtree intersected with the scheduler union | 0.25% |
| Virtual queue subtree | 1.74% |
| Immediate queue subtree | 1.51% |

A blocking-pool task can carry a Tokio runtime worker and its later work. The 85.04% mixed category includes application execution and SQLite. Scheduler subtrees above are restricted to explicit kernel schedule/wake frames, and Tokio runtime leaf frames exclude poll trampolines. The leaf criterion can miss inlined attribution. These categories measure sampled running code. Cross-thread wake cost can appear outside the initiating stack. [Frame criteria](../../evals/benchmark/history-scheduler/folded.py) · [Exact profile weights](history-scheduler-handoff-20261210/profile-attribution.json)

The measured scheduler categories correspond to about 0.738 History CPU-ms per echo when scaled by History's measured CPU. Removing all measured work in those categories would leave about 10.06 total stack CPU-ms per completion, roughly 199 completions/s on fully utilized CPUs at that remaining cost. The 3,899 target requires reductions across the larger workload. The priority path appears in 40 folded lines. For ordinary domains the active-cluster manager returns from its cached domain data before reaching the policy await. The baseline still calls `block_in_place` to drive that ready lookup. Priority is assigned once per fresh non-replication task, including the durable queue work exercised by activity-heavy workflows. [Priority assignment](../../rust/crates/cadence-history/src/task/priority_assigner.rs) · [Active-cluster lookup](../../rust/crates/cadence-history/src/wiring/assembly/active_cluster_manager.rs)

## Candidate hosted qualification

| Lane | Head | Run |
| --- | --- | --- |
| Four alternating unprofiled SDK echo pairs and three activity-heavy pairs | `dee9567b61d7b03aaa4d9cb62e27bee026712132` | [48541881023](https://github.com/auenkr/cadence-rust/actions/runs/48541881023) |
| Workspace formatting, fresh Clippy, then workspace tests | `dee9567b61d7b03aaa4d9cb62e27bee026712132` | [48541744702](https://github.com/auenkr/cadence-rust/actions/runs/48541744702) |
| Same-file SQLite SDK recovery after all four Rust services receive SIGKILL | `dee9567b61d7b03aaa4d9cb62e27bee026712132` | [48541744596](https://github.com/auenkr/cadence-rust/actions/runs/48541744596) |
| Standalone Rust History with original Go peers, History and MySQL restart, TCP fallback | `dee9567b61d7b03aaa4d9cb62e27bee026712132` | [48541744425](https://github.com/auenkr/cadence-rust/actions/runs/48541744425) |

An earlier async-through-submission version changed the internal submission interface. I cancelled [benchmark 48538856564](https://github.com/auenkr/cadence-rust/actions/runs/48538856564), [workspace 48538856529](https://github.com/auenkr/cadence-rust/actions/runs/48538856529), [SQLite recovery 48538856942](https://github.com/auenkr/cadence-rust/actions/runs/48538856942), and [Go-peer recovery 48538856462](https://github.com/auenkr/cadence-rust/actions/runs/48538856462) on its head `a4317b799`. The one-file candidate keeps that interface and the blocking fallback for pending work.

The unprofiled benchmark uses two shared CPUs for the four services, separate CPUs for the SDK and sampler, disk-backed SQLite WAL, stock FULL sync, a fresh database per arm and the original Go SDK over TChannel. The echo cells use 6,000 measured workflows, 200 warmups, concurrency 128 and no offered-rate cap. The same runner uses the same two images for the activity-heavy cells, with 1,500 measured workflows, 80 warmups, concurrency 128 and 15 starts/s. The activity rate cap allows direct comparisons of CPU per completion and tail latency at a fixed load. The exact image and live binary SHA256s, errors, CPU and memory measures, and resource limits are retained in the artifact.

The initial synchronous candidate at `0a6708cb9` had the wrong import for `FutureExt`. History uses the existing `futures-util` dependency. [Workspace Clippy](https://github.com/auenkr/cadence-rust/actions/runs/48539609517), [SQLite SIGKILL build](https://github.com/auenkr/cadence-rust/actions/runs/48539609106), and [Go-peer build](https://github.com/auenkr/cadence-rust/actions/runs/48539609112) rejected the import. I cancelled [the superseded benchmark](https://github.com/auenkr/cadence-rust/actions/runs/48539609365) before its measurements.

### SQLite SIGKILL result

[48541744596](https://github.com/auenkr/cadence-rust/actions/runs/48541744596) succeeded on `dee9567b61d7b03aaa4d9cb62e27bee026712132`. The SDK worker stopped before History acknowledged the signal. The gate confirmed four Rust process deaths after SIGKILL, retained the nonempty workflow WAL, reopened the same device/inode pairs, and processed the persisted signal with a new decision completion on original run `5ca5fd8a-4129-4da6-8ed6-2c2fb9e27d2b`. Samples and restart exited 0. Debug History SHA256 was `1e1ecd7666fc1c92fd95718f53de926a9462b50e606bcf7faac0415bc2b8a315`. The downloaded archive matched SHA256 `67bb0fb6074e9de3fd5480a24ecc91807292818823c9a2a270e542e546ce60d9`. [Archive](https://github.com/auenkr/cadence-rust/actions/runs/48541744596/artifacts/16405520716) · [Recovery proof](history-scheduler-handoff-20261210/sigkill/)

### Go-peer recovery result

[48541744425](https://github.com/auenkr/cadence-rust/actions/runs/48541744425) succeeded on `dee9567b61d7b03aaa4d9cb62e27bee026712132`. One standalone Rust History ran with original Go Frontend, Matching, and Worker and MySQL at durable settings 1/1/1. Five seeded SDK runs each completed exactly one workflow and activity across carried state, History SIGKILL, graceful History restart, MySQL restart, and TCP fallback. The gate's History SHA256 was `b83b7b3482e8f2d51f84ee1417912b415c2c32dc06800f7e5261393d42f7bf8b`. The downloaded archive matched SHA256 `a59e4d4ace70ebc80baae527228a55b23c009bc23d9fac830a69e82a1ac2e4fa`. [Archive](https://github.com/auenkr/cadence-rust/actions/runs/48541744425/artifacts/16404401642) · [Mixed gate proof](history-scheduler-handoff-20261210/mixed/)

### Fresh workspace result

[48541744702](https://github.com/auenkr/cadence-rust/actions/runs/48541744702) succeeded on `dee9567b61d7b03aaa4d9cb62e27bee026712132`. Formatting passed. Hosted CI selected `$RUNNER_TEMP/cargo-target-final` and skipped the Rust cache, passed workspace Clippy with warnings denied, then passed workspace tests. The test step reported 4,093 passed, zero failed and 45 ignored across 59 suites. The downloaded logs matched SHA256 `9991942bb2bf5bccdd0a7b99cd48d167f8079c3fadd6ee72fabb87b19738e00d`. [CI logs](https://github.com/auenkr/cadence-rust/actions/runs/48541744702/artifacts/16405318369) · [Test results and step order](history-scheduler-handoff-20261210/workspace/)

## Exact scheduler event counts

[48538271826](https://github.com/auenkr/cadence-rust/actions/runs/48538271826) succeeded at `841d172a848b2f23cf6557712916fb8a62fb0f21`. It ran eight cells with 2,400 measured and 150 warmup echoes each, for 19,200 measured successes and zero failures. Each pair alternated probe off and on with byte-identical binaries. The Intel Xeon 6975P-C runner used CPUs 0–1 for the stack, CPUs 2–3 for the SDK and sampler, and disk-backed ext4 SQLite. The optimized diagnostic History SHA256 was `0339e3af490b6d7050130e7f50d003d23d22c66001e9bf5d939864d8ce319afe`. The SDK driver SHA256 was `82c24d811f95644ca5680f2c615ef6058f505449da447d3ba8c666102b237277`. The downloaded archive matched SHA256 `0e06299a5725edb6bfd88b89d2d4ee91dfb05bb9b6ec2852fe913847474cb6e1`. [Archive](https://github.com/auenkr/cadence-rust/actions/runs/48538271826/artifacts/16407295663) · [Retained results and manifests](history-scheduler-handoff-20261210/diagnostic/)

The software PMU counted context switches, CPU migrations and task clock for the History cgroup in both arms. The capture noticed the SDK start marker within 3.5–9.8 ms, and perf exited 11.1–19.1 ms after the SDK end marker. The Rust recorder counted Tokio's worker-core slot offers and reclaims at the actual branch sites in Tokio 1.53.3. The difference counts offers taken by a replacement thread, subject to an offered core still in flight at either snapshot boundary. Queue and Tokio counts use complete one-second snapshot intervals inside each SDK measurement and their own counts of completed SDK workflows. [Probe](../../evals/benchmark/history-scheduler/instrument.py) · [Kernel observer](../../evals/benchmark/history-scheduler/context_switches.py) · [Reduction](../../evals/benchmark/history-scheduler/report.py)

| Pair | SDK concurrency | Probe-off / on Linux context switches | SDK successes per arm | Probe-on core offers / reclaims / difference | SDK successes in Tokio window | Probe-on virtual turns / no slice / empty loads | Probe-on immediate notifications / empty |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 237,946 / 238,281 | 2,400 | 38,160 / 17,681 / 20,479 | 2,374 | 6,951 / 140 / 0 | 7,121 / 0 |
| 2 | 1 | 237,809 / 237,771 | 2,400 | 37,882 / 17,277 / 20,605 | 2,394 | 7,006 / 149 / 0 | 7,183 / 0 |
| 1 | 128 | 258,490 / 263,192 | 2,400 | 27,224 / 7,059 / 20,165 | 2,113 | 933 / 0 / 0 | 6,308 / 721 |
| 2 | 128 | 261,182 / 260,536 | 2,400 | 28,831 / 7,362 / 21,469 | 2,263 | 1,013 / 0 / 0 | 6,671 / 727 |

At concurrency 128 the probe-off arm averaged 107.70–108.83 History context switches per completion. The probe-on cells saw 12.74–12.88 core offers and approximately 9.49–9.54 offers taken by another Tokio thread per completion. Those values were 15.82–16.07 and 8.61–8.63 at concurrency 1. Many of the c1 offers were reclaimed by the originating worker. The kernel count includes SQL, I/O, mutex and scheduler switches across the History process.

At concurrency 128, 10.9–11.4% of immediate notification turns found the read watermark already covered, or 0.32–0.34 per completed workflow. An immediate turn first checks outstanding writes and computes the commit-aware watermark. No-load virtual turns accounted for zero observations at c128 and around 0.06 per completion at c1. The virtual queue waits on the configured load limiter before checking for a slice. Skipping that wait would change which queues use the shared load budget. These counts favor targeting the priority bridge over the measured empty turns. [Task-write gate](../../rust/crates/cadence-history/src/queuev2/queue_base.rs) · [Virtual-queue load check](../../rust/crates/cadence-history/src/queuev2/virtual_queue.rs)

| Pair | SDK concurrency | Probe-off / on full wf/s | Probe-off / on middle wf/s | Probe-off / on History CPU-ms per workflow | Probe-off / on stack CPU-ms per workflow | Probe-off / on SDK p99 ms | Probe-off / on stack peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 27.43 / 27.33 | 27.65 / 27.43 | 5.263 / 5.213 | 10.136 / 10.024 | 101.0 / 101.2 | 239.5 / 237.6 |
| 2 | 1 | 27.38 / 27.53 | 27.44 / 27.35 | 5.270 / 5.200 | 10.100 / 10.028 | 101.1 / 101.0 | 238.3 / 236.7 |
| 1 | 128 | 192.90 / 191.16 | 191.48 / 192.78 | 4.616 / 4.672 | 8.785 / 8.856 | 1266.8 / 1133.5 | 339.8 / 330.5 |
| 2 | 128 | 190.71 / 185.67 | 191.48 / 186.82 | 4.639 / 4.772 | 8.827 / 8.992 | 1162.0 / 1441.6 | 334.7 / 337.2 |

At concurrency 128 the recorder changed full throughput by −0.90% and −2.65% versus the adjacent byte-identical arm and History CPU per completion by +1.22% and +2.86%. Probe-off History process peak RSS was 165.8–170.1 MiB. The probe-off saturated stack used about 8.8 CPU-ms per completion. At that cost, supplying two fully utilized CPUs implies approximately 227 completions/s. The 3,899 goal requires around 17× lower CPU per completion at the observed workload shape. In those two probe-off cells, Frontend alone used 2.64–2.65 CPU-ms and Matching alone used 1.51–1.53 CPU-ms per completion. Even eliminating the entire measured History CPU leaves 4.17–4.19 stack CPU-ms per workflow, equivalent to about 478 workflows/s on two fully utilized CPUs at the remaining cost.

## Reproduction

Set `candidate_ref` to a branch at the recorded candidate head to repeat the paired benchmark. The workflow builds the pinned control separately, builds the candidate fresh, verifies the live image and binary identities, then runs both SDK workloads on one measurement runner.

```sh
gh workflow run frontend-matching-benchmark.yml --ref "$candidate_ref" \
  -f service=history -f database=sqlite-compare -f rust_services=all \
  -f control_ref=7145ea38b -f trace_decision=history-priority-ab \
  -f mysql_args=none -f shape=echo -f requests=6000 -f warmup=200 \
  -f concurrency=128 -f repetitions=4 -f profile=0 -f fresh_build=true
```

Reproduce the scheduler diagnostic from `841d172a848b2f23cf6557712916fb8a62fb0f21` with `trace_decision=history-scheduler`, `concurrency=1,128`, `requests=2400`, `warmup=150`, and `repetitions=2`. The workflow requires the control to have identical source inputs before applying the temporary Docker build instrumentation. Run `python3 evals/benchmark/history-scheduler/report.py <extracted-artifact>/paired-benchmark` to reduce the downloaded observations.

The exact candidate and control release builds and the SQLite smoke preflight completed successfully in [48541881023](https://github.com/auenkr/cadence-rust/actions/runs/48541881023) before the echo measurement began.

## Unprofiled candidate result

[48541881023](https://github.com/auenkr/cadence-rust/actions/runs/48541881023) succeeded at `dee9567b61d7b03aaa4d9cb62e27bee026712132` on one AMD EPYC 9V74 runner with disk-backed ext4 SQLite. All 48,000 measured echoes and 9,000 measured activity-heavy workflows succeeded with zero SDK errors. The live four-service hashes, fresh SQLite databases and WAL checks, and clean teardown were verified for all 14 measured cells. The two arms' Frontend, Matching, and Worker binaries matched byte for byte. History differed as intended. There was one 0.698 ms cgroup quota-throttle event on control History in activity pair 3. The downloaded benchmark archive matched SHA256 `1c1796a72c325e4a78a90bbd527ba14b5912219d989f612f8125ddd7fbf06ae5`. [Archive](https://github.com/auenkr/cadence-rust/actions/runs/48541881023/artifacts/16415500257) · [Per-service CPU, peak RSS, SDK results, and runner identity](history-scheduler-handoff-20261210/priority-ab/)

| Binary | SHA256 |
| --- | --- |
| Control History | `a59248a81692d4b3a1d8b9619e9e6d40eacfc99ec05b7fc3c80ae40e9584d962` |
| Candidate History | `fd5848ada6e2c56c7b014475e1cd385f3339b01907c6538a7774444cbe5d56ef` |
| Frontend and Matching | `bb3d040a9bcfa092c55f60629b8f8002f441fd91cdde85ae0698c4863b0562aa` |
| Worker | `f36250ef188ca6b120417406befea0dfefed38a7086cafafaa8379c466c3a11a` |
| Go SDK driver | `82c24d811f95644ca5680f2c615ef6058f505449da447d3ba8c666102b237277` |

| Workload and pair order | Full / middle wf/s | History / stack CPU-ms per workflow | SDK p99 ms | Stack peak MiB |
| --- | ---: | ---: | ---: | ---: |
| Echo 1 control | 98.08 / 98.76 | 6.757 / 12.325 | 3061.0 | 352.6 |
| Echo 1 candidate | 102.83 / 92.18 | 6.330 / 11.731 | 2956.5 | 355.3 |
| Echo 2 candidate | 81.69 / 71.84 | 6.782 / 12.116 | 5041.4 | 355.7 |
| Echo 2 control | 108.53 / 112.69 | 6.308 / 11.535 | 2420.1 | 356.2 |
| Echo 3 control | 87.61 / 87.32 | 6.564 / 11.819 | 4397.3 | 362.6 |
| Echo 3 candidate | 109.31 / 110.08 | 6.369 / 11.621 | 2952.8 | 355.4 |
| Echo 4 candidate | 84.37 / 93.93 | 6.833 / 12.204 | 7045.9 | 353.2 |
| Echo 4 control | 65.65 / 59.34 | 7.349 / 12.761 | 5685.8 | 346.4 |
| Activities 1 control | 14.930 / 15.018 | 26.603 / 53.532 | 2601.6 | 319.4 |
| Activities 1 candidate | 13.433 / 11.081 | 30.571 / 59.282 | 18746.1 | 341.7 |
| Activities 2 candidate | 14.932 / 14.166 | 31.396 / 61.239 | 6992.0 | 321.6 |
| Activities 2 control | 14.925 / 14.749 | 26.879 / 53.803 | 2926.2 | 325.7 |
| Activities 3 control | 14.808 / 13.654 | 31.687 / 59.939 | 9505.1 | 352.8 |
| Activities 3 candidate | 14.681 / 13.755 | 30.466 / 57.899 | 11301.6 | 328.8 |

Echo History CPU per success fell a median 4.65% and stack CPU fell 3.02%, with increases in pair 2. Middle throughput moved −6.66%, −36.25%, +26.07%, and +58.30%. The median paired p99 change was +10.25%. The control's own middle throughput ranged from 59.34 to 112.69 workflows/s. Echo results therefore give limited confidence in the throughput gains.

Activity-heavy p99 rose 620.56%, 138.95%, and 18.90% in the three pairs. The median changes were −3.95% for middle throughput, +14.92% for History CPU per success, and +10.74% for stack CPU per success. Activity peak History RSS moved +5.61%, −2.14%, and −12.46%. The activity latency and CPU measurements give no basis to retain the candidate. The experiment is preserved at the tested SHA and the branch restores the starting Rust tree. Future attribution can correlate the measured core offers with the SQL call sites and durable write phases, which account for substantially more measured time than the ready priority lookup or known-empty virtual queue turns.
