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
