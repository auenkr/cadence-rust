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
| Four alternating unprofiled SDK echo pairs and three activity-heavy pairs | `a4317b79934003a651fcf8747ce9b1bd330d9e4f` | [48538856564](https://github.com/auenkr/cadence-rust/actions/runs/48538856564) |
| Workspace formatting, fresh Clippy, then workspace tests | `a4317b79934003a651fcf8747ce9b1bd330d9e4f` | [48538856529](https://github.com/auenkr/cadence-rust/actions/runs/48538856529) |
| Same-file SQLite SDK recovery after all four Rust services receive SIGKILL | `a4317b79934003a651fcf8747ce9b1bd330d9e4f` | [48538856942](https://github.com/auenkr/cadence-rust/actions/runs/48538856942) |
| Standalone Rust History with original Go peers, History and MySQL restart, TCP fallback | `a4317b79934003a651fcf8747ce9b1bd330d9e4f` | [48538856462](https://github.com/auenkr/cadence-rust/actions/runs/48538856462) |
