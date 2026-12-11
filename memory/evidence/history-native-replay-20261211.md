# Native History echo replay

This diagnostic measures the Rust History engine on the fixed nonsticky Go SDK echo shape. The service target is 3,899 sustained durable SDK echoes/s on two logical server CPUs, which allows 0.512952 CPU-ms per successful workflow for the whole server. The replay begins from origin/master `531efebc617373abe6e0b6b5b5a1cdd8fca7d9a0`. The crate-native fixture and replay compile only as tests.

## Capture

[Capture run 48692072932](https://github.com/auenkr/cadence-rust/actions/runs/48692072932) succeeded at `38927e9365997c04966e0fabcebe7692571b927d`. It ran the unchanged Go SDK driver over the four-role pinned Rust SQLite deployment from [bundle run 48640697536](https://github.com/auenkr/cadence-rust/actions/runs/48640697536). The fixture uses the same 1,024-character echo, TChannel, stickiness disabled, and SDK version as the throughput work. The capture ran 200 warmups and 256 measured requests at concurrency 128, with all 256 results equal to the input and zero SDK errors. The capture operated on distinct server and SDK CPU pairs. It selected one run with the activity start in the decision completion batch and one with a standalone Matching start. Both have 11 events. The script read the API history, the original version-0 ThriftRW batches, and the closed execution row from SQLite. It repeated the physical and API reads after SIGKILL of all four roles and reopen on the same SQLite files, and checked equality.

| Capture identity | SHA-256 |
| --- | --- |
| Capture archive | `796057b1b367494aa37a4e569bd3adbb161865dadc6993504fcc095d3c67e4ef` |
| Retained capture | `397810b1fc58c125715a6fd2a18a0f90a8f46e89d0f2294f48747f0688c3eb41` |
| SDK driver | `e5960fed7e3d5289629f1b7867b619c8e06b80a1332e0dd07e327e8beb46b970` |
| Live History | `a59248a81692d4b3a1d8b9619e9e6d40eacfc99ec05b7fc3c80ae40e9584d962` |
| Live Frontend and Matching | `bb3d040a9bcfa092c55f60629b8f8002f441fd91cdde85ae0698c4863b0562aa` |
| Live Worker | `f36250ef188ca6b120417406befea0dfefed38a7086cafafaa8379c466c3a11a` |

[Capture artifact](https://github.com/auenkr/cadence-rust/actions/runs/48692072932/artifacts/16475829319)

## Scope and reproduction

The test drives the same native engine entry points as the live workflow. The timed run exercises active-domain checks, workflow and shard guards, mutable-state preparation, decision validation and application, event construction, append batch encoding, task row encoding, and the synchronous-ready fixture stores. The fixture stores apply the real requests, check the next-event condition and retain the resulting state and batch bytes. Capture verification verifies the batch boundaries, event order, links, payloads, persisted closed-state fields and blob round trips. Separate untimed inputs exercise condition failure after an append, retry, stale shard ownership, duplicate and conflicting starts, premature or stale outcomes, and decision rollback. Test clocks replay recorded progress within a workflow and the engine allocates fresh workflow run and task IDs.

The measurement excludes the service RPC and SDK request paths, queue polling and actual task delivery, notification fanout, competing shard writers, SQL execution and durability. It includes in-memory fixture and request construction CPU. A separate row measures the SQL execution-state encoder over the snapshots from each successful transition. That row is the only standalone codec cost added to the engine envelope. The event-batch encoding and history-read decoding measurements use captured batches to give scale. Event encoding already runs inside the engine envelope, and the engine may avoid decoding some batches via its cache. Do not add those figures to the envelope.

Start the hosted measurement with `gh workflow run history-replay.yml --ref t3/diagnostic-history-replay`. It builds with thin LTO and 16 codegen units in a fresh runner target. The test executable checks both captures before any timed batch. Each worker has its own current-thread Tokio runtime and an assigned logical CPU, reuses 32 workflow harnesses, and clears execution and history state outside the timed intervals. The measurement alternates CPU assignment and balances batch sizes and order of clocked versus unclocked modes. The primary number uses one thread CPU and wall sample around each group of 32 workflows. Per-transition estimates come from a separate paired run with thread CPU timestamps at engine-call boundaries. The reducer is `python3 evals/benchmark/history-replay/summarize.py <artifact>/replay.log`. Archived fixtures allow repeating the measurement after the capture artifact expires.

To recapture, dispatch with `-f capture=true`. The capture step uses the read-only runtime bundle from run 48640697536 and verifies its runtime and SDK hashes and the source trees of the Go driver, Go submodule and overlay. If the bundle expires, regenerate it using the pinned [media workflow](https://github.com/auenkr/cadence-rust/blob/b1a99c65a7d29914e82874ee1e85133b7677628b/.github/workflows/sqlite-media-wait.yml) and update the download run ID.

## Hosted validation

| Run | Head | Conclusion |
| --- | --- | --- |
| [48692868799](https://github.com/auenkr/cadence-rust/actions/runs/48692868799) | `63ca7d6eb971711d86e36587396520658fc1b7b6` | Workflow rejected a runner context in job-level environment configuration. |
| [48693013180](https://github.com/auenkr/cadence-rust/actions/runs/48693013180) | `0e35ea68a4c2fe099736fda97f6a03e739193d4b` | Release compilation and local-route happy-path comparisons passed. An incorrect expectation for the duplicate terminal reply stopped verification before timing. |
| [48695175617](https://github.com/auenkr/cadence-rust/actions/runs/48695175617) | `a00556113d558193462c3adb90ae7d4bd5b8511c` | Passed release compilation, both captured-route verifications and timing. CI applied the same formatting patch committed at `d2f8d4f3b` before building. |
| [48695299834](https://github.com/auenkr/cadence-rust/actions/runs/48695299834) | `d2f8d4f3b448e6198c77268b6c8d7a452322abbb` | Passed formatting, fresh uncached workspace Clippy with warnings denied, then workspace tests. 4,095 passed, zero failed and 46 ignored. The timing test ran separately in the optimized replay. |

The optimized replay executable SHA-256 was `b0481c23818e95d56b5481044959321962be64fb2e90882740f0b6a6e259d1aa`. The measurement archive matched SHA-256 `5c54abbf8887ddb1a77daadb60f3941d1d0932c7f172bd0e18d849706bb160fa`. The runner used Linux CPUs 0 and 2 on distinct cores of an AMD EPYC 7763 with Rust 1.100.1. Both verifications ended with the captured next-event ID 12, completed state and close status, last event batch starting at 10, and no pending decision or activity. [Hosted archive](https://github.com/auenkr/cadence-rust/actions/runs/48695175617/artifacts/16478677501) · [Raw timing](history-native-replay-20261211/replay.log) · [Reduction](history-native-replay-20261211/reduced.json) · [Verification](history-native-replay-20261211/verify.log)

The [workspace validation archive](https://github.com/auenkr/cadence-rust/actions/runs/48695299834/artifacts/16478938260) records the dedicated runner target and zero exit codes.

## CPU budget

The fixed SDK census observed 92.2% local activity starts and 7.8% Matching fallback. Weight each pair by that observed mix, then take the median across eight pairs. Each route ran 49,152 workflows in each timing mode. The budget includes the separately measured execution SQL encoder exactly once. [Fixed SDK census](local-activity-dispatch-20261211.md)

| Scope | Median CPU-ms per echo | Min–max |
| --- | ---: | ---: |
| Native engine, local activity | 0.231 | 0.230–0.277 |
| Native engine, Matching fallback | 0.266 | 0.263–0.306 |
| Native engine, weighted | 0.234 | 0.232–0.279 |
| Additional SQL execution-row encoder, weighted | 0.012 | 0.012–0.013 |
| Native engine plus execution-row encoder, weighted | **0.246** | **0.244–0.292** |
| Remaining from 0.513 CPU-ms, weighted | **0.267** | **0.221–0.269** |

The engine envelope and execution-row encoding consume 48.0% of the target budget at the median and 56.8% in the slowest pair. The first two 4,096-workflow pairs used 0.263 and 0.292 ms combined. Later pairs, including both batch sizes, both CPU assignments and both timing orders, stayed between 0.244 and 0.246 ms. Thread CPU accounted for 92.5–92.8% of timed wall on the local route and 88.4–88.9% on the Matching route. The stable ratios show that the early higher CPU readings persist after subtracting time off-CPU. The cause of the first two samples’ higher cost is unassigned. Transition timing used more clock calls, and the median paired ratio put the clocked mode 4.4–5.0% above the primary mode. Use the primary mode for budget comparisons.

| Transition or isolated codec | Local median CPU µs | Matching median CPU µs |
| --- | ---: | ---: |
| Create | 54.7 | 55.2 |
| First decision start | 32.7 | 32.9 |
| Decision completion that schedules the activity | 52.7 | 47.2 |
| Standalone activity start | — | 41.7 |
| Activity outcome and scheduling the next decision | 29.9 | 27.8 |
| Second decision start | 21.7 | 23.3 |
| Terminal decision and workflow completion | 48.8 | 48.2 |
| All history batches, encode only | 5.7 | 5.9 |
| All history batches, decode only | 22.9 | 22.2 |
| All execution rows, SQL encode only | 12.0 | 14.1 |

Creation and the two decision completion calls account for about 65% of the clocked local path. They include state application, event and task construction, transaction preparation and fixture work. A codec-only rewrite has a small budget even if it eliminates all measured history encoding. At the median, the remaining 0.267 ms would allow at most 22 µs per logical History commit boundary if every remaining CPU cycle went to those writes. Storage, transport, task delivery and visibility all draw from that same remainder.

The fastest prior durable cell used 7.21 stack CPU-ms and 3.79 History CPU-ms per completion, while the recorder-off stock run on the same production source tree as this replay used 7.87 stack and 4.28 History CPU-ms per completion. The runs differ in hardware and measurement scope. They establish scale for the gap, and their values should not be subtracted from the replay envelope to assign work to individual components. The target still requires a quota-pinned durable SDK run. [Fastest prior cell](https://github.com/auenkr/cadence-rust/blob/99e37f3ee/memory/evidence/unix-grpc-streams-20261211.md) · [Stock History attribution](https://github.com/auenkr/cadence-rust/blob/9ca433346/memory/evidence/history-transition-cpu-20261211.md)
## Structural follow-up

Prototype opt-in CPU-pinned command loops, each owning a disjoint set of History shards, with a typed journal backend. Keep the engine's decision and event construction, the existing public and peer APIs, and the measured 6.078 append/mutation pairs per fixed echo. Route each command to its History owner once. Publish ready tasks from the acknowledged mutation at that owner so the local handoff uses the same persisted task IDs and ownership state as restart, redelivery and remote delivery. The objective is to remove repeated generic SQL row transactions, detached dispatch and same-owner routing together. Replacing storage alone leaves 3.42 CPU-ms per echo in the other roles of the fastest measured cluster.

The first experiment should submit the captured 6,262- and 6,272-byte histories in their original batch boundaries, real replay execution/task rows, and the same rejected attempts against preallocated per-shard log segments. Compare positioned data-sync writes on initialized extents against the previous file-extending, padded-frame replay. Count total CPU including kernel work, independently acknowledged records, and publication/recovery cost. Keep the append independently readable before the execution receipt. Only persist and expose the state and its tasks together after verifying shard range, current run and expected next event ID. Exercise conflicting updates, duplicate retry and ambiguous results, a B-only write failure while A can still commit, and SIGKILL after append, after mutation durability and before task handoff. Correlate the recovered ready tasks with their original IDs. The eventual two-core threshold is about 47,396 logical History boundaries/s before queue or visibility work.

The previous SQLite savepoint experiment coupled unrelated EIO outcomes at a shared outer commit. Per-record O_DSYNC and io_uring replays have also fallen short of the logical operation rate on disk-backed runners. Any future mechanism that combines physical flushes needs evidence of independent logical outcomes and both crash boundaries. Use a separate workload gate after the synthetic journal step with the unchanged Go SDK, durable services and process recovery.

[SQLite batching failure cases](sqlite-write-batching-20261210.md) · [Independent O_DSYNC replay](https://github.com/auenkr/cadence-rust/blob/c132622ee/memory/evidence/durable-io-20261211.md) · [Independent io_uring replay](https://github.com/auenkr/cadence-rust/actions/runs/48694931071)
