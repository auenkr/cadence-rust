# History gRPC mutation continuation experiment

Base `e092ede11a15be34d673b1fe82f06595ab3ed7c9` is the fetched `origin/master`. The candidate lives on `t3/history-inline-continuation`. The overall target is 3,899 durable SDK echoes/s across two server CPUs, or 0.513 stack CPU-ms per completion.

The experiment covers only the 21 existing gRPC methods wrapped by History's `detached`. All use the original request conversion, gate checks, handler, absolute request deadline, persistence writes and queue publication. The environment flag `CADENCE_HISTORY_GRPC_INLINE_MUTATIONS=1` opts in. The same optimized binary with the flag off is the control.

## Ownership and cancellation

- The pinned allocation holds the mutation, its deadline scope, and its panic catcher. The request owns the only pointer. A completed poll removes it synchronously. Dropping a pending request takes that same pointer and submits it to the captured Tokio runtime. The submitted task polls it on entry and gives pending I/O a chance to replace the former waker. The owner and continuation cannot poll concurrently. A request dropped before its first poll has yet to start any work.
- The current History gRPC middleware installs inbound headers and caller type. The original spawned task starts without either. The inline scope explicitly clears both, preserving the default `unknown` caller type, internal outbound tagging and absence of a propagated transport deadline. The original History shard write deadline remains in its own task-local and stays absolute across the handoff.
- The candidate catches handler panics and returns the original gRPC INTERNAL code and panic text, omitting the spawned Tokio task ID from the message. Application statuses pass through. Runtime teardown may drop a submitted continuation, as it can drop the original detached task. A process kill relies on the existing persistent recovery logic.
- The dangerous interval identified by [the restart investigation](fix-restart-lost-wf-20261126.md) includes persistence operations that may already have committed but have yet to return to their callers. The unmodified task-write gate, guard, shard read-level advance, range renewal and notifications remain owned by the same operation through a caller drop. The real-engine fixture parks before an initial history append, after it before execution commit, and after execution and its tasks are committed before the store returns to queue publication. It compares persisted task types, exact notification IDs and counts, and the final read level with one uninterrupted start. The gRPC helper's tests cover a caller timeout with an armed wait, deadline and transport scope restoration, the returned application error, and a panic.

## Hosted runs

| Lane | Head | Run |
| --- | --- | --- |
| Format patch | `1cf326a614f721e200e787b11d4f38a8abd9f389` | [48722801677](https://github.com/auenkr/cadence-rust/actions/runs/48722801677), success |
| Focused History Clippy and tests | `b3b4ac145fbabf15211c6ab535f0a18e1731812b` | [48722996349](https://github.com/auenkr/cadence-rust/actions/runs/48722996349) |
| Initial benchmark workflow registration | `dae20b798b41c2171d74f5d56fa091d7ab160efe` | [48723337015](https://github.com/auenkr/cadence-rust/actions/runs/48723337015), invalid job environment context, no jobs ran |
| Optimized durable comparison | `8e8d4b04143529919546a31545aafcc9827f1bd3` | [48723463330](https://github.com/auenkr/cadence-rust/actions/runs/48723463330) |
| Original Go Frontend, Matching and Worker with standalone Rust History, History and MySQL restart | `8e8d4b04143529919546a31545aafcc9827f1bd3` | [48723462742](https://github.com/auenkr/cadence-rust/actions/runs/48723462742) |

The benchmark separates its traced handoff count from timed cells. Each timed cell runs on fresh disk-backed SQLite workflow and visibility databases with WAL and the bundled engine's FULL sync default. Four service processes share two logical CPUs. The SDK driver and sampler use the other two. Both closed-loop shapes alternate order over four pairs. A 60 starts/s fixed-arrival echo comparison alternates order across two pairs and verifies the completed payload and slow/fast histories through the real SDK. This offered load tests fixed-arrival behavior at a comparable rate. The saturated closed-loop throughput supplies the capacity indication. A release-candidate comparison requires repeatable CPU savings and no material throughput or p99 regression.
