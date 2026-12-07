# Worker domain deprecation parity audit

Go baseline: submodule `bb4833c865311f2e22eb6dfe73cad52b53dbaf4b`, with Cadence Go SDK `v1.4.0-rc.3`.

| Go symbols audited | Rust comparison |
| --- | --- |
| `workflow.go`: `DomainDeprecationWorkflow`, `activityOptions`, `retryPolicy` | `domaindeprecation::workflow` follows the same order: check pollers unless forced, disable both archival modes, deprecate, then run the batch V2 child. A child or visibility error stops the workflow. A successful child is followed by a three-minute timer and open count. A nonzero count permits up to three child attempts total. Activity options retain the 5m schedule-to-start and start-to-close limits, 30s heartbeat timeout, 10s/1.7/5m backoff, 24h retry expiration and the three Go non-retryable reasons. |
| `activities.go`: `CheckActivePollersActivity`, `DisableArchivalActivity`, `DeprecateDomainActivity`, `CheckOpenWorkflowsActivity` | `domaindeprecation::activity` checks both task-list maps in the reported replication clusters and excludes the scheduler task list. A missing domain on describe and active pollers produce the Go custom error reasons. Archival update requires both returned statuses to be disabled, and the supplied token is forwarded to archival update and deprecation. The count uses `CloseTime = missing`. Other failures retain their generic retry behavior, including access errors formatted with `%v` by the Go activities. Added the Go frontend client's 10s deadlines. |
| `entities.go`: `DomainDeprecationParams`; `helpers.go`: `Default*`, `Err*NonRetryable`; `batcher.BatchWorkflowV2` | Rust preserves the JSON keys, batch defaults, open-only termination query, recursive child termination flag, batch error reasons and the child domain/task-list inheritance. Rust keeps its deterministic UUID for new starts and uses the recorded, matching batch ID for Go histories. |
| `module.go`: `Config`, `New`, `Start`, `Stop`; worker service `startDomainDeprecation` | The always-on worker uses the system local domain and `domain-deprecation-tasklist`. The batch child is registered there even when the standalone batcher is disabled. Go passes `AdminOperationToken` through the batcher bootstrap, but the pinned batcher never reads it. Rust now starts ten poller loops of each type and enables background heartbeats for all four deprecation activities. The service stop signal is shared by the pool. |
| Go CLI `DeprecateDomain` and `DeleteDomain` entry points | The deprecation workflow changes domain state and terminates open workflow executions. Physical domain deletion uses a separate CLI command and admin operation, including interactive confirmation in the CLI. No storage deletion is part of this worker. |

Regression coverage includes a Go-shaped history with a randomly named batch child, the visibility wait before recounting, retry when the count stays positive, success when the count reaches zero, stopping at active pollers, and shutdown of the deprecation worker pool.

Remaining validation and parity gaps:

- Run deprecation end to end against Go Frontend/Matching/History, including a Go-started run that switches to Rust before child completion, active pollers across two clusters, archival update, termination and visibility convergence. A hand-built replay history exercises the ID transition. This branch has no mixed-cluster evidence or binary SHA256.
- Exercise heartbeat cancellation and in-flight shutdown against a running server. Rust sends a heartbeat every half timeout, while Go SDK batches successful background heartbeats and flushes near 80% of the timeout. Rust poll loops process tasks inline and its worker stop joins those loops, while Go separates polling and task execution with SDK slots. Full SDK startup, tracing and graceful in-flight draining remain distinct.
- Rust sorts poller names inside each response map and formats gRPC transport errors with tonic status text. Go map iteration order varies and uses the Go client wrappers and logger. Validate remote discovery and RPC behavior under cluster and transport failure.

Focused CI command: `gh workflow run rust-ci.yml --ref t3/worker-deprecation-parity -f package=cadence-worker -f clean_target=true`. This uses a fresh target with clippy followed by crate tests. No Cargo or Go commands ran on the development host.

CI run [47758007453](https://github.com/auenkr/cadence-rust/actions/runs/47758007453) was dispatched on `47df32c8f3f015c76d65dfdb228fb07c09cd8a09`. Conclusion pending at handoff. The branch's subsequent commit records this run in the audit only.
