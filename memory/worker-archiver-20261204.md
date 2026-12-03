# Worker archiver port (branch worker-archiver, 2026-12-04)

## Done
- SDK: `sdk/coroutine.rs` adds `ctx.go`, `new_channel` and `new_buffered_channel` (Go workflow.Go/Channel). `replay.rs` `poll_once` polls the root, then coroutines, until no progress (Go ExecuteUntilAllBlocked). `SignalChannel` is now Clone.
- `archiver/workflow.rs`: Go archival workflow, including the dynamic-config SideEffect, pump (carryover, timer and signal selector), handler coroutines, history (upload activity + delete local activity) and visibility, and continue-as-new.
- `archiver/activities.rs`: upload/delete/archiveVisibility activities, NodeBatchSource and unit tests.
- `archiver/client_worker.rs`: parses the archival yaml; `cluster_configured_for_archival` requires static history status=enabled and dynamic system.historyArchivalStatus=enabled. Runs a worker on cadence-system/cadence-archival-tl. Started from service.rs, and startup_plan now marks archiver Run.
- CI green (clippy + test, package=cadence-worker): https://github.com/auenkr/cadence-rust/actions/runs/47190303031. The workspace-format/query-format/tls-format failures were already there (cadence-api etc.).

## Known gaps
- No metrics. The local activity retry ignores ExpirationInterval. LA resultJson is "null" where Go writes "".
- Coroutine order only approximates the Go dispatcher. Internal errors are classified as retryable.
- No SDK coroutine replay test yet. No mixed-cluster archival gate has been run.

## Left
- Scheduler port: go/service/worker/scheduler/{workflow.go, activity.go, client_worker.go WorkerManager}. Types and cron already exist in scheduler/.
