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

## 2026-12-04 session 2 (branch worker-archiver)
- DONE step 1 (c9f7e02ed + clippy fix): Go dispatcherImpl order + channelImpl port, LA retry (getRetryBackoffWithNowTime, ExpirationInterval, needRetry/timer reschedule), err-only LA marker (no resultJson), scheme-aware archiver retryability, Go dispatcher tests ported. CI green: https://github.com/auenkr/cadence-rust/actions/runs/47194615085
- DONE step 2 partial: activity metrics (cadence_latency/_ns + archiver_non_retryable_error, operation=Archiver*Activity, domain tag). CI green: https://github.com/auenkr/cadence-rust/actions/runs/47196288479
- LEFT step 2: replay-aware workflow/pump/handler metrics (ArchiverScope, ArchiverPumpScope, ArchiverArchivalWorkflowScope; Go replay_metrics_client.go suppresses during replay).
- LEFT step 3: scheduler port (go/service/worker/scheduler workflow.go 1035 lines, activity.go, client_worker.go) - needs SDK selector, query handler, ContinueAsNew, cancellable activity ctx. Not started.
- Step 4: workspace/query/tls-format failures are PRE-EXISTING on master (rustfmt diffs in cadence-matching/src/grpc_matching.rs, master run 47186572518); branch run 47190303031 had 0 diffs. Note only.
