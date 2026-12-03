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

## 2026-12-04 session 3 (branch worker-archiver)
- DONE: rustfmt grpc_matching.rs (3fe898c5c); SDK Selector (add-order first-ready) + replay tests (a42446be4, CI green run 47198158495).
- DONE: scheduler port: `scheduler/workflow.rs` (Go workflow.go + backfill handling, query scheduler-describe, signals, continue-as-new), `scheduler/activity.rs` (processScheduleFireActivity as local activity, watchWorkflowActivity, metrics), `scheduler/client_worker.rs` (WorkerManager: refresh every worker.schedulerRefreshInterval=1m, per-domain worker on cadence-scheduler, scheduler_worker_* metrics). service.rs: scheduler module is now Run (Go always starts the manager); per-domain gate is dynamic worker.enableScheduler (default false). CI green: https://github.com/auenkr/cadence-rust/actions/runs/47200927353
- DONE: archiver replay-safe metrics (`archiver/replay_metrics.rs`, Go replay_metrics_client.go) + all workflow/pump/handler metrics (Archiver, ArchiverPump, ArchiverArchivalWorkflow scopes; cadence_latency with domain=-1 NonDomainTag). Scheduler workflow metrics skip replay too (no operation tag, domain tag, like the Go SDK scope).
- Gaps: Selector picks first ready in add order, not Go callback-fire order within one batch. No membership LookupN (one host owns every domain; redundancy factor and lookup-failure/start-error counters unused). Dynamic config has no domain filter for worker.enableScheduler. Domain list comes from frontend ListDomains (Go uses domain cache). No scheduler workflow replay test and no mixed-cluster scheduler/archival gate yet.

## Session 4 (2026-12-04) — scheduler + failover v1
- 6eadcddd3 scheduler: ringpop LookupN ownership (worker ring, membership.rs, redundancy factor per-domain, lookup_failures counter), per-domain worker.enableScheduler, persistence list_domains domain cache. CI https://github.com/auenkr/cadence-rust/actions/runs/47205762346 success.
- 3038f3f13 failovermanager/workflow.rs: v1 FailoverWorkflow (query "state", pause/resume, GetVersion active-active), RebalanceWorkflow, GetDomains/Failover/GetDomainsForRebalance activities + unit tests; WorkflowInfo.memo. CI https://github.com/auenkr/cadence-rust/actions/runs/47206448016 success (clippy+test).
- LEFT: failover starter in service.rs (system.enableFailoverManager, domain cadence-system, tasklist cadence-sys-failoverManager-tasklist, register 4 wf + 5 acts); v2 workflow bodies (failover_v2/rebalance_v2 have helpers only); replay tests for failover + scheduler; Selector callback-order parity; start-errors counter N/A (spawn infallible); ES analyzer (task 3) not started.
- Deviation: rebalance iterates clusters sorted (Go map random); membership start failure logs instead of aborting.

## Session 5 (2026-12-04) — parity fixes, failover V2, ES analyzer
- 2bf4984d8: worker startup aborts when ringpop join fails (membership::start returns Err, "fail to start worker membership"). Selector: after blocking, the ready case with the smallest resolution stamp wins (Go callback-fire order; Core::stamp on timer fire / activity resolve / signal arrival). CI https://github.com/auenkr/cadence-rust/actions/runs/47209906462: clippy+test+fmt green.
- b04afccf2 + serde fix: failovermanager/v2.rs (FailoverWorkflowV2, RebalanceWorkflowV2, 3 V2 activities, Go JSON field names, nil slice -> null). service.rs starts it on cadence-system/cadence-sys-failoverManager-tasklist under dynamic system.enableFailoverManager (default true); 4 workflows + 6 activities (Go has 6). Run 47210375461 failed (DomainSnapshot missing serde); fixed in the next commit.
- ES analyzer: esanalyzer/workflow.rs (both cron workflows, Go activity options/retry, pause via worker.ESAnalyzerPause, domains from worker.ESAnalyzerWorkflowVersionMetricDomains / worker.ESAnalyzerWorkflowTypeMetricDomains, SearchRaw over HTTP on indices["cadence-visibility"], gauges workflow_version_count / workflow_type_count with no operation tag, errors only if every domain fails). Starter under dynamic system.enableESAnalyzer (default false), 10s start delay, AlreadyStarted = ok. TASK_LIST fixed to Go "cadence-sys-es-analyzer".
- Replay tests (sdk/tests.rs): ES analyzer schedule + complete, failover V2 schedule + invalid params fail, rebalance V2 schedule. Final CI: https://github.com/auenkr/cadence-rust/actions/runs/47211727566
- Deviations/gaps: rebalance iterates clusters sorted (Go map order is random; documented in workflow.rs). ES analyzer has no Pinot read mode (no Rust Pinot client; activities fail per domain). Domain ID comes from frontend DescribeDomain (Go uses the domain cache). ES store choice: advanced store's ES, else es-visibility for os/pinot, else os-visibility. No scheduler replay test and no failover v1 replay test yet. workspace-format CI step fails pre-existing (not this crate).

## Session 6 (2026-12-04, Opus 5.5 sub-agent on branch worker-archiver)
- DONE: workspace `cargo fmt --all` commit a3dbbc5c3 (scanner/ excluded); CI run 47213790290 fmt job = success.
- DONE (CI green run 47217039653 https://github.com/auenkr/cadence-rust/actions/runs/47217039653): async workflow consumption — asyncworkflow/queue.rs (Go queue provider + kafka queue config/decoder, consumer group `<topic>-asyncwf-consumer`, DLQ `<topic>-dlq`), asyncworkflow/consumer.rs (Go queue/consumer: 100 loops, ThrottleRetry, AlreadyStarted=success, metrics scope AsyncWorkflowConsumer), asyncworkflow.rs ConsumerManager (60s refresh, dynconfig worker.enableAsyncWorkflowConsumption, gauge async_workflow_consumer_count) wired in service.rs (module Run when enabled).
- NOT DONE (left for next worker): diagnostics workflows (go/service/worker/diagnostics workflow.go, parent_workflow.go, activities.go, module.go, analytics emitter; only constants + invariants ported; startup_plan diagnostics=NotPorted); indexer metrics parity audit; ES analyzer domain lookup via domain cache instead of frontend; replay tests for scheduler workflow and failover V1 workflows.
- go/service/worker packages: all have Rust modules (archiver, asyncworkflow, batcher, diagnostics[partial], domaindeprecation, esanalyzer, failovermanager, indexer, parentclosepolicy, replicator, scanner[other worker], scheduler, workercommon). Partial: diagnostics.

## Session 7 (2026-12-04): diagnostics port
- Added `rust/crates/cadence-worker/src/diagnostics/workflow.rs`, a line-by-line port of Go diagnostics:
  - DiagnosticsWorkflow and DiagnosticsStarterWorkflow (query, child workflow, usage emit)
  - identifyIssues / rootCauseIssues / emitUsageLogs activities
  - timeout/failure/retry/timeoutrisk/antipatterns Check+RootCause with Go JSON metadata shapes
  - metrics diagnostics_workflow_count/_success/_execution_latency(_ns)
  - Kafka usage emitter
- service.rs: diagnostics module is now Run (SYSTEM_DOMAIN, diagnostics-wf-tasklist). Kafka is only used when advanced visibility is on, same as Go messagingClient.
- CI run 47220443791 (head ecdac386d): clippy 0, tests 0 (5 new unit tests pass), conclusion success.
  - workspace-format lane exit 1 (non-blocking): rustfmt diffs in asyncworkflow/*, diagnostics/workflow.rs, scanner/*, service.rs. Needs a CI-side `cargo fmt` fix commit.
- LEFT:
  - diagnostics SDK replay tests in sdk/tests.rs
  - task 2: indexer metrics parity
  - task 3: ES analyzer domain lookup via domain cache/persistence
  - task 4: scheduler and failover V1 replay tests
  - rustfmt fixes

## Session 8 (2026-12-04, Opus 5.5 sub-agent)
- Replay tests (sdk/tests.rs): failover V1 (Version marker + CadenceChangeVersion upsert + getDomains activity; same-cluster params fail; "state" query = initialized), rebalance V1 schedules getRebalanceDomains, scheduler (first task upserts SAs + starts timer, describe query; invalid cron fails), diagnostics (identifyIssues -> rootCauseIssues; starter starts child + report query).
- Indexer metrics parity (Go indexer.go/esProcessor.go): IndexProcessor scope (corrupted_data on decode/unknown type/unregistered field/attr decode error; process_msg_latency timer + _ns histogram per message), ESProcessor scope (requests, errors, retries, corrupted_data on non-delete 404, add->ack/nack latency timer+histogram). IndexerConfig.metrics wired from service.rs. Deviation: es_processor_requests is counted in the after callback (same count, Go counts in Before).
- ES analyzer: domain ID from persisted domain store get_domain (Go domainCache); falls back to frontend DescribeDomain only if the store fails to open.
- rustfmt: all non-scanner diffs applied (commit 733634091). workspace-format still exit 1 only for scanner/* (excluded from this task).
- CI green (clippy+test+fmt job, package=cadence-worker), head 733634091: https://github.com/auenkr/cadence-rust/actions/runs/47226703782
- LEFT: scanner/ rustfmt; mixed-cluster archival/scheduler gate; ES analyzer Pinot mode.
