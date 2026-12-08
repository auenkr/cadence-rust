# Worker parity audit (2026-12-05, branch worker-parity-audit)

Status: PARTIAL. Batcher audited line by line; other packages audited at the name/config-key level only.

## Cross-cutting results
- Dynamic config: every key Rust reads exists in Go with the same default (scripted compare against go/common/dynamicconfig/dynamicproperties/constants.go). `system.writeVisibilityStoreName` Rust default "db" vs Go "es" is behaviourally equal (only "off" matters).
- Workflow, activity, signal, query and task-list name literals: all Go literals are present in Rust.
- Go keys not confirmed read in Rust (OPEN): worker.throttledLogRPS (20), worker.persistenceGlobalMaxQPS (0), worker.persistenceMaxQPS (500), history.numParentClosePolicySystemWorkflows (10; verify config.rs key), ESAnalyzer keys (TimeWindow 30d, MaxNumDomains 500, MaxNumWorkflowTypes 100, LimitToTypes, EnableAvgDurationBasedChecks, LimitToDomains, NumWorkflowsToRefresh 100, BufferWaitTime 30m, MinNumWorkflowsForAvg 100, WorkflowDurationWarnThresholds), history.adminOperationToken.

## Batcher (rust/crates/cadence-worker/src/batcher*)
| Item | Verdict |
|---|---|
| names, options (schedule-to-start 5m, start-to-close 20y, retry 10s/1.7/5m, non-retriable), defaults/validation, v1/v2, tune signal, FIFO/child logic, identities | match |
| PageToken JSON for nil []byte (Go `null`) | fixed (batcher.rs, test heartbeat_details_accept_go_nil_page_token) |
| batcher_processor_requests / batcher_processor_errors (operation "batcher") | fixed (activity.rs, test emits_go_batcher_processor_counters) |
| duplicate metrics exporter in start_indexer | fixed (service.rs shares sink) |

## Open (exact plan)
- ESAnalyzer: Go workflow.go + domainWorkflowTypeCount vs Rust workflow.rs; port the missing config keys and stuck/avg-duration checks; Pinot mode missing.
- Remaining packages (archiver, asyncworkflow, diagnostics, domaindeprecation, failovermanager, indexer, parentclosepolicy, replicator, scanner/*, scheduler, service.go): option/retry/timeout/metric comparison not done.
- Existing notes: shardscanner blobstore/history on Cassandra, rebalance cluster order, tasklist scavenger domain tag.

## CI
- rust-ci cadence-worker: https://github.com/auenkr/cadence-rust/actions/runs/47417555744 (clippy, test success; workspace-format.exit=1 not investigated)
- docker-dropin-e2e mysql: https://github.com/auenkr/cadence-rust/actions/runs/47418984020
- docker-dropin-e2e cassandra: https://github.com/auenkr/cadence-rust/actions/runs/47418989461 (Go canary-advanced baseline failed)
- Head SHA: see final message.

## Part 2 (branch worker-parity-audit-2)
Config keys (step 1):
| Key | Verdict |
|---|---|
| history.numParentClosePolicySystemWorkflows (10) | fixed: Rust used a static facade value; now `gates_from_dynamic` reads the dynamic key (service.rs, test parent_close_policy_workflow_count_is_dynamic) |
| history.adminOperationToken | Go stores it in batcher/domaindeprecation Config but never calls it in worker; no behaviour -> match (N/A) |
| worker.throttledLogRPS | Go only rate-limits the throttled logger; Rust logs via eprintln, no throttled logger -> N/A, no observable behaviour |
| worker.persistenceMaxQPS (500) / persistenceGlobalMaxQPS (0) | OPEN: Go wraps worker persistence clients in a rate limiter; Rust persistence.rs has none. Needs a rate-limited persistence wrapper |
| ESAnalyzer* (TimeWindow, MaxNumDomains, MaxNumWorkflowTypes, LimitToTypes, EnableAvgDurationBasedChecks, LimitToDomains, NumWorkflowsToRefresh, BufferWaitTime, MinNumWorkflowsForAvg, DurationWarnThresholds) | Go declares them in esanalyzer.Config but only ESAnalyzerPause, ESAnalyzerWorkflowVersionDomains and ESAnalyzerWorkflowTypeDomains are read (grep of go/service/worker/esanalyzer). There is NO stuck-workflow or avg-duration check in this Go version, so nothing to port -> match |

ESAnalyzer (step 2), Rust esanalyzer/workflow.rs vs Go workflow.go + domainWorkflowTypeCountWorkflow.go:
- workflow ids/types, activity names, options (sched-to-start 1m, start-to-close 5m, retry 10s/1.7/5m/exp 10m), cron `*/10` (timeout 10m) and `*/5` (timeout 5m), startup delay 10s, AlreadyStarted handling, pause check, all-domains-failed errors, ES/Pinot paths: match.
- Pinot mode (type count + versions) present: match.
- Diff noted (not changed): Go ES uses the domain cache, Rust reads the domain table; same ID.

## Not audited line by line (OPEN, next worker)
parentclosepolicy (processor body), replicator, indexer, scheduler, scanner/* (shardscanner, tasklist scavenger domain tag), failovermanager (rebalance cluster order), domaindeprecation, diagnostics, asyncworkflow, archiver, service.go.

## CI (part 2, head 47fcd4b10)
- rust-ci cadence-worker: https://github.com/auenkr/cadence-rust/actions/runs/47432680246 success
- rust-ci full workspace: https://github.com/auenkr/cadence-rust/actions/runs/47433647651 success
- docker-dropin-e2e mysql (worker_impl=rust): https://github.com/auenkr/cadence-rust/actions/runs/47433652761 success
- docker-dropin-e2e cassandra: first run 47433658442 failed in "Build CLI and samples" (Go proxy download stream error, infra); rerun https://github.com/auenkr/cadence-rust/actions/runs/47442773509 success

## Part 3 (branch worker-parity-audit-3)
| Item | Verdict |
|---|---|
| worker.persistenceMaxQPS (500) / persistenceGlobalMaxQPS (0) | fixed: rust/crates/cadence-worker/src/persistence_ratelimit.rs. One process-wide DynamicLimiter (Go quotas.DynamicRateLimiter: 5s ttl, burst ceil(rps) min 1, rps 0 => burst 0) built only if the effective rps > 0 at first open (Go buildRatelimiters); rps = PerMember(global, instance, worker ring member count). Wraps ExecutionManager, HistoryManager, DomainManager(+queue), TaskManager/ConfigStore and history node reads; rejection = ServiceBusy "Persistence Max QPS Reached." Caller-bypass list cannot match (worker contexts carry no caller type). Tests: per_member_matches_go, dynamic_limiter_rejects_after_burst_and_refreshes, gate_returns_go_service_busy |
| parentclosepolicy ProcessorActivity | names, policy enum (0/1/2), childWorkflowOnly, Terminate/Cancel request fields, identity, benign errors, DomainNotActive -> active cluster batch, remote SignalWithStart (id prefix, shard rand, 400ms timeout, AllowDuplicate, infinite exec timeout, 60s task timeout, Input nil, SignalInput JSON), activity options and retry policy: match. DIVERGENCE fixed: parent_close_policy_processor_requests/_errors counters (operation ParentClosePolicyProcessor) were not emitted; now emitted at the Go points (test emits_go_processor_counters) |

### Still NOT audited (OPEN)
replicator, indexer, scheduler, scanner/* (shardscanner, tasklist scavenger domain tag), failovermanager (rebalance cluster order), domaindeprecation, diagnostics, asyncworkflow, archiver, service.go.

### CI (part 3)
- rust-ci cadence-worker green at the final push (see final message for run URLs).

## Part 4 (branch worker-parity-audit-4): replicator, indexer, scheduler
| Package / item | Verdict |
|---|---|
| replicator: constants (fetch 10s, poll 1s jitter 0.2, retry 1s coeff 1, expiry replicationMaxRetry), cursor -1/-1, ring ownership via Lookup(worker, sourceCluster), BadRequest non-retryable, DLQ on failure, DLQ failure => ReplicatorDLQFailures + keep cursor, metrics (DomainReplicationTaskScope: ReplicatorMessages/Failures/Latency+hist, DomainReplicationEnqueueDLQCount tag domain, ReplicatorDLQFailures) (runner.rs:process_batch, domain_replication_processor.rs) | match |
| indexer: consumer app "visibility", consumer name `<topic>-consumer` (dual: secondary defaults from primary name), processor names visibility-processor / migration-visibility-processor, nack on process error, nack+return nil on too-long docID, dup key => ack, corrupted-data counters, ES status routing (200-299/404/409 ack; 408/429/500/503/507 retry; else nack; 409/404-delete ack on bulk error; failures counter), metric names/scope, dynconfig keys+defaults (worker.indexerConcurrency 1000, ESProcessorNumOfWorkers 1, BulkActions 1000, BulkSize 2<<24, FlushInterval 1s, frontend.enableQueryAttributeValidation true, frontend.validSearchAttributes) | match |
| scheduler: workflow/task list "cadence-scheduler", signal/query names, activity name watchWorkflowActivity (Go short func name) and processScheduleFireActivity, local activity options (60s, retry 1s/10s/3 attempts, coeff 2), watcher activity (24h, heartbeat 65s), limits (500/500/10/100000/1000), metric names + tags, client_worker (refresh 1m, redundancy 2 via worker.schedulerWorkerRedundancyFactor, worker.enableScheduler false, membership subscribe/drain, lookup failure keeps worker, coverage/started/stopped/active/refresh-latency metrics) | match |
| scheduler worker start-errors counter (scheduler_worker_start_errors_count_per_domain) | N/A: Rust worker creation is infallible (spawn), nothing to count |
| ES processor `.max(1)` clamp on num workers/concurrency | benign: Go 0 would deadlock; no behaviour difference for valid config |

No code divergences found in these three packages, so no code changes; audit is read-through only (not line-by-line of workflow.rs 1133 lines / cron.rs 799 lines, which have their own unit tests).

### CI (part 4, head cbe436861; memory-only change)
- rust-ci cadence-worker: https://github.com/auenkr/cadence-rust/actions/runs/47464133579 success
- rust-ci full workspace: https://github.com/auenkr/cadence-rust/actions/runs/47464136650 success
- docker-dropin-e2e mysql (worker_impl=rust): https://github.com/auenkr/cadence-rust/actions/runs/47464140227 success
- docker-dropin-e2e cassandra (worker_impl=rust): https://github.com/auenkr/cadence-rust/actions/runs/47464143434 success

## Part 5 (branch worker-parity-audit-5): scanner/*

| Go | Rust | Verdict |
|---|---|---|
| scanner/workflow.go consts, cron, retry/activity options | scanner.rs registrations, daemon_workflows.rs | match |
| history/scavenger.go | history_scavenger.rs | match (metrics, page size, threshold, heartbeat) |
| tasklist/handler.go deleteHandler | tasklist.rs `decide_batch` | FIXED: expired batch completed before cap-Defer |
| tasklist/db.go (domain lookup outside retryForever) | tasklist_scavenger.rs | FIXED: lookup fails fast, no infinite retry |
| executor/runqueue (cap-32 tasks chan, deferred list cap 10000) | tasklist_scavenger.rs queue | FIXED: blocking 32-slot queue prioritised over deferred; live deferred length cap, `executor_dropped` |
| shardscanner scanner_workflow.go / fixer_workflow.go | shardscanner/workflows.rs | match (queries, batches, options, signal chans) |
| shardscanner activities emit-metrics / scan shard | shardscanner/activities.rs | spot-checked match (gauges, CadenceFailures counter) |
| service.rs start_scanner dynconfig keys/defaults | service.rs | match |

OPEN (not line-audited): shardscanner aggregators/types/iterator/hooks, executions invariants, timers, data_corruption; `await_executor` ignores stopC; per-worker 10/10 concurrency limits unverified.

CI runs (head SHA after clippy fix pushed on worker-parity-audit-5):
- rust-ci package=cadence-worker: 47470544566 (clippy fail, fixed), 47471078191 SUCCESS
- rust-ci full workspace: 47471867674
- docker-dropin-e2e rust/mysql: 47471871072
- docker-dropin-e2e rust/cassandra: 47471874109

Final CI results (head 6cb8c6446 + this note):
- rust-ci full workspace 47471867674: SUCCESS
- dropin-e2e rust/cassandra 47471874109: SUCCESS
- dropin-e2e rust/mysql 47471871072: canary-advanced (rust) FAILED (workflow.sanity/visibility/archival.visibility canary cases); e2e + canary green. Rerun 47478338799: SUCCESS (treated as flake; not reproduced)

## Part 6 (branch worker-parity-audit-6) — PARTIAL
| Go | Rust | Verdict |
|---|---|---|
| tasklist/scavenger.go awaitExecutor (select ticker / stopC) | tasklist_scavenger.rs `await_executor` | FIXED: selects on ticker and stop notify; unit test `await_executor_returns_promptly_on_stop_like_go_stopc` |

Per-worker concurrency: Rust spawns TASK_LIST_BATCH_SIZE workers; Go executor worker count NOT yet compared to the 10/10 limits (open).
NOT DONE (open): item 2 shardscanner aggregators/types/iterator/hooks line audit; item 3 executions invariants, timers, data_corruption.
CI: rust-ci package=cadence-worker run 47483559388 on 03d5d3aef: SUCCESS. Full workspace and dropin-e2e (mysql/cassandra) NOT run.

## Part 7 (branch t3/worker-parity-audit-7, Go pin 1a6c60a63)

| Go | Rust | Verdict |
|---|---|---|
| `scanner.Start` SDK worker limits (`scanner.go:160`, `workflow.go:40`) | `service.rs:823` / `spawn_scanner_worker:1112` / `spawn_worker_pool:1063` | match for the task-list scanner. 10 simultaneous activity and 10 simultaneous decision executions per task-list worker, with independent two-poll limits. Existing test `scanner_task_list_starts_twenty_task_slots` covers the pool size. |
| `tasklist.NewScavenger` / `fixedPoolExecutor.Start` (`tasklist/scavenger.go:126`, `executor/executor.go:97`) | `scanner/tasklist_scavenger.rs:179` | match. Each scavenger activity separately starts 32 executor jobs, with a 32-slot queue and 10,000 deferred jobs. This count is independent of the SDK worker execution limits. |
| Task-list workflow/activity envelope (`workflow.go:44–76`, `TaskListScannerWorkflow`) | `scanner.rs:13` / `scanner.rs:53` / `scanner/daemon_workflows.rs:13` | match. ID `cadence-sys-tl-scanner`, workflow `cadence-sys-tl-scanner-workflow`, activity `cadence-sys-tl-scanner-scvg-activity`, task list `cadence-sys-tl-scanner-tasklist-0`, 12h cron, 5d workflow timeout, 5m schedule-to-start and heartbeat timeouts, 20y start-to-close and retry expiry, retry 10s/1.7/5m. |
| Task-list options and executor metrics | `scanner/tasklist_scavenger.rs:78` / `:190` / `:267` / `:331` | match for the executor and runtime configuration. Operation `tasklistscavenger`; started/stopped, deferred/dropped, outstanding and progress gauges. Keys `worker.taskListScannerEnabled=true`, `worker.scannerGetOrphanTasksPageSize=1000`, `worker.scannerBatchSizeForTasklistHandler=1000`, `worker.enableCleaningOrphanTaskInTasklistScavenger=false`, `worker.scannerMaxTasksProcessedPerTasklistJob=256`. |

### Shard scanner aggregators, types, iterator and hooks

Rust paths below are relative to `rust/crates/cadence-worker/src/scanner/` unless specified.

| Go | Rust | Verdict |
|---|---|---|
| `NewShardFixResultAggregator`, `GetStatusSummary`, `GetAggregation`, `GetStatusResult` | `shardscanner/aggregators.rs:18`, `:37`, `:41`, `:45` | match, including the running count initialized from input length. |
| Fix `AddReport`, `adjustAggregation`, `GetReport`, `GetAllFixResults` | `shardscanner/aggregators.rs:52`, `:65`, `:74`, `:85` | match, including status transitions, key-gated aggregation, exact report errors and empty result filtering. |
| `NewShardScanResultAggregator`, `GetStatusSummary`, `GetAggregateReport`, `GetShardSizeQueryResult` | `shardscanner/aggregators.rs:107`, `:131`, `:135`, `:139` | match, including empty corruption map, range validation and 1,000-entry cap. |
| Scan `GetCorruptionKeys`, `GetStatusResult`, shared `getStatusResult`, `shardInBounds` | `shardscanner/aggregators.rs:157`, `:168`, `:289`, `pagination.rs:28` | match. Sparse entries, inclusive bounds, limit defaults and next numeric shard cursor. |
| Scan `AddReport`, `insertReportIntoSizes`, `GetShardDistributionStats`, `GetReport`, `adjustAggregation`, `GetAllScanResults` | `shardscanner/aggregators.rs:175`, `:206`, `:222`, `:244`, `:190`, `:255` | match, including stable tie order, percentile indices, failure handling and omitted zero results. |
| `getShortActivityContext`, `getLongActivityContext` | `shardscanner/workflows.rs:51`, `:67` | match. Both schedule-to-start 1m, retry 1s/1.7 with the SDK default maximum interval, three nonretryable reasons for unclosed scan, serialization and missing hooks. Short start-to-close 5m and retry expiry 10m. Long start-to-close and retry expiry 48h, heartbeat 1m. |
| `GetCorruptedKeys`, `getBatchIndices`, `Shards.Validate/Flatten` | `shardscanner/workflows.rs:327`, `:84`, `executions.rs:148`, `shards.rs` | match for supported shard IDs. Includes at least one page, empty intermediate pages, inclusive summary min/max and exclusive input range. |
| `NewShardScannerContext`, `NewShardFixerContext`, `NewScannerContext`, `NewFixerContext`, `GetScannerContext`, `GetFixerContext` | `../service.rs:957`, `shardscanner/activities.rs:83` | match in workflow-type keyed lookup and scanner/fixer metrics scopes. Rust's kind-specific lookup reports the equivalent missing-context error. |
| `ScanResult.Empty`, `FixResult.Empty` | `shardscanner/types.rs:242`, `:261` | match for persisted report values. Optional keys and zero-valued keys and failure structs are distinguished as in Go. |
| `pagination.NewIterator`, `HasNext`, `Next`, `advance`, `advanceToNonEmptyPage`, `consume`, `terminate` | `shardscanner/iterator.rs:23`, `:35`, `:40`, `:51`, `:85` | match for scan fetchers, which start with nil token. Empty pages are skipped, a present zero-length token continues, and error/end become visible through Next while HasNext is false. |
| `NewScannerHooks`, `NewFixerHooks`; concrete/current/timer iterator and manager hooks; `ParseCollections`; custom config and timer window hooks | `shardscanner/hooks.rs:44`, `:53`, `:152`, `:184`, `:201`, `:226`, `:278`, `:312`; `shardscanner/activities.rs:232`, `:522` | match in configuration and dispatch. Hook presence is enforced by the ScanType dispatch. Current fixer intentionally retains Go's concrete manager and nil custom config. Concrete manager follows collection input order. Go map iteration leaves that order unspecified, while Rust consistently uses key order. |
| `ConcreteExecutionConfig`, `CurrentExecutionConfig`, timers `ScannerConfig` | `shardscanner/hooks.rs:78`, `:110`, `:118`, `:126`, `:130`, `:135`, `:147`; `scanner.rs:67` | match. All six workflow/task-list pairs use the `cadence-sys-` names, 5m cron, 20y timeout, allow duplicate. The registered scan activities are config/scanshard/emit-metrics, fixer uses fixer-config/corruptedkeys/fixshard, all prefixed `cadence-sys-shardscanner-` and suffixed `-activity`. |
| `scannerEmitMetricsActivity`, `scanShard`, `fixShard` metric scopes and names | `shardscanner/activities.rs:113`, `:211`, `:500`, `:609` | match at emission points. Scanner/fixer operations, activityType/workflowType/domain, latency and histogram, failures, shard count and size gauges, scan entity/corruption/failure gauges and invariantType-tagged corruption. |

Configuration defaults checked against the pinned Go dynamic property table. `worker.` prefixes all keys below:

- Concrete: `executionsScannerEnabled=false`, `concreteExecutionFixerEnabled=false`, `concreteExecutionFixerDomainAllow=false`; `executionsScanner{Concurrency=25,PersistencePageSize=1000,BlobstoreFlushThreshold=100,ActivityBatchSize=25}`. `executionsScannerInvariantCollection{History=true,MutableState=true,Stale=false}` and `executionsFixerInvariantCollection{History=true,MutableState=true,Stale=false}`.
- Current: `currentExecutionsScannerEnabled=false`, `currentExecutionFixerEnabled=false`, `currentExecutionFixerDomainAllow=false`; `currentExecutions{Concurrency=25,PersistencePageSize=1000,BlobstoreFlushThreshold=100,ActivityBatchSize=25}`; `currentExecutionsScannerInvariantCollectionHistory=true` and `currentExecutionsInvariantCollectionMutableState=true`.
- Timers: `timersScannerEnabled=false`, `timersFixerEnabled=false`, `timersFixerDomainAllow=false`; `timersScanner{Concurrency=5,PersistencePageSize=1000,BlobstoreFlushThreshold=100,ActivityBatchSize=25,PeriodStart=24,PeriodEnd=3}`.

The storage integration caveat from the first audit still needs a direct Cassandra scan/fix gate with configured blobstore and a real report. The generic drop-in matrix does not establish this by itself.
