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
| `scanner.Start` SDK worker limits (`scanner.go:160`, `workflow.go:40`) | `service.rs:823` / `spawn_scanner_worker:1112` / `spawn_worker_pool:1063` | match for the task-list scanner. 10 simultaneous activity and 10 simultaneous decision executions per task-list worker, with independent two-poll limits. The expanded `scanner_workers_start_twenty_task_slots_each` unit test covers the helper's pool size for all three task lists. |
| `tasklist.NewScavenger` / `fixedPoolExecutor.Start` (`tasklist/scavenger.go:126`, `executor/executor.go:97`) | `scanner/tasklist_scavenger.rs:179` | match. Each scavenger activity separately starts 32 executor jobs, with a 32-slot queue and 10,000 deferred jobs. This count is independent of the SDK worker execution limits. |
| Task-list workflow/activity envelope (`workflow.go:44–76`, `TaskListScannerWorkflow`) | `scanner.rs:13` / `scanner.rs:53` / `scanner/daemon_workflows.rs:13` | match. ID `cadence-sys-tl-scanner`, workflow `cadence-sys-tl-scanner-workflow`, activity `cadence-sys-tl-scanner-scvg-activity`, task list `cadence-sys-tl-scanner-tasklist-0`, 12h cron, 5d workflow timeout, 5m schedule-to-start and heartbeat timeouts, 20y start-to-close and retry expiry, retry 10s/1.7/5m. |
| Task-list options and executor metrics | `scanner/tasklist_scavenger.rs:78` / `:190` / `:267` / `:331` | match for the executor and runtime configuration. Operation `tasklistscavenger`; started/stopped, deferred/dropped, outstanding and progress gauges. Keys `worker.taskListScannerEnabled=true`, `worker.scannerGetOrphanTasksPageSize=1000`, `worker.scannerBatchSizeForTasklistHandler=1000`, `worker.enableCleaningOrphanTaskInTasklistScavenger=false`, `worker.scannerMaxTasksProcessedPerTasklistJob=256`. |

Go's task-list stop joins its executor and run loop. This is now covered by Rust's `tasklist_scavenger.rs:204` and `:587`, which join the run loop and workers on service stop or activity cancellation. The earlier scanner note predates the JoinSet implementation. A separate task-list persistence retry divergence remains in `tasklist_scavenger.rs:358` versus Go `tasklist/db.go:136`: both use the 250ms to 30s unbounded envelope and retry busy-only for DeleteTaskList, but Rust's task-list loop still lacks jitter, separate ServiceBusy throttle, and previous-error preference. The reconciliation retry fix below applies to the execution-scanner and data-corruption retryer, which is separate.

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
| `newDomainCacheWithNegativeCaching`, `GetDomainByID`, `GetDomainName`, `cachedNotFound`, `rememberNotFound` | `../reconciliation/domain_cache.rs:67`, `:73`, `:93`, `:102`; `shardscanner/activities.rs:246`, `:540` | match on a cache per scan or fix activity, sharing typed not-found entries between name and ID lookups for 10s and capping the cache at 1,000 entries. |
| `NewScanner`, `Scan`, `getDomainIDFromEntity`, `NewFixer`, `Fix` | `shardscanner/shard.rs:72`, `:103`, `:123`, `:223`, `:257` | match for supported entities on retaining a typed missing domain as an empty name and failing the shard on other lookup errors. Counts and report payloads exclude the removed per-domain aggregation. Domain, invariant type and result still appear on scan/fix metrics. |
| `pagination.NewIterator`, `HasNext`, `Next`, `advance`, `advanceToNonEmptyPage`, `consume`, `terminate` | `shardscanner/iterator.rs:23`, `:35`, `:40`, `:51`, `:85` | match for scan fetchers, which start with nil token. Empty pages are skipped, a present zero-length token continues, and error/end become visible through Next while HasNext is false. |
| `NewScannerHooks`, `NewFixerHooks`; concrete/current/timer iterator and manager hooks; `ParseCollections`; custom config and timer window hooks | `shardscanner/hooks.rs:44`, `:53`, `:152`, `:184`, `:201`, `:226`, `:278`, `:312`; `shardscanner/activities.rs:232`, `:522` | match in configuration and dispatch. Hook presence is enforced by the ScanType dispatch. Current fixer intentionally retains Go's concrete manager and nil custom config. Concrete manager follows collection input order. Go map iteration leaves that order unspecified, while Rust consistently uses key order. |
| `ConcreteExecutionConfig`, `CurrentExecutionConfig`, timers `ScannerConfig` | `shardscanner/hooks.rs:78`, `:110`, `:118`, `:126`, `:130`, `:135`, `:147`; `scanner.rs:67` | match. All six workflow/task-list pairs use the `cadence-sys-` names, 5m cron, 20y timeout, allow duplicate. The registered scan activities are config/scanshard/emit-metrics, fixer uses fixer-config/corruptedkeys/fixshard, all prefixed `cadence-sys-shardscanner-` and suffixed `-activity`. |
| `scannerEmitMetricsActivity`, `scanShard`, `fixShard` metric scopes and names | `shardscanner/activities.rs:113`, `:211`, `:500`, `:609` | match at emission points. Scanner/fixer operations, activityType/workflowType/domain, latency and histogram, failures, shard count and size gauges, scan entity/corruption/failure gauges and invariantType-tagged corruption. Size gauges are skipped when no shard succeeded, and the empty distribution returns zero stats. |

Configuration defaults checked against the pinned Go dynamic property table. `worker.` prefixes all keys below:

- Concrete: `executionsScannerEnabled=false`, `concreteExecutionFixerEnabled=false`, `concreteExecutionFixerDomainAllow=false`; `executionsScanner{Concurrency=25,PersistencePageSize=1000,BlobstoreFlushThreshold=100,ActivityBatchSize=25}`. `executionsScannerInvariantCollection{History=true,MutableState=true,Stale=false}` and `executionsFixerInvariantCollection{History=true,MutableState=true,Stale=false}`.
- Current: `currentExecutionsScannerEnabled=false`, `currentExecutionFixerEnabled=false`, `currentExecutionFixerDomainAllow=false`; `currentExecutions{Concurrency=25,PersistencePageSize=1000,BlobstoreFlushThreshold=100,ActivityBatchSize=25}`; `currentExecutionsScannerInvariantCollectionHistory=true` and `currentExecutionsInvariantCollectionMutableState=true`.
- Timers: `timersScannerEnabled=false`, `timersFixerEnabled=false`, `timersFixerDomainAllow=false`; `timersScanner{Concurrency=5,PersistencePageSize=1000,BlobstoreFlushThreshold=100,ActivityBatchSize=25,PeriodStart=24,PeriodEnd=3}`.

The current Cassandra backend is wired into the shared history node store, and the Worker maps it into its retryer. The first audit’s storage caveat still needs a direct Cassandra scan/fix gate with configured blobstore and a real report. The generic drop-in matrix does not establish this by itself.

### Execution invariants, timers and data corruption

| Go | Rust | Verdict |
|---|---|---|
| `invariant.NewInvariantManager`, `RunChecks`, `RunFixes`, `nextCheckResultType`, `nextFixResultType` | `../reconciliation/invariant.rs:224`, `:228`, `:247`, `:274`, `:266` | match on result precedence and short-circuit rules, subject to input collection order described above. |
| `checkBeforeFix`, `Open`, `ExecutionOpen`, `getExecution`, `DeleteExecution` | `../reconciliation/invariants.rs:52`, `:29`, `:46`, `:37`, `:73` | match on checked outcomes, open states including Preparing, and ordered concrete/current deletion for matching run IDs. |
| `validateExecution`, `ConcreteExecution.Validate`, `CurrentExecution.Validate`, `Timer.Validate` | `../reconciliation/entity.rs:140`, `:159`, `:184`, `:203` | match on accepting Preparing, rejecting negative shard IDs and missing execution IDs, and requiring branch metadata for concrete records and the target run ID for current records. |
| `validateCheckContext`, `validateFixContext` | `../reconciliation/invariant.rs:211` | missing. Rust invariant signatures do not take a Go-equivalent activity context. Per-request cancellation, deadline propagation and typed cancelled reports remain open. |
| `historyExists`, `inactiveDomainExists`, `openCurrentExecution` Check/Fix/Name | `../reconciliation/invariants.rs:172`, `:235`, `:274` | prior execution scanner audit plus pinned Go state/backoff delta reviewed. Go also forwards DomainName to the persistence request wrappers in several paths. Rust checks the name where it affects the outcome, while execution persistence traits do not carry that name for metrics and routing. |
| `concreteExecutionExists` Check/Fix/Name and `validateCurrentRunID` | `../reconciliation/invariants.rs:339`, `:375`, `:421`, `:472` | match on already-gone and changed-current safeguards, use of CurrentRunID, outcomes and conditional current-row deletion. Context caveat above applies. |
| `mismatchedRecords` Check/Fix/Name | `../reconciliation/invariants.rs:483` | match on comparison only for the matching current run, close status mismatch, domain and persistence failures, and the recheck before deletion. |
| `historyInvalid` Check/Fix/Name | `../reconciliation/invariants.rs:538` | match on 100-event pagination, typed inconsistency, empty history, and comparing the last event ID only for closed states. Context and persistence domain name caveats apply. |
| `staleWorkflowCheck.Check/Fix/Name`, `check`, `CheckAge`, running/zombie/closed age, `firstEvent`, `getBranchToken`, `closeEventTime`, `getLastEvent`, `getDomainInfo`, `checkTimeInSaneRange` | `../reconciliation/stale_workflow.rs:77`, `:105`, `:188`, `:241`, `:309`, `:355`, `:407`, `:466`, `:479`, `:501` | match on retention sampling, 10-day safety margin, running/zombie age, closed completion-event validation and fallback, 5s history read budgets, 250-request cap, and deletion only after confirmed stale concrete state. Divergent malformed-history detail formatting uses Rust debug fields and lossy UTF-8 for invalid branch tokens. Recorded real-history comparison still open. |
| `CreatePersistenceRetryPolicy` and `ThrottleRetry.Do` | `../reconciliation/fetcher.rs:47` / `:59` | fixed. Shared exponential retry policy uses 50ms/2/10s/30s with Go's 80–100% delay range and remaining-window cap. ServiceBusy adds the independent 1s/2/10s throttle policy. Terminal failure prefers the previous transient error when present. Regression tests exercise a busy read followed by missing history and assert the throttle delay and returned error. Cancellation caveat applies. |
| Go timers `Iterator`, `FixerIterator`, `getUserTimers`, `timerInvalid.Check/Fix/Name` | `shardscanner/hooks.rs:312`, `shardscanner/activities.rs:273`, `:580`, `../reconciliation/fetcher.rs`, `../reconciliation/invariants.rs:619`, `:658`, `:685` | match on time window, user-timer filtering, persisted TaskID, classification of missing/final executions, and timestamp-plus-TaskID completion. This pin has the TaskID fix, superseding the zero TaskID described in the earlier execution-scanner note. Real Cassandra scan-to-fix execution is open. |
| `CheckDataCorruptionWorkflow`, `ExecutionFixerActivity`, `getDefaultDAO`, `EmitResultMetricsActivity`, worker startup | `data_corruption.rs:63`, `:152`, `:164`, `:198`; `../service.rs:885` | match on names, signal drain, five-minute idle timer, >1,000 continue-as-new, checkpoint index, and fixing open-current then history. Fixed startup concurrency to use 10/10 execution slots, two in-flight polls per task type. Activity timeouts are 1m schedule-to-start, 1m per execution start-to-close, 1m heartbeat, and retry 10s/1.7/5m/20y. Metrics activity is 1m schedule-to-start and start-to-close, no retry. It emits count/failure/success/skips on `CheckDataCorruptionWorkflow` with `invariantType`. Names are the `check-data-corruption-workflow` type, `-tl` task list, `-signal` signal and fully qualified scanner `ExecutionFixerActivity` / `EmitResultMetricsActivity`. No independent dynconfig. |
| `Scanner.Start` history scanner SDK size and short/long shard activity maximum retry | `../service.rs` history arm of `start_scanner`; `executions.rs:20`, `:26` | fixed history scanner to use the same 10/10 worker pool; corrected shard option constants from 300s to the pinned SDK's effective 100s maximum. Workflow decisions were already using the correct SDK default. |

### Remaining Worker modules

The detailed 2026-12-07 audits use an older Go pin. I checked the pin delta for these modules and verified the entries below against the current source. These entries describe the specific checks completed in this pass.

| Go | Rust | Verdict |
|---|---|---|
| `failovermanager.GetDomainsActivity`, `getGetDomainsActivityOptions`, `getFailoverActivityOptions` | `failovermanager/workflow.rs:214`, `:237`, `:725` | match for activity options. Collection 10s/60s, 2s/2/60s/10m retry and five excluded errors. Legacy apply 10s/10s, no retry. |
| Legacy `FailoverWorkflow`, `failoverDomainsByBatch`, `validateParams`, `getOperator`, `cleanupChannel` | `failovermanager/workflow.rs:307`, `:466`, `:260`, `:274`, `:453` | match on validation, query/state, pause/resume, version-gated attrs, batch delays and drill reversal. One payload difference remains: if collection returns nil, Go's empty legacy apply batch encodes `Domains:null` while Rust encodes `Domains:[]`. Both activity implementations treat them as empty. |
| Legacy `validateGetDomainsActivityParams`, `validateTargetAndSourceCluster`, `shouldFailover`, `isDomainFailoverManagedByCadence`, `getClient`, `getRemoteClient`, `getCurrentClusterName`, `getAllDomains` | `failovermanager/workflow.rs:246`, `:600`, `:618`, `:629`, `:689`, `:725` | match on validation, source and active-active filters, managed flag, target domain filtering, 200-entry pages and heartbeat count. Client transport and worker lifecycle differ as noted below. |
| Legacy `FailoverActivity`, `buildActiveClusters`, `validateTaskListPollerInfo`, `getPreferredClusterName`, `shouldAllowRebalance`, `isPreferredClusterInClusterListForDomain` | `failovermanager/workflow.rs:657`, `:666`, `:752`, `:772`, `:828` | match on the update fields, optional graceful timeout, remote poller coverage for both task types, preferred-cluster checks and per-domain failures. |
| Legacy `RebalanceWorkflow`, `getDomainsByCluster`, `GetDomainsForRebalanceActivity` | `failovermanager/workflow.rs:531`, `:576`, `:883` | match on grouping and domain order within each cluster. Go permits any cluster traversal order. Rust replays the recorded cluster from activity input and uses sorted order on fresh decisions. See prior Go history and live handoff evidence in `worker-rebalance-two-cluster-audit-20261207.md`. |
| V2 `FailoverWorkflowV2`, `validateFailoverV2Params`, `executeGetDomainsForFailoverV2`, `GetDomainsForFailoverV2Activity`, `failoverPreferencesForDomain` | `failovermanager/v2.rs:254`, `:413`; `failovermanager/failover_v2.rs:42`, `:82` | match on default batch size 20 and 30s interval, collection activity options, destination validation before listing, source and attribute filters, forwarding the skip flag, and returning the pre-failover snapshots. Go leaves map-derived attribute order unspecified. Rust sorts by scope/name. |
| V2 `RebalanceWorkflowV2`, `GetDomainsForRebalanceV2Activity`, `rebalancePreferencesForDomain`, `getClusterAttributePreferences`, `clusterAttributeUpdatesNeeded` | `failovermanager/v2.rs:316`, `:452`; `failovermanager/rebalance_v2.rs:88`, `:31`, `:67` | match on accepting absent parameters, the same batch defaults and collection options, per-domain preferred-attribute planning, aggregate status queries, and always bypassing the destination check in the apply activity. |
| V2 `processInBatches`, `newPauseHandler`, `failuresFromBatch`, `successDomainNames`, `failedDomainNames` | `failovermanager/v2.rs:172`, `:140`, `:225`; `failovermanager/shared.rs:203`, `:217`, `:222` | match on exact chunk sizing, pause/resume, waiting between batches, and aggregating each batch-wide failure for every domain in the chunk. The SDK timeout-details gap also applies here. |
| V2 `executeFailoverBatch`, `getFailoverV2ActivityOptions`, `failoverDomains` | `failovermanager/v2.rs:154`, `:171`, `:500` | match on the new pin's 10s schedule-to-start, 60–600s start-to-close at 10s/domain, 60s heartbeat, 2s/2/60s/2x start-to-close retry, and cursor plus failed-domain checkpoint. Rust checks cancellation using activity state and a heartbeat probe on RPC error. Go has propagated activity deadlines. |
| Failover `New`, `Start`, `Stop` / service `startFailoverManager` | `failovermanager.rs:10`, `service.rs:325` | match for four registered workflows, six registered activities, system domain, `cadence-sys-failoverManager-tasklist`, and `system.enableFailoverManager=true`. Divergent SDK runtime: Rust starts one loop per task type, Go uses 1,000 execution slots and two pollers per task type. Go passes OpenTracing and SDK metrics scope. `history.adminOperationToken` remains unused by the Go worker. |
| `domaindeprecation.DomainDeprecationWorkflow` and four activities | `domaindeprecation/workflow.rs:189`; `domaindeprecation/activity.rs:95`, `:133`, `:154`, `:163` | match on names, `domain-deprecation-tasklist`, retry/timeouts (5m schedule and start, 30s heartbeat, 10s/1.7/5m/24h with three non-retryable reasons), batch child defaults, and three-minute visibility settle timer. No direct enable gate or module-specific counters. Both launch up to ten polls per task type at idle, while Go also allows up to 1,000 concurrent task executions per type. Full activity context, remote failure and SDK metric coverage are still open per `worker-domain-deprecation-audit-20261207.md`. |
| Diagnostics `DiagnosticsWorkflow`, `DiagnosticsStarterWorkflow`, `identifyIssues`, `rootCauseIssues`, `emitUsageLogs`; pinned `workflowFailure` and `executionTimeoutType` delta | `diagnostics/workflow.rs:1568`, `:1652`, `:1165`, `:1220`, `:1287`, `:881`, `:602` | match on registrations and query, timeouts 10s schedule-to-close / 5s schedule-to-start / 5s start-to-close, no retry, Continue-As-New failure versus execution-timeout classification. Workflow scope emits start, success and latency/histogram, plus history and usage client metrics. Unconditional module, optional Kafka usage analytics. Rust polls and processes inline with ten loops per task type while Go can dispatch up to 1,000 tasks behind ten pollers. Detailed invariant and runtime boundaries are in `worker-diagnostics-parity-20261207.md`. |
| Async workflow `ConsumerManager.Start/Stop/run/refreshConsumers/stopConsumers/getQueue` and default queue consumer | `asyncworkflow.rs:69`, `:98`, `:149`, `:235`; `asyncworkflow/consumer.rs` | live `worker.enableAsyncWorkflowConsumption=true`, 1m discovery refresh, Kafka queue sharing and default 100 processors, 3s frontend attempt timeout and 5s shutdown. Operation `AsyncWorkflowConsumer` with consumer count, process latency, success, corrupt message and frontend failure. There is no registered system workflow/activity pair for this queue manager. Persistence scan versus cache, TLS/SASL, forwarded metadata, and broader fault behavior remain runtime gaps from `worker-asyncworkflow-parity-20261207.md`. No pin delta in these Go paths. |
| Async default consumer `processMessage`, `processRequest`, `getYARPCOptions`, `callFrontendWithRetries` | `asyncworkflow/consumer.rs:357`, `:403`, `:238`, `:184` | match on 200ms/2/5s/15s frontend retry, separate 1s/2/10s unbounded busy throttle, and ack for success/already-started versus nack for corrupt or terminal failure. Divergent header representations and messaging metrics are detailed in the prior async audit. |
| Archiver `NewClientWorker/Start/Stop`, `archivalWorkflowHelper`, `Pump`, `handleHistoryRequest`, `handleVisibilityRequest`, upload/delete/visibility activities | `archiver/client_worker.rs:124`; `archiver/workflow.rs:79`, `:200`, `:360`, `:423`; `archiver/activities.rs:131`, `:253`, `:319` | names and workflow/activity options match. `archivalWorkflow` on `cadence-archival-tl` with `cadence-archival-signal`; uploadHistoryActivity, deleteHistoryActivity, archiveVisibilityActivity. Remote schedule and start 1m, local delete schedule-to-close 1m, retry 1s/2/5m expiry and SDK default cap. Archiver workflow/pump/activity metrics present, with SDK/persistence tag differences in the existing archiver audit. Keys `worker.ArchiverConcurrency=50`, `worker.ArchivalsPerIteration=1000`, `worker.TimeLimitPerArchivalIteration=15d`, `worker.AllowArchivingIncompleteHistory=false`. Prior cloud and checksum gates are separate from this generic drop-in run. |
| `service.Start/Stop` and pinned `startReplicator` addition | `service.rs:114`, `:553`, `:579`, `:1153`, `:1180`; `replicator/runner.rs:143`, `:300` | match on module order and semaphore metadata application wired into replication. SQL outbound domain queue housekeeping is wired before modules. Divergent shared SDK domain verification, Go resource/client startup and tracing, and throttled logging (`worker.throttledLogRPS=20` absent). Rust uses cancellation broadcasts and joins its module tasks. Full resource failure/restart lifecycle and Cassandra housekeeping need dedicated tests. Go starts Cassandra purge, whereas the Rust worker restricts purge to SQL pending the Cassandra allocation race documented in `worker-domain-replication-queue-parity-20261207.md`. |

The pinned registrations are in `failovermanager.rs:10`, `domaindeprecation.rs:8`, and `diagnostics.rs:4`. Deprecation runs `domain-deprecation-workflow` with `checkActivePollers`, `disableArchival`, `deprecateDomain`, and `checkOpenWorkflows`. Diagnostics runs `diagnostics-workflow` and `diagnostics-starter-workflow` on `diagnostics-wf-tasklist` with `identifyIssues`, `rootCauseIssues`, and `emitUsageLogs`. The client-side archiver methods in Go `archiver/client.go` have Rust counterparts in History's `wiring/assembly/archiver_client.rs:153`, `:188`, `:213`, and `:238`. Their inline producer lifecycle is covered by History integration work.

Earlier builds passed a [deprecation mixed gate on an empty domain](https://github.com/auenkr/cadence-rust/actions/runs/47781517608), [diagnostics against the Go core](https://github.com/auenkr/cadence-rust/actions/runs/47804755186), and [S3/GCS multipart recovery with source deletion](https://github.com/auenkr/cadence-rust/actions/runs/47804754903). Those are targeted results from the earlier pin. The Part 7 Docker dispatches do not rerun those focused fixtures.

### Open parity work at the end of Part 7

- Port the separate task-list persistence retry semantics, including error precedence, and reconcile context deadlines, cancellation reports, domain metric tags and malformed-history error text. Run real Cassandra scanner scan/fix workflows with the configured blobstore, including corruption and interrupted recovery.
- Check shared worker runtime parity for startup domain verification, independent execution and poll limits, sticky replay, deadlines, tracing and metrics. Close failover JSON edge cases and compare V2 in-flight restart, activity heartbeat recovery and live destination rejection against Go. The legacy cluster-order handoff has its own prior gate.
- Close remaining module-specific gaps in the linked audits, including deprecation activity context and failure recovery, diagnostics replay metrics, authenticated Kafka and forwarded metadata/error recovery, and archiver per-read persistence retry, deadline propagation and metric tags. Review the Cassandra outbound queue allocation/purge race before turning purge on for Cassandra.

### Part 7 Actions validation

All five runs tested code head `b1794c41d0956d1dc572001fdd87e4b5c8c9f534`. Later commits on this branch only update this audit. Dispatch with `scripts/ci/gh-run.sh dispatch rust-ci.yml t3/worker-parity-audit-7 clean_target=true`, adding `package=cadence-worker` for the focused run. For split drop-ins use `docker-dropin-e2e.yml` with `worker_impl=rust` and `db=mysql` or `db=cassandra`. Add `worker_only=true` to the MySQL inputs for the lane that keeps Go Frontend, Matching and History. The standard split lane runs Rust Frontend, Matching and Worker against Go History.

| Gate | Run |
|---|---|
| Worker package `package=cadence-worker clean_target=true` | Success. Format, Clippy, 361 package tests, and the SQL queue housekeeping test passed. [48020017133](https://github.com/auenkr/cadence-rust/actions/runs/48020017133) |
| Workspace `clean_target=true` | Success. Format and Clippy passed, then 4,022 tests passed and 36 were ignored. The separate SQL queue housekeeping test passed. Artifact target `/home/runner/work/_temp/cargo-target-final`. [48020174455](https://github.com/auenkr/cadence-rust/actions/runs/48020174455) |
| MySQL Rust Worker drop-in and canaries | Success. SDK samples, restart, and both Go/Rust canary suites passed. Advanced Go tolerated three archived-list timeouts and the three related sanity failures. Advanced Rust completed all 23 archival visibility workflows. [48020174974](https://github.com/auenkr/cadence-rust/actions/runs/48020174974) |
| Cassandra Rust Worker drop-in and canaries | Overall failure. SDK samples, restart, both basic canaries and the Rust advanced canary passed. The all-Go advanced canary exceeded the archived-list timeout tolerance with six archival visibility failures and six related sanity failures. The Rust advanced gate tolerated two of each. Ordinary visibility completed all 23 in both advanced arms. [48020174380](https://github.com/auenkr/cadence-rust/actions/runs/48020174380) |
| MySQL Rust Worker only, Go core kept fixed (`worker_only=true`) | Success. Both arms completed SDK workflows before, during and after the Worker SIGKILL outage. Both task-list scanners kept the same run ID and resumed at attempt 1. Rust built and both launched executables matched SHA256 `367757af126c3c5369b448e4f93b2ffc1ea945fa71260daa774780a7c0a17b3a`. [48020376688](https://github.com/auenkr/cadence-rust/actions/runs/48020376688) |

The basic and advanced Rust canary manifests and the split drop-in image manifests agree across MySQL and Cassandra. The Worker SHA256 is `ed6d4dff94e64b4ac537743d79b3984eba152c611bdc320daab3ae604fb99c37`, the server SHA256 is `594b992bb14c13a9000ec720e17c32500b89aae9343593bc2ad4f35dee1424bb`, and the History SHA256 is `a91667c612a296b7e2b5194740a84e6df5595a099a6b1d7e7e610f9b4403befb`. Worker-only uses the workflow's separate thin-LTO build.

## Part 8 progress against Go `1a6c60a635692bcf024483204b2e339f09aef7be`

| Item | Pinned Go comparison and regression coverage |
|---|---|
| Failover manager | V1/V2 parameter scalars decode explicit JSON null as Go zero values. Rebalance domain-data preferences keep valid siblings when an element or scalar is null. Tests cover null input reaching V2 validation and mixed preference records. The live V2 comparison verifies workflow recovery between batches. Case-insensitive field matching and recovery during an activity attempt remain open. |
| Domain deprecation | `CheckActivePollersActivity` distinguishes client resolution and task-list RPC failures. Both retain generic retryable failures and their respective Go prefixes. Frontend RPC errors retain the error message for Go's `%v` formatting. The unavailable cluster's client-map diagnostic remains Rust-specific. Activity context and mixed recovery remain open. |
| Diagnostics | Diagnostics workflow inputs use Go zero values for omitted and explicit null fields, with a starter input regression test. The Go workflow emits metrics directly through its injected metrics client. Its counter is not suppressed by the SDK replay logger. Sticky execution and timing parity remain open. |
| Archiver and Kafka | The Worker derives the activity budget from the earlier of scheduled-attempt plus schedule-to-close and started plus start-to-close. Filestore, S3, and GCS now retry failed history iterator reads within that budget using Go's persistence retry window and retaining the blob cursor. Worker Kafka combines the configured CA files, uses client credentials only with a certificate and key, and rejects SASL without an explicit Go algorithm. Pinned Go's Worker domain replicator uses remote Admin RPCs, while the indexer uses Kafka. Live mTLS and SASL/PLAIN indexer checks and a separate async recovery and DLQ gate passed. Authenticated recovery with an interrupted broker or consumer remains open. |
| Task-list scanner persistence retries | Go `scanner/tasklist/db.go` retries all ordinary operations while the scavenger is alive and retries deletion only on service-busy. The Rust scanner applies the separate jittered retry and busy throttle policies and preserves the preceding attempt's error when Go `ThrottleRetry.Do` would return it. Orphan deferral recognizes the persistence QPS error instead of every backend busy failure. Tests cover stop after a retry has begun and initial terminal deletion. Rust's synchronous persistence API still cannot receive Go's canceled context on an in-progress call. |
| Shared SDK | Failover, deprecation and diagnostics use the pinned Go SDK's 1,000 execution slots per task type behind independent poll limits of 2, 10 and 10. Activity reports are suppressed after the computed deadline. Deprecation RPCs and diagnostics history pagination receive the remaining deadline budget. Heartbeats mark cancellation for the server's cancellation flag and the three SDK-classified Cadence errors. Generic activity, local activity and workflow failures use raw Go error bytes, with regression coverage for the deadline formula and raw bytes. Tracing, replay cache and exact SDK metrics, all activity context propagation, and live cancellation/restart verification remain open. |

### Part 8 verification

The Worker package, workspace, and mixed gates use code head `0bf8b1a5af730eb2f0e36ea4b2dadcf43b10c009`. The authenticated Kafka gates use `296c5ef1b5bed2f1a4b887639e84837dac69079a`, which adds only the audit notes. The GitHub-hosted rustfmt patch came from [48034448954](https://github.com/auenkr/cadence-rust/actions/runs/48034448954). The drop-ins enable filestore archival and run the Go and Rust canaries. In the Worker-only runs, all three core services stay on Go.

| Gate | Run |
|---|---|
| Worker package, clean target | Success. Workspace format, Clippy, package tests and SQL queue housekeeping passed. [48034604977](https://github.com/auenkr/cadence-rust/actions/runs/48034604977) |
| Workspace, clean target | Success. Format and Clippy passed, followed by 4,032 tests passed and 36 ignored using `/home/runner/work/_temp/cargo-target-final`. The SQL queue, PostgreSQL wakeup, and live Matching metrics gates passed. [48034604739](https://github.com/auenkr/cadence-rust/actions/runs/48034604739) |
| MySQL split drop-in, archival and canaries | Success on attempt 2. First attempt passed the SDK drop-in, both Go canaries and the Rust basic canary. The Rust advanced canary passed all 23 history and 23 visibility archival executions. One search-attribute query returned zero instead of one row, causing that workflow and its sanity parent to fail. The failed Rust job passed on rerun. The image Worker SHA256 was `af727b327e38814cac6b2036357b5a67b0ec38f245e284e0eef08ddaecd57f56`. [48034604830](https://github.com/auenkr/cadence-rust/actions/runs/48034604830) |
| Cassandra split drop-in, archival and canaries | Success. SDK samples, restart and all four Go/Rust canaries passed. The split image and both Rust canaries recorded Worker SHA256 `af727b327e38814cac6b2036357b5a67b0ec38f245e284e0eef08ddaecd57f56`. [48034604856](https://github.com/auenkr/cadence-rust/actions/runs/48034604856) |
| MySQL Worker-only SIGKILL recovery | Success. Both arms completed SDK samples before, during and after the outage, and the scanner resumed on the same run. The built and launched Worker SHA256 was `7fd761580fce4e196be7c83ecd1f1f95582cfdd9e9be983cca77b6f91f766e9f`. [48034604655](https://github.com/auenkr/cadence-rust/actions/runs/48034604655) |
| MySQL Worker-only domain deprecation | Success. Both arms passed six checks against the Go core, including deprecating an empty domain and reading back both archival settings. The built and launched Worker SHA256 is `2df3f75929d9066fd5826efbcc062010490342805923ba2e1565775d275612d6`. [48034791359](https://github.com/auenkr/cadence-rust/actions/runs/48034791359) |
| MySQL Worker-only diagnostics, first attempt | The Go arm passed. The Rust arm exited during system-domain registration with a MySQL domain metadata version conflict, before the diagnostics workflow started. The image Worker SHA256 was `7fd761580fce4e196be7c83ecd1f1f95582cfdd9e9be983cca77b6f91f766e9f`. [48034810253](https://github.com/auenkr/cadence-rust/actions/runs/48034810253) |
| All-Rust indexer visibility with Kafka mTLS | Success. All 488 gate checks passed. Built and launched Worker SHA256 `7ba37f9f1bb900acd6bd275733810cc20309e349acc41d3c6dba15a604e37cb8`. [48035496013](https://github.com/auenkr/cadence-rust/actions/runs/48035496013) |
| All-Rust indexer visibility with Kafka SASL/PLAIN | Success. All 488 gate checks passed. Built and launched Worker SHA256 `383dc9d365cf5f36443bf1ecae3fca502d1a18d00dbb8464978ff1a63cc48147`. [48035507956](https://github.com/auenkr/cadence-rust/actions/runs/48035507956) |
| Cassandra Worker-only scanner fixture, first attempt | Failed at `99cb0ea2f52adeb2497dc2f2bf9e7597c89cb392`. Both arms hit the Go Frontend domain cache before the new fixture domain propagated, before either Worker ran. The build SHA256 was `3396d52e6735c02a1f974fe4a9a6b5ec3d409be367bfe58b1ab47bea9682531e`. [48040047893](https://github.com/auenkr/cadence-rust/actions/runs/48040047893) |
| Cassandra Worker-only scanner fixture, cache refresh and startup wait | Success at `2207689e7cc83c268015ee1d5ed7c62f81bd91c3`. Go passed 12 checks and Rust passed 14 against Go Frontend, Matching and History. Both detected corruption, completed the fixer queued during the outage and removed the concrete row. The built Worker and both launched executables matched SHA256 `a5eded17699584f8753a11fbf68b16186384e11dce342837fab068e7880e6325`. [48041664903](https://github.com/auenkr/cadence-rust/actions/runs/48041664903) |

The Cassandra split workflow skips the SQL task-list scavenger check. It does not start the concrete or current execution scanner/fixer pairs with corrupted records. The new opt-in `history-mixed-gate.yml worker_cassandra_scanner=true` fixture uses the pinned Go Cassandra schema and Go core in both arms. It deletes the history of a disposable workflow, verifies the concrete scanner writes a corrupted blob, queues the fixer while the sole Worker is down, then verifies the restarted Worker writes a fixed blob and removes the concrete row. A crash during a running activity remains a separate recovery case. See the pinned `go/service/worker/scanner/README.md` for the scanner/fixer configuration and workflow invocation. The Cassandra queue purge is deliberately disabled.

The domain replicator follows `domain_replication_processor.go::fetchDomainReplicationTasks` with a retained Admin gRPC client and fetch deadline. Apply and DLQ use Go's jittered retry policy and previous-error precedence. The apply path uses a separate throttle policy for service-busy errors and observes shutdown while waiting to retry. DLQ retries use a background wait like Go. The Rust DLQ persistence API exposes string errors, so typed service-busy throttling there remains open. A unit test covers a retryable apply error followed by a terminal error. The two-cluster failback fixture now covers a successful live fetch and apply. Apply/DLQ fault injection remains open. The authenticated Kafka visibility gates exercise the indexer's broker transport.

Validation for the replicator change uses Rust source head `8ee11aa0fe4014a9ded61393dacc1cce80b30af5`. The later scanner fixture wait only changes the Python harness.

| Gate | Run |
|---|---|
| Clean Worker package | Success. Format, Clippy, 371 tests including the replicator regression, and separate SQL queue housekeeping passed. Four tests were ignored. [48040441474](https://github.com/auenkr/cadence-rust/actions/runs/48040441474) |
| Clean workspace | Success. Format and Clippy passed before 4,033 tests passed and 36 were ignored in `/home/runner/work/_temp/cargo-target-final`. SQL queue housekeeping, PostgreSQL wakeup and live Matching metrics also passed. [48040448115](https://github.com/auenkr/cadence-rust/actions/runs/48040448115) |
| MySQL split drop-in, archival and canaries | Success on attempt 1. SDK samples, restart, and all four Go/Rust canaries passed. [48040645268](https://github.com/auenkr/cadence-rust/actions/runs/48040645268) |
| Cassandra split drop-in, archival and canaries | Success on attempt 1. SDK samples, restart, and all four Go/Rust canaries passed. [48040651805](https://github.com/auenkr/cadence-rust/actions/runs/48040651805) |

The split images and both Rust canaries on each database record Worker SHA256 `fe0ff75854274e6d61d029dd3b58da7cb78dab02664161bed4739b1d50e8341c`, server SHA256 `1bd8e2d5df0ec0e2fdd9ca9403c8d3ec58fb91b726582fa023178407ecdbbd4b`, and History SHA256 `bf93ebc022aa2903269dbf3aa5f0527a3287ebd9fe56b137d9a17cb74f155254`. All four advanced arms completed 23 history archival and 23 search-attribute workflows. The existing gate tolerated archived-visibility timeouts and matching sanity failures. MySQL saw one of each on Go and two of each on Rust. Cassandra saw two of each in both arms.

Additional focused gates at `245c8d36a174c91847cb28eb7e613a7132d6a05a` use the same Rust sources.

To reproduce the V2 comparison, dispatch `rust-ci.yml` with `worker_two_cluster_rebalance=true`. For the diagnostics report comparison, dispatch `docker-dropin-e2e.yml` with `worker_impl=rust db=mysql worker_only=true worker_diagnostics=true`. Both keep Go Frontend, Matching, and History.

| Gate | Result |
|---|---|
| MySQL Worker-only two-cluster legacy handoff | Success. Go passed 42 checks and Rust passed 43. Both resumed the original SDK run on the destination and produced the same outcome. Built and launched Worker SHA256 `04412df149034f17b186dc0ea695e077503cdc06f8a0d254976e75064e4df1cc`. [48043472817](https://github.com/auenkr/cadence-rust/actions/runs/48043472817) |
| MySQL Worker-only remote Admin fetch and apply | Success at `c8242b1eecacdd5805290a761e014d8b24e3f64b`. Go passed 44 checks and Rust passed 45. The destination Go Frontend published a new failback task after the handoff. The replacement Worker advanced its own cluster to failover version 11. Built and launched Worker SHA256 `04412df149034f17b186dc0ea695e077503cdc06f8a0d254976e75064e4df1cc`. [48046498539](https://github.com/auenkr/cadence-rust/actions/runs/48046498539) |
| MySQL Worker-only live failover V2 destination rejection | Success at `788e45f60323bbeb9d6d37aa07003de294329651`. Go passed 47 checks and Rust passed 48. Both rejected V2 from the source with the pinned reason, scheduled only the collection activity, and preserved the domain state. Built and launched Worker SHA256 `04412df149034f17b186dc0ea695e077503cdc06f8a0d254976e75064e4df1cc`. [48048564966](https://github.com/auenkr/cadence-rust/actions/runs/48048564966) |
| MySQL Worker-only failover V2 in-flight restart, first attempt | At `02d3e2905f1d54de0107769f0350aa043925fc5c`, both arms captured the Go history between batches, killed the original Worker and completed the same run after replacement. Both recorded the first domain as failed because the fixture started V2 within the Go Frontend's one-second domain update cooldown. Built and launched Worker SHA256 `04412df149034f17b186dc0ea695e077503cdc06f8a0d254976e75064e4df1cc`. [48050907644](https://github.com/auenkr/cadence-rust/actions/runs/48050907644) |
| MySQL Worker-only failover V2 in-flight restart, cooldown wait | Success at `d7d3a8dc5447df6868e1a8a6408eaa56d60e65a7`. The Go arm passed 58 checks and the Rust arm passed 59. Both replacements resumed the original Go run, recorded both domains in the persisted V2 success result, and confirmed convergence on both clusters. The built and launched Worker SHA256 matched `04412df149034f17b186dc0ea695e077503cdc06f8a0d254976e75064e4df1cc`. [48054125651](https://github.com/auenkr/cadence-rust/actions/runs/48054125651) |
| PostgreSQL Worker-only Kafka async recovery and DLQ | Success. Both arms passed 12 checks on the same Go core topology. Worker SHA256 `6a0386b7c1c8bc458a88b7be0d696e9e6be998fff8b35cc831edbf2b6c8473c1`. [48043478198](https://github.com/auenkr/cadence-rust/actions/runs/48043478198) |
| MySQL Worker-only S3 multipart redelivery | Success. All 11 checks passed, including resume from the Go Worker's persisted upload checkpoint and deletion of the source history. Built Worker SHA256 `887f1a8d6c79b93f0b9c0ad58cbae951154569c693aa118af9e45c6865fd6418`. [48043484801](https://github.com/auenkr/cadence-rust/actions/runs/48043484801) |
| MySQL Worker-only GCS multipart redelivery | Success at `02ede98336975d632d560e189bc768179de6a0b0`. All 11 checks passed, including resume from the persisted checkpoint and source history deletion. Built Worker SHA256 `fb4ea52495578a3eb789bd583ba4c464faf1f3c9dce7ba75276754bdf45e6935`. [48046090885](https://github.com/auenkr/cadence-rust/actions/runs/48046090885) |
| MySQL Worker-only diagnostics rerun | Success at `d526b927d7c2a2f26b6246ca6628cb4899ffaa1d` after waiting for the Worker startup marker before sample-domain registration. Both arms passed the SDK sample and completed the diagnostics starter. Each closed query matched its persisted completion, and the normalized Go and Rust timeout and root-cause reports matched byte for byte. The image and launched Rust Worker matched SHA256 `7919da06ebbd075c774029732e81baff7719bdd38587463c511f13810e385e48`. [48045178013](https://github.com/auenkr/cadence-rust/actions/runs/48045178013) |

### Remaining Worker parity work after Part 8

- Match Go's case-insensitive failover JSON field lookup and whole-input null behavior. Preserve heartbeat details from timeout events and validate recovery when the Worker dies during an activity attempt. The between-batches handoff exercises workflow replay.
- Exercise deprecation retries and recovery on transient Frontend failures, with a nonempty domain and the batch child. Compare diagnostics sticky replay, activity timing, SDK metrics, and optional Kafka producer startup behavior. The successful deprecation probe covers an empty domain.
- Propagate cancellation and deadlines through in-flight activity RPCs, persistence, and cloud I/O. Compare archival service-busy throttling and metric tags, and verify task-list scanner deadline and cancellation reports, domain tags, and malformed-history error text.
- Match Kafka TLS server-name overrides and forwarded Frontend metadata, including the binary-header edge cases. Inject broker and DLQ failures in the authenticated mixed topology. Add typed service-busy errors to the replication DLQ path and exercise apply/DLQ fault recovery.
- Compare shared SDK startup domain checks, sticky history replay, tracing, and exact metrics. Exercise cancellation of a running activity against Go. Keep Cassandra queue purge disabled while the pinned Go delayed-writer allocation race remains unresolved.

## Part 9 progress against Go `1a6c60a635692bcf024483204b2e339f09aef7be`

| Item | Pinned Go comparison and regression coverage |
|---|---|
| Failover JSON | The V1 and V2 workflow and activity parameters use Go field-name folding, including folded overrides in wire order. Scalar null preserves the preceding value. Null resets pointers and slices. Nested attribute preferences keep lower-camel wire names on output. The Go SDK decodes explicit null as a nil pointer. Failover rejects it, V2 rebalance uses defaults, and V1 rebalance only fails the decision attempt when its domain listing requires a batch. Unguarded failover activity pointers report a panic with a Rust stack trace. Tests cover folded fields through workflow dispatch and the null listing and rebalance cases. |
