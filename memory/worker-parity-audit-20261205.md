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
