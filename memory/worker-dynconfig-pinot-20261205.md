# Worker dynamic-config gates + Pinot hooks (branch worker-dynconfig-pinot)

Go: go/service/worker/service.go. Rust: rust/crates/cadence-worker/src/service.rs (`gates_from_dynamic`, `startup_plan`).

| Module | Go key (default) | Rust |
|---|---|---|
| batcher | worker.enableBatcher (true) | gates_from_dynamic -> startup_plan |
| parent close policy | system.enableParentClosePolicyWorker (true) | same |
| ES analyzer | system.enableESAnalyzer (false) | same (was checked in-body) |
| failover manager | system.enableFailoverManager (true) | same |
| async workflow | worker.enableAsyncWorkflowConsumption (true) | same + consumer manager re-checks |
| domain audit logging | system.enableDomainAuditLogging (false) | replicator closure (already dynamic) |
| scheduler | worker.enableScheduler, domain filter (false) | scheduler/client_worker.rs (already dynamic) |
| archiver | archival config ClusterConfiguredForArchival | already ported |
| scanner | worker.taskListScannerEnabled/historyScannerEnabled | already dynamic |
| indexer | system.writeVisibilityStoreName != off + adv store | start_indexer |

Pinot:
- `shouldStartIndexer`: pinot store and `pinot.migration.enabled=false` -> no indexer. Previously Rust wrongly read `es.migration.enabled`; now `pinot_indexer_enabled`.
- ES analyzer client selection per server.go setupPinotClient/setupOSClient: ESConfig only when pinot migration; OS non-migration uses OS config. `Analyzer.pinot` (PinotClient.search_aggr) implements the Pinot read mode activities (type count + versions) like Go.

Not ported: matching launcher.rs `scheduler_enabled` still static flag / CADENCE_ENABLE_SCHEDULER (untouched, matching handler usage not dynamic).

CI: see below (filled after runs).

## CI (all success)
- rust-ci package=cadence-worker: https://github.com/auenkr/cadence-rust/actions/runs/47379822548
- rust-ci full workspace: https://github.com/auenkr/cadence-rust/actions/runs/47380957690
- docker-dropin-e2e db=mysql worker_impl=rust: https://github.com/auenkr/cadence-rust/actions/runs/47380963938
Head SHA tested: the commit before this memory update.
