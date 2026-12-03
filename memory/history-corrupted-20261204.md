# History WorkflowStateCorrupted parity (2026-12-04)
Branch: history-corrupted-parity

Audit of Go `WorkflowStateCorrupted` uses vs Rust:
- engine checkForHistoryCorruptions (Describe/Query/Signal/SignalWithStart): already ported (engine/decision_replication.rs, set_workflow_state(5)).
- start_workflow_execution corrupted -> ContinueAsNew create mode + reuse-policy bypass: already ported.
- mutable_state_builder IsWorkflowExecutionRunning corrupted=false: already ported.
- FIXED ndc_state.rs: get_workflow_state now maps 5 -> Corrupted (was Created); update_workflow_state(Corrupted) now passes raw state to the Go transition table (Go returns "unknown workflow state: 5") instead of a Rust-only "unsupported" error. Removed dead `unsupported` helper.
- FIXED cadence-persistence sql_workflow_store check_state: Go checkWorkflowState accepts 0..3 and 5 (rejects Void=4); Rust accepted 0..4 (wrongly accepted Void, rejected Corrupted -> corrupted workflows could not be persisted).
- reconciliation entity validate (state <= Corrupted): Rust worker scope, not touched.
Tests: ndc_state corrupted_state_round_trips_and_update_matches_go_transition_table; sql_workflow_store check_state_matches_go_check_workflow_state.

## Remaining TODO/unimplemented/not ported markers (non-test files)
```
rust/crates/cadence-history/src/decision/checker.rs:5:/// TODO(link): implement using history Config and DomainCache. Each callback is one dependency operation.
rust/crates/cadence-history/src/decision/handler.rs:3://! TODO(link): execution cache owns locking, conditional persistence and context release.
rust/crates/cadence-history/src/decision/handler.rs:239:/// TODO(link): wire common token serializer, domain manager and execution cache.
rust/crates/cadence-history/src/decision/mod.rs:2://! TODO(link): execution-facing callbacks become `execution::MutableState` methods once that port lands.
rust/crates/cadence-history/src/decision/task_handler.rs:2://! TODO(link): bind Operations to execution::MutableState after that package lands.
rust/crates/cadence-history/src/engine/deps.rs:8:// TODO(link): replace every item in this module by the real port once the
rust/crates/cadence-history/src/engine/deps.rs:9:// owning package lands (see the `TODO(link)` marker on each item).
rust/crates/cadence-history/src/engine/deps.rs:171:// persistence constants / small types (TODO(link): persistence package)
rust/crates/cadence-history/src/engine/deps.rs:301:/// `cache.DomainCacheEntry` info (TODO(link): common/cache).
rust/crates/cadence-history/src/engine/deps.rs:410:// execution package traits (TODO(link): execution::{Cache, Context, MutableState})
rust/crates/cadence-history/src/engine/deps_ms.rs:2://! TODO(link): implement with execution and workflow packages when their ports land.
rust/crates/cadence-history/src/engine/describe_workflow_execution.rs:41:    // TODO: we need to consider adding execution time to mutable state
rust/crates/cadence-history/src/engine/queue_operations.rs:29:        // TODO(link): QueueProcessor adapter serializes each ProcessingQueueState using Go's String representation.
rust/crates/cadence-history/src/engine/reapply_events.rs:21:                // TODO(active-active): should we remove this check for active-active domain?
rust/crates/cadence-history/src/engine/reapply_events.rs:60:                    // TODO when https://github.com/uber/cadence/issues/2420 is finished, remove this block,
rust/crates/cadence-history/src/engine/runtime.rs:1://! TODO(link): adapters for packages being ported concurrently. No engine policy lives here.
rust/crates/cadence-history/src/engine/runtime.rs:95:/// Components are supplied by the shard factory. TODO(link): factory wiring in history_engine.go.
rust/crates/cadence-history/src/engine/start_workflow_execution.rs:807:            // TODO(active-active): short-term fix, see Go comment.
rust/crates/cadence-history/src/engine/types.rs:6:// TODO(link): move into cadence-api once the types package is ported.
rust/crates/cadence-history/src/events/mod.rs:84:/// TODO(link): HistoryManager adapter; request limits and batch selection remain here.
rust/crates/cadence-history/src/execution/mutable_state_methods_completed.rs:2://! `GetCompletionEvent` needs the events cache and is not ported yet.
rust/crates/cadence-history/src/execution/mutable_state_methods_completed.rs:105:    /// wired; `AddContinueAsNewEvent` itself is not ported).
rust/crates/cadence-history/src/ndc/transaction_manager.rs:546:            unimplemented!()
rust/crates/cadence-history/src/ndc/workflow_resetter.rs:217:            unimplemented!()
rust/crates/cadence-history/src/ndc/workflow_resetter.rs:226:            unimplemented!()
rust/crates/cadence-history/src/ndc/workflow_resetter.rs:229:            unimplemented!()
rust/crates/cadence-history/src/ndc/workflow_resetter.rs:232:            unimplemented!()
rust/crates/cadence-history/src/ndc/workflow_resetter.rs:235:            unimplemented!()
rust/crates/cadence-history/src/queue/config.rs:3://! TODO(link): replace by config::Config
rust/crates/cadence-history/src/queue/deps.rs:3://! Each item keeps the Go name; `TODO(link)` marks the replacement point.
rust/crates/cadence-history/src/queue/deps.rs:72:/// TODO(link): replace by task::Task
rust/crates/cadence-history/src/queue/deps.rs:104:/// Metric counter sink. TODO(link): replace by metrics::Scope
rust/crates/cadence-history/src/queue/deps.rs:157:/// TODO(link): replace by types::CrossClusterTaskRequest
rust/crates/cadence-history/src/queue/deps.rs:160:/// TODO(link): replace by types::CrossClusterTaskResponse
rust/crates/cadence-history/src/queue/deps.rs:165:/// TODO(link): replace by persistence::Task
rust/crates/cadence-history/src/queue/deps.rs:223:/// TODO(link): replace by shard::Context
rust/crates/cadence-history/src/queue/deps.rs:242:/// Go `task.Processor`. TODO(link): replace by task::Processor
rust/crates/cadence-history/src/queue/deps.rs:248:/// Go `task.Redispatcher`. TODO(link): replace by task::Redispatcher
rust/crates/cadence-history/src/queue/shard_deps.rs:4://! TODO(link): replace by shard::Context / task / config once those ports merge.
rust/crates/cadence-history/src/queue/task_allocator.rs:11:/// TODO(link): replace by cache::DomainCacheEntry
rust/crates/cadence-history/src/queue/task_allocator.rs:30:/// TODO(link): replace by cache::DomainCache
rust/crates/cadence-history/src/queue/task_allocator.rs:37:/// TODO(link): replace by activecluster::Manager
rust/crates/cadence-history/src/queue/timer_queue_processor.rs:228:                                // TODO: the first retry has 0 backoff, revisit it to see if it's expected
rust/crates/cadence-history/src/queue/timer_queue_processor.rs:402:        // TODO (Go): the `maxReadLevel.Add(1 * time.Millisecond)` call has no effect, understand the
rust/crates/cadence-history/src/queue/timer_queue_processor_base.rs:9://! * the test hooks `updateAckLevelFn` / `splitProcessingQueueCollectionFn` are not ported (test-only).
rust/crates/cadence-history/src/queue/transfer_queue_processor.rs:209:                                // TODO: the first retry has 0 backoff, revisit it to see if it's expected
rust/crates/cadence-history/src/queue/transfer_queue_processor_base.rs:6://! * the test hooks `processQueueCollectionsFn` / `updateAckLevelFn` are not ported (test-only).
rust/crates/cadence-history/src/queuev2/deps.rs:553:/// Constructors that live in other (not yet ported here) packages: `task.NewRescheduler`,
rust/crates/cadence-history/src/replication/task_store.rs:111:/// (struct size + string/blob lengths). TODO-verify: only used to bound cache memory.
rust/crates/cadence-history/src/reset/history.rs:3://! TODO(link): implement these primitive operations using execution contexts and HistoryManager.
rust/crates/cadence-history/src/reset/mod.rs:3://! TODO(link): replace execution reset traits with execution::Workflow and execution::StateRebuilder.
rust/crates/cadence-history/src/task/deps.rs:4://! `// TODO(link): replace by <pkg>::X` marks each replacement point.
rust/crates/cadence-history/src/task/deps.rs:62:/// TODO(link): replace by clock::TimeSource
rust/crates/cadence-history/src/task/deps.rs:152:/// TODO(link): replace by types::*Error plus task package sentinels.
rust/crates/cadence-history/src/task/deps.rs:295:/// TODO(link): replace by log/tag::Tag
rust/crates/cadence-history/src/task/deps.rs:343:/// TODO(link): replace by log::Logger
rust/crates/cadence-history/src/task/deps.rs:402:/// TODO(link): replace by metrics::ScopeIdx / metric defs.
rust/crates/cadence-history/src/task/deps.rs:406:/// TODO(link): replace by metrics::Scope
rust/crates/cadence-history/src/task/deps.rs:446:/// TODO(link): replace by metrics::Client
rust/crates/cadence-history/src/task/deps.rs:538:/// TODO(link): replace by cache::DomainCacheEntry
rust/crates/cadence-history/src/task/deps.rs:578:/// TODO(link): replace by cache::DomainCache
rust/crates/cadence-history/src/task/deps.rs:602:/// TODO(link): replace by activecluster::Manager
rust/crates/cadence-history/src/task/deps.rs:619:/// TODO(link): replace by cluster::Metadata
rust/crates/cadence-history/src/task/deps.rs:745:/// TODO(link): replace by persistence::Task
rust/crates/cadence-history/src/task/deps.rs:863:/// TODO(link): replace by common::Daemon
rust/crates/cadence-history/src/task/deps.rs:955:/// TODO(link): replace by common::metrics typed identifiers.
rust/crates/cadence-history/src/task/deps.rs:1038:// TODO(link): replace by config::Config.
rust/crates/cadence-history/src/task/deps.rs:1050:// TODO(link): replace by shard::Controller.
rust/crates/cadence-history/src/task/deps.rs:1052:// TODO(link): replace by resource::Resource.
rust/crates/cadence-history/src/task/deps.rs:1057:// TODO(link): replace by shard::Context.
rust/crates/cadence-history/src/task/deps_exec.rs:2://! TODO(link): replace by `crate::execution::{Context, MutableState}`.
rust/crates/cadence-history/src/task/deps_exec.rs:52:/// TODO(link): replace by execution::fail_decision
rust/crates/cadence-history/src/task/deps_exec.rs:57:// ---- persistence DLQ request shims (TODO(link): replace by cadence-persistence types) ----
rust/crates/cadence-history/src/task/deps_exec.rs:92:/// Extension used by standby executors; TODO(link): merge into `MutableState` when ported.
rust/crates/cadence-history/src/task/deps_exec.rs:97:// ---- quotas shim. TODO(link): replace by cadence_common::quotas Collection / Limiter ----
rust/crates/cadence-history/src/task/hierarchical_wrr.rs:4://! Metrics scopes of the Go scheduler are not ported (same as the flat WRR scheduler in
rust/crates/cadence-history/src/task/hierarchical_wrr.rs:6://! WRR schedulers (neither is used by history), so it is not ported here.
rust/crates/cadence-history/src/task/history_task.rs:77:    // TODO: following three fields should be removed after new task lifecycle is implemented
rust/crates/cadence-history/src/task/history_task.rs:207:        // TODO: for now only resubmit active task on Nack()
rust/crates/cadence-history/src/task/history_task.rs:222:        // TODO: we might need to consider using the same backoff policy for active and standby tasks,
rust/crates/cadence-history/src/task/interface.rs:66:    // TODO(link): replace by types::CrossClusterTaskRequest/Response
rust/crates/cadence-history/src/task/interface.rs:128:    // TODO(link): replace by future::Future
rust/crates/cadence-history/src/task/parallel_processor.rs:4://! Intentionally not ported: idle channel TTL cleanup of the WRR pool (hour-scale GC of
rust/crates/cadence-history/src/task/processor.rs:9:// TODO(link): replace by config::Config task-scheduler properties.
rust/crates/cadence-history/src/task/processor.rs:41:/// TODO(link): replace injected dependencies with common::task::{NewParallelTaskProcessor,NewWeightedRoundRobinTaskScheduler,NewHierarchicalWeightedRoundRobinTaskSche
rust/crates/cadence-history/src/task/standby_task_util.rs:154:                // TODO(link): Task must be an owned Arc; callers hand an Arc-backed task
rust/crates/cadence-history/src/task/timer_active_task_executor.rs:15:/// TODO(link): replace by execution::{MutableState,Context,TimerSequence}; all methods are required dependency operations.
rust/crates/cadence-history/src/task/timer_active_task_executor.rs:56:/// TODO(link): replace by execution::Cache and config::Config.
rust/crates/cadence-history/src/task/timer_standby_task_executor.rs:7:/// TODO(link): replace by execution::MutableState standby operations.
rust/crates/cadence-history/src/task/timer_standby_task_executor.rs:16:/// TODO(link): replace by execution::Cache, ndc::HistoryResender, shard::Context and config::Config.
rust/crates/cadence-history/src/task/timer_task_executor_base.rs:7:/// TODO(link): replace by execution::MutableState and execution::Context.
rust/crates/cadence-history/src/task/timer_task_executor_base.rs:24:/// TODO(link): replace by execution::Cache, archiver::Client and persistence managers.
rust/crates/cadence-history/src/task/transfer_active_task_executor.rs:117:/// TODO(link): replace by execution::MutableState (only the accessors used by transferActiveTaskExecutor).
rust/crates/cadence-history/src/task/transfer_active_task_executor.rs:151:/// TODO(link): replace by execution::Context together with its release function.
rust/crates/cadence-history/src/task/transfer_active_task_executor.rs:164:/// TODO(link): replace by execution::Cache, history.Client, parentclosepolicy.Client, reset.WorkflowResetter,
rust/crates/cadence-history/src/task/transfer_active_task_executor.rs:421:  // TODO: handle the case where target domain does not exist
rust/crates/cadence-history/src/task/transfer_active_task_executor.rs:454:  // TODO: here we should also RemoveSignalMutableState from target workflow
rust/crates/cadence-history/src/task/transfer_active_task_executor.rs:457:  // TODO: handle the case where target domain does not exist
rust/crates/cadence-history/src/task/transfer_active_task_executor.rs:530:    // TODO: we should also handle domain not exist error here
rust/crates/cadence-history/src/task/transfer_active_task_executor.rs:641:  // TODO: current reset doesn't allow childWFs, in the future we will release this restriction
rust/crates/cadence-history/src/task/transfer_standby_task_executor.rs:11:/// TODO(link): replace by execution::MutableState and execution::Context.
rust/crates/cadence-history/src/task/transfer_standby_task_executor.rs:31:/// TODO(link): replace by execution::Cache, shard::Context, ndc::HistoryResender and config::Config.
rust/crates/cadence-history/src/task/transfer_task_executor_base.rs:14:/// TODO(link): replace by execution::MutableState decision accessors.
rust/crates/cadence-history/src/task/transfer_task_executor_base.rs:66:/// TODO(link): replace by matching::Client, persistence::VisibilityManager, archiver::Client and config::Config.
rust/crates/cadence-history/src/taskdlq/processor.rs:19:// ---- persistence shims. TODO(link): replace by cadence-persistence HistoryTaskDLQManager types ----
rust/crates/cadence-history/src/wiring/assembly/engine_cache.rs:12://! Replication tasks and new-run (continue-as-new / reset) writes are not ported.
rust/crates/cadence-history/src/wiring/assembly/engine_decision_ops.rs:5://! machinery is not ported on the engine mutable state yet return an explicit
rust/crates/cadence-history/src/wiring/assembly/engine_semaphore.rs:166:            unimplemented!()
rust/crates/cadence-history/src/wiring/assembly/engine_semaphore.rs:178:            unimplemented!()
rust/crates/cadence-history/src/wiring/assembly/engine_semaphore.rs:181:            unimplemented!()
rust/crates/cadence-history/src/wiring/assembly/engine_semaphore.rs:186:            unimplemented!()
rust/crates/cadence-history/src/wiring/assembly/engine_start.rs:10://! orphan history branch cleanup and visibility writes are not ported (there is
rust/crates/cadence-history/src/wiring/assembly/ndc_adapters.rs:15://! NOT yet backed by the real mutable state (each returns a `TODO(...)` error):
rust/crates/cadence-history/src/wiring/assembly/ndc_adapters.rs:64:// TODO(ndc-config): read the dynamic config `StandbyClusterDelay`.
rust/crates/cadence-history/src/wiring/assembly/ndc_adapters.rs:119:// ---------------------------------------------------------------- TODO components
rust/crates/cadence-history/src/wiring/assembly/ndc_context_hooks.rs:303:                    "TODO(ndc-persistence): task category {category:?} is not supported by NDC persistence"
rust/crates/cadence-history/src/wiring/assembly/queue_deps.rs:9://! signal seams are not ported yet and fail explicitly (TODO(link)); the domain archival flag is honoured so history is never deleted
rust/crates/cadence-history/src/wiring/assembly/queue_deps.rs:701:        // TODO(link): read WorkflowTimerTasks from the execution snapshot; only used when
rust/crates/cadence-history/src/wiring/assembly/queue_deps_standby.rs:11://! Known deviations (TODO(link)):
rust/crates/cadence-history/src/wiring/assembly/queue_deps_standby.rs:380:        // TODO(link): advanced visibility writing mode is not in the Rust config; SQL visibility only.
rust/crates/cadence-history/src/wiring/assembly/queue_deps_timer_active.rs:117:            // TODO(link): LastHeartbeatTimeoutVisibilityInSeconds is not kept in persistence ActivityInfo.
rust/crates/cadence-history/src/wiring/assembly/queue_deps_transfer_active.rs:14://! Not done (explicit errors, TODO(link)):
rust/crates/cadence-history/src/wiring/assembly/queue_deps_transfer_active.rs:701:        // TODO(link): workflowcache.WFCache (internal rate limit); allow everything.
rust/crates/cadence-history/src/wiring/assembly/queue_factory.rs:33:        // TODO(link): implement the *Dependencies traits of task::{transfer,timer}_{active,standby}
rust/crates/cadence-history/src/wiring/assembly/queues.rs:15://! * The Go timer queue processor is not ported in `queue/`; only the transfer
rust/crates/cadence-history/src/wiring/assembly/resender.rs:9://! not ported; an `EntityNotExists` from the local replicate call is returned
rust/crates/cadence-history/src/shard_context.rs:6://! Dependencies that are not ported yet (execution manager, domain cache, event
rust/crates/cadence-matching/src/launcher.rs:891:            // `worker.enableScheduler` dynamic config is not ported yet; the
rust/crates/cadence-matching/src/matching_reader.rs:2603:    // unacknowledged for recovery. The Go rate-limiter branch is not ported (see inventory).
rust/crates/cadence-matching/src/matching_registry.rs:3674:    // version is newer. The database-refresh and failed-refresh cases are not ported (see inventory).
rust/crates/cadence-matching/src/matching_registry.rs:3772:    // The non-zero tracker case needs an injected clock and is not ported here (see inventory).
rust/crates/cadence-matching/src/matching_registry.rs:3782:    // and partition-config cases are not ported here (see inventory).
rust/crates/cadence-matching/src/matching_registry.rs:3939:    // AddTask cannot persist and returns errShutdown. The standby-domain branch is not ported.
```

## CI (code head 4e5f8e6c9)
- cadence-history: success https://github.com/auenkr/cadence-rust/actions/runs/47228378868
- cadence-persistence: success https://github.com/auenkr/cadence-rust/actions/runs/47228383868
- full workspace: success

[exited with code 0] https://github.com/auenkr/cadence-rust/actions/runs/47229959012
