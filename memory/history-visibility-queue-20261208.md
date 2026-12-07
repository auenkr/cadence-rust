# History visibility queue (Go 33b27f253, ecccde7aa, 1a6c60a63)

Branch `t3/history-visibility-queue`, based on `8717df6dc` (Cassandra category 4 rows from `4913149e0` already present). No local builds; validation is GitHub Actions only.

## Ported
- **Shard plumbing (33b27f253).** `shard_context::HistoryTaskCategory::Visibility` has ID 4. `get_queue_state` without saved state starts at task ID 0 and ignores the legacy ack level. `update_queue_state` stores the state and touches no legacy fields. The engine enum, `queuev2::HistoryTaskCategory::VISIBILITY` and `QueueType::Visibility` (v2 and task package) were added. `should_resubmit_on_nack` treats the visibility type like transfer and timer. `queue_base` assigns the type from the category.
- **Engine notification (33b27f253).** `HistoryEngine::notify_new_visibility_tasks` is on the `Engine` trait. It logs a warning when no visibility processor is registered. `NotifiedTask::from_visibility` and `FullPersistedTask::Visibility` carry the `TransferTaskInfo` blob that Go uses for category 4, and `SqlHistoryTask` decodes category 4 rows like transfer rows.
- **Executor (ecccde7aa).** `task/visibility_task_executor.rs` handles RecordWorkflowStarted, UpsertWorkflowSearchAttributes and RecordWorkflowClosed. Other types return `unknown visibility task`. Task execution reuses the visibility-only transfer paths: closed never replies to the parent and never applies the close policy. It reports `is_active_task = true`. It has per-type visibility metric scope names.
- **Factory, config, handler (1a6c60a63).** `queuev2/visibility_queue_factory.rs` builds an immediate queue without a cached reader. It returns nothing unless `history.enableVisibilityQueue` is true for the shard (per-shard, default false). The nine new `history.visibility*` properties use the Go defaults. `HistoryQueueExecProvider` builds a second processor with its own priority assigner and worker count (`history.visibilityTaskSchedulerWorkerCount`, default 50). It shares the per-domain rate limiter with the main processor, and `stop` stops it. `build_queue_processors` registers the category-4 processor when the factory returns one, so the engine start/stop, failover and notify loops cover it.

## Remainder (documented, not done)
- No task generation (Go does not generate visibility tasks at this pin). The Rust write path (`notify_tasks_via` in `engine_cache.rs`) carries only typed transfer and timer tasks, so nothing notifies category 4 after a workflow write. Wire it when generation lands: build `NotifiedTask::from_visibility` and call `notify_new_visibility_tasks`. Until then the queue is woken by its poll interval only.
- Category 4 reads need a store that implements it (Cassandra). SQL has no category 4 rows, so keep the flag off on SQL.
- The visibility executor reuses the transfer active executor's code. The `WorkflowStartedCount` counter and the mutable state load scope still use the transfer scope names. The simulation log event is not emitted.
- The outbound Cassandra replication cleanup was not touched.

## Validation
See the run recorded below (filled in after dispatch).
