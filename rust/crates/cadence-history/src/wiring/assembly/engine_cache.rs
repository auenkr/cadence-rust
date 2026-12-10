//! group: assembly/engine_cache
//!
//! Concrete `ExecutionContext`, `ExecutionCache` and `WorkflowUpdater` over the
//! SQL execution store. Port of `execution/context.go` (load path),
//! `execution/cache.go` (per-workflow lock, release/clear semantics) and
//! `workflow/util.go` (`Load`, `UpdateWithActionFunc`,
//! `UpdateCurrentWithActionFunc`, `updateHelper`).
//!
//! Persisting a modified mutable state (`UpdateWorkflowExecutionAsActive` /
//! `UpdateWorkflowExecutionTasks`) closes the transaction (`engine_close`),
//! appends the history batch, allocates task ids and writes the mutation.
//! Replication tasks and new-run (continue-as-new / reset) writes are not ported.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use cadence_persistence::history_contract::{self as pc, GoExecutionStore, GoHistoryV2Store};
use cadence_persistence::sqlblobs::{timer_task_to_struct, transfer_task_to_struct, Encoding};
use tokio::sync::OwnedMutexGuard;

use crate::engine::deps::{
    DomainCache, ExecutionCache, ExecutionContext, ExecutionContextRef, HResult, HistoryError,
    MutableState, MutableStateRef, ReleaseFunc, TimeSource, WorkflowExecution,
};
use crate::engine::runtime::{UpdateAction, UpdateFn, WorkflowUpdater};
use crate::shard_context::{ShardContext, ShardContextError};
use crate::task::deps::MetricsScope;
use crate::wiring::assembly::engine_close::ClosedTxn;
use crate::wiring::assembly::engine_state::{EngineMutableState, StateParams};
use crate::wiring::persistence::engine_ndc::{to_history_error, SqlHistoryManager};

/// Go `workflow.ConditionalRetryCount`.
const CONDITIONAL_RETRY_COUNT: usize = 5;

/// Shared collaborators of every context created for one shard.
pub type EnableReplicationFn = Arc<dyn Fn(&str, &str) -> bool + Send + Sync>;

pub struct EngineCore {
    pub shard: Arc<ShardContext>,
    pub executions: Arc<dyn GoExecutionStore>,
    pub domains: Arc<dyn DomainCache>,
    pub clock: Arc<dyn TimeSource>,
    /// `config.StickyTTL(domainName)` in nanoseconds.
    pub sticky_ttl_nanos: Arc<dyn Fn(&str) -> i64 + Send + Sync>,
    /// Current cluster name (timer id allocation cursor).
    pub current_cluster: String,
    /// History branch store (`AppendHistoryNodes`).
    pub history_v2: Arc<dyn GoHistoryV2Store>,
    /// Per-domain task generation parameters (retention, failover version, config).
    pub state_params: Arc<dyn Fn(&str) -> StateParams + Send + Sync>,
    /// Filled once the shard's `HistoryEngine` exists; used to notify the queue
    /// processors of new tasks (Go `shard.taskNotifier.notifyTasks`).
    pub engine_slot:
        Arc<std::sync::OnceLock<std::sync::Weak<crate::engine::runtime::HistoryEngine>>>,
    /// `config.EnableStrongIdempotencySanityCheck(domainName)`.
    pub strong_idempotency_sanity_check: Arc<dyn Fn(&str) -> bool + Send + Sync>,
    /// `config.EnableStrongIdempotency(domainName)`; gates workflow request rows.
    pub enable_strong_idempotency: Arc<dyn Fn(&str) -> bool + Send + Sync>,
    /// Go `config.IsAdvancedVisibilityWritingEnabled()` (evaluated per use).
    pub advanced_visibility_writing: Arc<dyn Fn() -> bool + Send + Sync>,
    /// Go `config.TransactionSizeLimit` (`system.transactionSizeLimit`).
    pub transaction_size_limit: Arc<dyn Fn() -> i64 + Send + Sync>,
    /// Go `shard.GetActiveClusterManager()`.
    pub active_cluster_manager: Arc<dyn crate::engine::runtime::ActiveClusterManager>,
    /// Go `clientBean.GetRemoteAdminClient`.
    pub remote_admin_clients:
        Arc<crate::wiring::resources::replication_clients::RemoteAdminClients>,
    /// Go `shard.GetClusterMetadata()`.
    pub cluster_metadata: Arc<dyn crate::engine::deps::ClusterMetadata>,
    /// Go `config.EnableReplicationTaskGeneration(domainID, workflowID)`.
    pub enable_replication_task_generation: EnableReplicationFn,
    /// Go `shard.GetMetricsClient()`.
    pub metrics: Arc<dyn crate::task::deps::MetricsClient>,
    /// Go `config.{Timer,Transfer}ProcessorCachedQueueReaderMode(shardID) == "shadow"`.
    pub cached_queue_reader_shadow: Arc<dyn Fn() -> (bool, bool) + Send + Sync>,
}

/// Go `isNotifyTaskNeeded` for a non-nil error: `DuplicateRequestError` means no new tasks
/// were written; otherwise `IsOperationPossiblySuccessfulError`.
pub(super) fn notify_needed_on_error(err: &pc::PersistenceError) -> bool {
    if matches!(
        err,
        pc::PersistenceError::DuplicateRequest { .. } | pc::PersistenceError::CallerDeadlineExpired
    ) {
        return false;
    }
    crate::common::is_operation_possibly_successful_error(Some(err))
}

/// Go Create/Update/ConflictResolveWorkflowExecution: errors for which the write is known to have
/// failed. Any other error (except ShardOwnershipLost, which closes the shard) leaves the outcome
/// unknown and makes Go renew the shard range.
pub(super) fn write_outcome_unknown(err: &pc::PersistenceError) -> bool {
    !matches!(
        err,
        pc::PersistenceError::ShardOwnershipLost { .. }
            | pc::PersistenceError::ConditionFailed { .. }
            | pc::PersistenceError::WorkflowAlreadyStarted { .. }
            | pc::PersistenceError::CurrentWorkflowConditionFailed { .. }
            | pc::PersistenceError::DuplicateRequest { .. }
            | pc::PersistenceError::ServiceBusy { .. }
            | pc::PersistenceError::CallerDeadlineExpired
    )
}

impl EngineCore {
    /// Go `shard.GetEngine().NotifyNewHistoryEvent`. No engine yet: nothing to wake.
    pub(super) fn notify_history_event(&self, event: crate::engine::runtime::HistoryNotification) {
        if let Some(engine) = self.engine_slot.get().and_then(std::sync::Weak::upgrade) {
            engine.notify_new_history_event(event);
        }
    }

    /// Go `taskNotifier.notifyTasks`: wakes the transfer / timer queue
    /// processors after a successful write of `transfer` / `timer` tasks.
    pub(super) fn notify_tasks(&self, transfer: &[pc::TransferTask], timer: &[pc::TimerTask]) {
        self.notify_tasks_with(transfer, timer, false);
    }

    /// Go `taskNotifier.on{Create,Update,ConflictResolve}WorkflowExecution` for a failed write:
    /// `isNotifyTaskNeeded` (ambiguous error -> notify with `PersistenceError`) else
    /// `logNotifyTaskDroppedOnPersistenceError`.
    pub(super) fn notify_tasks_after_failed_write(
        &self,
        err: &pc::PersistenceError,
        transfer: &[pc::TransferTask],
        timer: &[pc::TimerTask],
    ) {
        if notify_needed_on_error(err) {
            self.notify_tasks_with(transfer, timer, true);
            return;
        }
        let (timer_shadow, transfer_shadow) = (self.cached_queue_reader_shadow)();
        let timer_ids: Vec<i64> = if timer_shadow {
            timer.iter().map(|t| t.task_id).collect()
        } else {
            vec![]
        };
        let transfer_ids: Vec<i64> = if transfer_shadow {
            transfer.iter().map(|t| t.task_id).collect()
        } else {
            vec![]
        };
        if timer_ids.is_empty() && transfer_ids.is_empty() {
            return;
        }
        tracing::info!(
            error = %err, dropped_timer_task_ids = ?timer_ids, dropped_transfer_task_ids = ?transfer_ids,
            "notify tasks dropped due to persistence error"
        );
    }

    pub(super) fn notify_tasks_with(
        &self,
        transfer: &[pc::TransferTask],
        timer: &[pc::TimerTask],
        persistence_error: bool,
    ) {
        notify_tasks_via(&self.engine_slot, transfer, timer, persistence_error);
    }

    /// Arms a [`WriteCancelGuard`] for a task-bearing persistence write about to be issued.
    /// Borrows the task lists (no copy per write): they outlive the guard in every caller.
    pub(super) fn write_cancel_guard<'a>(
        &'a self,
        transfer: &'a [pc::TransferTask],
        timer: &'a [pc::TimerTask],
    ) -> WriteCancelGuard<'a> {
        WriteCancelGuard {
            engine_slot: &self.engine_slot,
            transfer,
            timer,
            armed: true,
        }
    }
}

/// Drop guard covering the await of a task-bearing persistence write. Go runs the write and the
/// `taskNotifier` call to completion even when the caller's context is cancelled (the write returns
/// a context error and the notifier then sends `PersistenceError`, which clears the cached queue
/// reader). A Rust request future is dropped on cancellation (client timeout/hangup) instead, so
/// without this guard a write that landed in Cassandra would never reach the cached queue reader and
/// its decision task would be skipped. Dropping while armed = outcome unknown -> notify with
/// `persistence_error = true`.
pub(super) struct WriteCancelGuard<'a> {
    engine_slot: &'a std::sync::OnceLock<std::sync::Weak<crate::engine::runtime::HistoryEngine>>,
    transfer: &'a [pc::TransferTask],
    timer: &'a [pc::TimerTask],
    armed: bool,
}

impl WriteCancelGuard<'_> {
    /// The write future completed (success or error): the normal notify path takes over.
    pub(super) fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for WriteCancelGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            tracing::warn!("task write future dropped before completion; notifying queues with persistence error");
            notify_tasks_via(self.engine_slot, self.transfer, self.timer, true);
        }
    }
}

fn notify_tasks_via(
    engine_slot: &std::sync::OnceLock<std::sync::Weak<crate::engine::runtime::HistoryEngine>>,
    transfer: &[pc::TransferTask],
    timer: &[pc::TimerTask],
    persistence_error: bool,
) {
    use crate::engine::notify_tasks::{NotifiedTask, NotifyTaskInfo};
    tracing::debug!(
        transfer = transfer.len(),
        timer = timer.len(),
        has_engine = engine_slot.get().is_some(),
        "notify queues of new tasks"
    );
    let Some(engine) = engine_slot.get().and_then(std::sync::Weak::upgrade) else {
        return;
    };
    let info_of = |d: &str, w: &str, r: &str, tasks: Vec<NotifiedTask>| {
        let mut info = NotifyTaskInfo {
            tasks,
            persistence_error,
            ..Default::default()
        };
        info.execution_info.domain_id = d.to_string();
        info.execution_info.workflow_id = w.to_string();
        info.execution_info.run_id = r.to_string();
        info
    };
    if let Some(first) = transfer.first() {
        let tasks = transfer.iter().map(NotifiedTask::from_transfer).collect();
        engine.notify_new_transfer_tasks(&info_of(
            &first.domain_id,
            &first.workflow_id,
            &first.run_id,
            tasks,
        ));
    }
    if let Some(first) = timer.first() {
        let tasks = timer.iter().map(NotifiedTask::from_timer).collect();
        engine.notify_new_timer_tasks(&info_of(
            &first.domain_id,
            &first.workflow_id,
            &first.run_id,
            tasks,
        ));
    }
}

/// Go carries the persistence error ShardID into `convertError`; the owner lookup needs it.
pub(super) fn shard_err(shard_id: i32) -> impl Fn(ShardContextError) -> HistoryError + Copy {
    move |e| match e {
        ShardContextError::ShardOwnershipLost(m) => HistoryError::PersistenceShardOwnershipLost {
            message: m,
            shard_id: Some(shard_id),
        },
        other => HistoryError::internal(other.to_string()),
    }
}

pub(super) fn task_blob(data: Result<Vec<u8>, impl std::fmt::Display>) -> HResult<pc::DataBlob> {
    data.map(|data| pc::DataBlob {
        encoding: "thriftrw".to_string(),
        data,
    })
    .map_err(|e| HistoryError::internal(format!("encode task: {e}")))
}

/// Go `execution.contextImpl` (read side).
pub struct EngineExecutionContext {
    domain_id: String,
    execution: WorkflowExecution,
    core: Arc<EngineCore>,
    state: Mutex<Option<Arc<EngineMutableState>>>,
}

pub(super) struct PreparedUpdate {
    txn: ClosedTxn,
    transfer_slots: Vec<(i64, i64)>,
    timer_slots: Vec<(i64, i64)>,
    completion: UpdateCompletion,
}

pub(super) struct UpdateCompletion {
    state: Arc<EngineMutableState>,
    history_size: i64,
    last_event_task_id: Option<i64>,
}

pub(super) struct NewWorkflowWrite<'a> {
    pub snapshot: pc::WorkflowSnapshot,
    pub transfer: &'a [pc::TransferTask],
    pub timer: &'a [pc::TimerTask],
}

impl EngineExecutionContext {
    pub(super) fn new(
        core: Arc<EngineCore>,
        domain_id: &str,
        execution: &WorkflowExecution,
    ) -> Arc<Self> {
        Arc::new(Self {
            domain_id: domain_id.to_string(),
            execution: execution.clone(),
            core,
            state: Mutex::new(None),
        })
    }

    /// Installs a freshly created state (after the create-workflow write).
    pub(super) fn set_state(&self, state: Arc<EngineMutableState>) {
        *self.state.lock().unwrap() = Some(state);
    }

    /// Go `Context.Clear`.
    pub fn clear(&self) {
        *self.state.lock().unwrap() = None;
    }

    /// Go `Context.LoadWorkflowExecution` returning the concrete state.
    pub async fn load_state(&self) -> HResult<Arc<EngineMutableState>> {
        let state = self.load_cached_state().await?;
        self.start_transaction_version(&state).await?;
        Ok(state)
    }

    async fn load_cached_state(&self) -> HResult<Arc<EngineMutableState>> {
        let cached = self.state.lock().unwrap().clone();
        if let Some(state) = cached {
            if let Ok(d) = self.core.domains.get_domain_by_id(&self.domain_id) {
                state.set_bad_binaries(d.bad_binaries.clone());
            }
            return Ok(state);
        }
        self.reload_state().await
    }

    async fn reload_state(&self) -> HResult<Arc<EngineMutableState>> {
        let core = &self.core;
        // Go `LoadWorkflowExecutionWithTaskVersion`: up to `checksumErrorRetryCount` (3) load +
        // verify/repair attempts; a successful repair reloads fresh state from the DB.
        const CHECKSUM_ERROR_RETRY_COUNT: usize = 3;
        let mut attempt = 0;
        let state = loop {
            if attempt == CHECKSUM_ERROR_RETRY_COUNT {
                return Err(HistoryError::internal(
                    "mutable state could not be loaded after multiple attempts",
                ));
            }
            let snapshot = core
                .executions
                .get_workflow_execution(
                    core.shard.shard_id(),
                    self.domain_id.clone(),
                    self.execution.workflow_id.clone(),
                    self.execution.run_id.clone(),
                    core.shard.range_id(),
                )
                .await
                .map_err(to_history_error)?;
            let domain = core.domains.get_domain_by_id(&self.domain_id)?;
            let ttl = (core.sticky_ttl_nanos)(&domain.info.name);
            let clock = core.clock.clone();
            let state = Arc::new(
                EngineMutableState::from_snapshot(
                    snapshot,
                    (*domain).clone(),
                    ttl,
                    Arc::new(move || clock.now()),
                )?
                .with_params((core.state_params)(&self.domain_id)),
            );
            // Go `Load` checksum invalidation + `VerifyAndRepairWorkflowIfNeeded`.
            let outcome = state.verify_loaded_checksum(core);
            if outcome == super::engine_checksum::ChecksumLoadOutcome::Mismatch
                && state.params.enable_corruption_auto_repair
            {
                if let Some(persisted) = state.persisted_checksum() {
                    state.repair_workflow(core, &persisted).await?;
                    attempt += 1;
                    continue;
                }
            }
            break state;
        };
        self.set_state(state.clone());
        Ok(state)
    }

    /// Go `mutableStateBuilder.StartTransaction`: `UpdateCurrentVersion(activeClusterInfo.FailoverVersion, false)`
    /// so a workflow that failed over is written (and policy-checked) at the domain's active version.
    /// Then Go `startTransactionHandleDecisionFailover` (incoming task version = EmptyVersion).
    async fn start_transaction_version(&self, state: &Arc<EngineMutableState>) -> HResult<()> {
        let version = self
            .core
            .active_cluster_manager
            .failover_version_by_workflow(
                &self.domain_id,
                &self.execution.workflow_id,
                &self.execution.run_id,
            )
            .await?;
        if let Some(version) = version {
            self.start_transaction_at_version(state, version).await?;
        }
        Ok(())
    }

    pub(super) async fn start_transaction_at_version(
        &self,
        state: &Arc<EngineMutableState>,
        version: i64,
    ) -> HResult<()> {
        use super::engine_state::EMPTY_VERSION;

        state.update_current_version(version, false)?;
        if state.start_transaction_handle_decision_failover(EMPTY_VERSION)? {
            self.persist(state.clone(), self.core.clock.now(), true)
                .await?;
            state.update_current_version(version, false)?;
            if state.start_transaction_handle_decision_failover(EMPTY_VERSION)? {
                return Err(HistoryError::internal(
                    "workflowExecutionContext counter flushBeforeReady status after loading mutable state from DB",
                ));
            }
        }
        Ok(())
    }

    /// NDC checkout must happen while the caller owns this context's cache
    /// lock. A dirty engine transaction cannot be represented by the persisted
    /// snapshot yet, so reject it instead of exporting stale data.
    pub(super) async fn clean_snapshot_for_ndc(&self) -> HResult<pc::WorkflowSnapshot> {
        // NDC runs StartTransaction with the incoming replication version.
        let state = self.load_cached_state().await?;
        if state.is_dirty() {
            return Err(HistoryError::internal(
                "cannot check out NDC state while engine mutable state is dirty",
            ));
        }
        // The snapshot is the one this state was built from. A committed failover
        // can advance History before NDC checks out the same cache entry.
        if state.snapshot.execution_info.next_event_id != state.get_next_event_id() {
            return Ok(self.reload_state().await?.snapshot.clone());
        }
        Ok(state.snapshot.clone())
    }

    /// Append an incoming NDC history batch without rewriting its source task
    /// IDs. Go `PersistNonStartWorkflowBatchEvents` assigns only a shard
    /// transaction ID; event task IDs belong to the replicating cluster.
    pub(super) async fn persist_ndc_history_batch(
        &self,
        events: &crate::execution::context::WorkflowEvents,
        new_branch: bool,
    ) -> HResult<crate::execution::context::PersistedBlob> {
        use crate::execution::context::PersistedBlob;
        if events.events.is_empty() {
            return if new_branch {
                Err(HistoryError::internal(
                    "cannot persist first workflow events with empty events",
                ))
            } else {
                Ok(PersistedBlob::default())
            };
        }
        self.core.domains.get_domain_name(&events.key.domain_id)?;
        let transaction_id = self
            .core
            .shard
            .generate_task_id()
            .map_err(shard_err(self.core.shard.shard_id()))?;
        let manager =
            SqlHistoryManager::new(self.core.history_v2.clone(), self.core.shard.shard_id())
                .with_transaction_size_limit(self.core.transaction_size_limit.clone());
        let cleanup = if new_branch {
            format!(
                "{}:{}:{}",
                events.key.domain_id, events.key.workflow_id, events.key.run_id
            )
        } else {
            String::new()
        };
        let data_blob = manager
            .append_history_nodes(
                &events.branch_token,
                &events.events,
                transaction_id,
                new_branch,
                &cleanup,
            )
            .await
            .map_err(to_history_error)?;
        Ok(PersistedBlob {
            data_blob,
            branch_token: events.branch_token.clone(),
            first_event_id: events.events[0].event_id,
        })
    }

    /// Go `UpdateWorkflowExecutionAsActive`.
    pub async fn update_as_active(&self, now: i64) -> HResult<()> {
        let state = self.load_state().await?;
        if !state.is_dirty() {
            return Ok(());
        }
        self.persist(state, now, true).await
    }

    /// Go `UpdateWorkflowExecutionAsPassive`.
    pub async fn update_as_passive(&self, now: i64) -> HResult<()> {
        let state = self.load_state().await?;
        self.persist(state, now, false).await
    }

    /// Go `UpdateWorkflowExecutionWithNewAsActive` with the new run's mutable state:
    /// the closed current run and the new run are written in one update (shared by the
    /// ContinueAsNew decision and the timer-driven workflow retry / cron).
    pub(super) async fn update_with_new_run(
        &self,
        now: i64,
        new_run: &Arc<EngineMutableState>,
    ) -> HResult<()> {
        let core = &self.core;
        let info = {
            let g = new_run.inner.lock().unwrap();
            format!("{}:{}", g.pc_exec.workflow_id, g.pc_exec.run_id)
        };
        let mut txn = new_run.close_transaction(now, true)?;
        let (size, last, _blob) =
            crate::wiring::assembly::engine_start::append_new_branch(core, &mut txn, &info).await?;
        self.update_with_new_transaction(now, txn).await?;
        new_run.finish_transaction(size, last);
        Ok(())
    }

    /// Go `UpdateWorkflowExecutionWithNewAsActive`.
    pub(super) async fn update_with_new_transaction(
        &self,
        now: i64,
        new_txn: ClosedTxn,
    ) -> HResult<()> {
        let prepared = self.prepare_active_update(now).await?;
        let shard = &self.core.shard;
        let gate = shard.lock_task_writes().await;
        let (snapshot, max_read_level, transfer, timer) =
            crate::wiring::assembly::engine_start::snapshot_of(&self.core, new_txn)?;
        let new_workflow = NewWorkflowWrite {
            snapshot,
            transfer: &transfer,
            timer: &timer,
        };
        let completed = self
            .write_update(prepared, now, true, Some(new_workflow), &gate)
            .await?;
        shard.update_max_read_level(max_read_level);
        drop(gate);
        self.finish_update(completed);
        Ok(())
    }

    /// Go `UpdateWorkflowExecutionTasks`.
    async fn update_tasks(&self, now: i64) -> HResult<()> {
        let state = self.load_state().await?;
        if !state.is_dirty() {
            return Ok(());
        }
        self.persist(state, now, false).await
    }

    async fn persist(&self, state: Arc<EngineMutableState>, now: i64, active: bool) -> HResult<()> {
        let prepared = self.prepare_update(state, now, active, false).await?;
        let gate = self.core.shard.lock_task_writes().await;
        let completed = self
            .write_update(prepared, now, active, None, &gate)
            .await?;
        drop(gate);
        self.finish_update(completed);
        Ok(())
    }

    pub(super) async fn prepare_active_update(&self, now: i64) -> HResult<PreparedUpdate> {
        self.prepare_update(self.load_state().await?, now, true, true)
            .await
    }

    /// Prepare the workflow mutation and persist its history before entering the shard write gate.
    async fn prepare_update(
        &self,
        state: Arc<EngineMutableState>,
        now: i64,
        active: bool,
        lock_history_ids: bool,
    ) -> HResult<PreparedUpdate> {
        let core = &self.core;
        let shard = &core.shard;
        let mut txn = state.close_transaction(now, active)?;

        // History batch.
        let mut history_size = state.history_size();
        let mut last_event_task_id = None;
        if !txn.events.is_empty() {
            // Combined updates already serialize history ID allocation with queue writes.
            // Keep range renewal ordered with those writes while allowing the history append
            // to run independently of the execution write.
            let history_id_gate = if lock_history_ids {
                Some(shard.lock_task_writes().await)
            } else {
                None
            };
            let ids = shard
                .generate_task_ids(txn.events.len())
                .map_err(shard_err(shard.shard_id()))?;
            let transaction_id = shard
                .generate_task_id()
                .map_err(shard_err(shard.shard_id()))?;
            drop(history_id_gate);
            for (ev, id) in txn.events.iter_mut().zip(ids.iter()) {
                ev.task_id = *id;
            }
            last_event_task_id = ids.last().copied();
            let manager = SqlHistoryManager::new(core.history_v2.clone(), shard.shard_id())
                .with_transaction_size_limit(core.transaction_size_limit.clone());
            let blob = manager
                .append_history_nodes(&txn.branch_token, &txn.events, transaction_id, false, "")
                .await
                .map_err(to_history_error)?;
            history_size += blob.data.len() as i64;
            txn.mutation.execution_info.history_size = history_size;
            if let Some(id) = last_event_task_id {
                txn.mutation.execution_info.last_event_task_id = id;
            }
            txn.mutation.last_write_version = txn
                .events
                .last()
                .map(|e| e.version)
                .unwrap_or(txn.mutation.last_write_version);
        }

        let transfer_slots = vec![(0, 0); txn.transfer.len()];
        let timer_slots = txn
            .timer
            .iter()
            .map(|t| (0, t.visibility_timestamp_unix_nanos))
            .collect();
        let completion = UpdateCompletion {
            state,
            history_size,
            last_event_task_id,
        };
        Ok(PreparedUpdate {
            txn,
            transfer_slots,
            timer_slots,
            completion,
        })
    }

    pub(super) async fn write_update(
        &self,
        prepared: PreparedUpdate,
        now: i64,
        active: bool,
        new_workflow: Option<NewWorkflowWrite<'_>>,
        _gate: &OwnedMutexGuard<()>,
    ) -> HResult<UpdateCompletion> {
        let core = &self.core;
        let shard = &core.shard;
        let PreparedUpdate {
            mut txn,
            mut transfer_slots,
            mut timer_slots,
            completion,
        } = prepared;
        let mut max_read_level = 0i64;
        shard
            .allocate_transfer_ids(&mut transfer_slots, &mut max_read_level)
            .map_err(shard_err(shard.shard_id()))?;
        shard
            .allocate_timer_ids(&core.current_cluster, &mut timer_slots)
            .map_err(shard_err(shard.shard_id()))?;

        let mut transfer_tasks = Vec::with_capacity(transfer_slots.len());
        for (t, slot) in txn.transfer.iter_mut().zip(transfer_slots.iter()) {
            t.task_id = slot.0;
            t.visibility_time_unix_nanos = slot.1;
            let s =
                transfer_task_to_struct(t).map_err(|e| HistoryError::internal(e.to_string()))?;
            transfer_tasks.push(pc::Task {
                visibility_timestamp_unix_nanos: slot.1,
                task_type: t.task_type,
                task_id: slot.0,
                data: task_blob(Encoding::ThriftRW.encode(&s))?,
            });
        }
        let mut timer_tasks = Vec::with_capacity(timer_slots.len());
        for (t, slot) in txn.timer.iter_mut().zip(timer_slots.iter()) {
            t.task_id = slot.0;
            t.visibility_timestamp_unix_nanos = slot.1;
            let s = timer_task_to_struct(t).map_err(|e| HistoryError::internal(e.to_string()))?;
            timer_tasks.push(pc::Task {
                visibility_timestamp_unix_nanos: slot.1,
                task_type: t.task_type,
                task_id: slot.0,
                data: task_blob(Encoding::ThriftRW.encode(&s))?,
            });
        }
        let (mut new_snapshot, new_tasks) = match new_workflow {
            Some(new) => (Some(new.snapshot), Some((new.transfer, new.timer))),
            None => (None, None),
        };
        crate::wiring::assembly::engine_close::merge_continue_as_new_replication(
            &mut txn.replication,
            txn.mutation.execution_info.close_status,
            &mut new_snapshot,
        )?;
        let replication_tasks = crate::wiring::assembly::engine_start::replication_rows(
            core,
            &mut txn.replication,
            &mut max_read_level,
        )?;
        if !replication_tasks.is_empty() {
            txn.mutation.tasks_by_category.insert(
                pc::HistoryTaskCategory {
                    category_type: 1,
                    category_id: 3,
                },
                replication_tasks,
            );
        }
        if !transfer_tasks.is_empty() {
            txn.mutation.tasks_by_category.insert(
                pc::HistoryTaskCategory {
                    category_type: 1,
                    category_id: 1,
                },
                transfer_tasks,
            );
        }
        if !timer_tasks.is_empty() {
            txn.mutation.tasks_by_category.insert(
                pc::HistoryTaskCategory {
                    category_type: 2,
                    category_id: 2,
                },
                timer_tasks,
            );
        }

        let request = pc::UpdateWorkflowExecutionRequest {
            mutation_id: uuid::Uuid::new_v4(),
            shard_id: shard.shard_id(),
            range_id: shard.range_id(),
            mode: if active {
                pc::UpdateWorkflowMode::UpdateCurrent
            } else {
                pc::UpdateWorkflowMode::IgnoreCurrent
            },
            update_workflow_mutation: txn.mutation,
            new_workflow_snapshot: new_snapshot,
            workflow_request_mode: pc::WorkflowRequestMode::New,
            current_timestamp_unix_nanos: now,
        };
        let mut cancel_guard = core.write_cancel_guard(&txn.transfer, &txn.timer);
        let mut new_guard = new_tasks
            .as_ref()
            .map(|(t, tm)| core.write_cancel_guard(t, tm));
        let write_result = crate::min_timeout::ensure_min_timeout(
            core.executions.update_workflow_execution(request),
        )
        .await;
        cancel_guard.disarm();
        if let Some(g) = new_guard.as_mut() {
            g.disarm();
        }
        match write_result {
            Ok(()) => {
                #[cfg(feature = "transfer-fault-injection")]
                if let Some(task) = txn
                    .transfer
                    .iter()
                    .find(|task| task.task_type == 0 && task.schedule_id > 2)
                {
                    crate::transfer_fault_injection::checkpoint(
                        "commit",
                        shard.shard_id(),
                        task.task_id,
                        task.schedule_id,
                        &task.workflow_id,
                        &task.run_id,
                    )
                    .await;
                }
                // Go notifyingExecutionManager notifies (cache inject) before updateMaxReadLevelLocked.
                let traced = crate::decision_trace::enabled()
                    && txn.transfer.iter().any(|t| t.task_type == 0);
                if traced {
                    crate::decision_trace!(
                        "a_decision_scheduled_committed",
                        self.execution.workflow_id,
                        self.execution.run_id
                    );
                }
                // Go readers block on the shard lock until the level advanced, so advance it before notifying:
                // otherwise the woken transfer pump reads a stale level, misses the task and stalls ~40ms.
                shard.update_max_read_level(max_read_level);
                core.notify_tasks(&txn.transfer, &txn.timer);
                if let Some((t, tm)) = new_tasks {
                    core.notify_tasks(t, tm);
                }
                if traced {
                    crate::decision_trace!(
                        "b_transfer_notified",
                        self.execution.workflow_id,
                        self.execution.run_id
                    );
                }
                Ok(completion)
            }
            Err(e) => {
                core.notify_tasks_after_failed_write(&e, &txn.transfer, &txn.timer);
                if let Some((t, tm)) = new_tasks {
                    core.notify_tasks_after_failed_write(&e, t, tm);
                }
                if matches!(
                    e,
                    cadence_persistence::history_contract::PersistenceError::ShardOwnershipLost { .. }
                ) {
                    shard.close_shard(None);
                }
                if write_outcome_unknown(&e) {
                    shard.renew_range_after_unknown_write_error();
                }
                Err(to_history_error(e))
            }
        }
    }

    pub(super) fn finish_update(&self, completed: UpdateCompletion) {
        let UpdateCompletion {
            state,
            history_size,
            last_event_task_id,
        } = completed;
        state.finish_transaction(history_size, last_event_task_id);
        // Go execution/context.go updateWorkflowExecutionWithNew: every successful
        // mutation wakes history long polls, including close and continue-as-new.
        let info = state.get_execution_info();
        self.core
            .notify_history_event(crate::engine::runtime::HistoryNotification {
                domain_id: self.domain_id.clone(),
                workflow_id: self.execution.workflow_id.clone(),
                run_id: self.execution.run_id.clone(),
                last_first_event_id: state.get_last_first_event_id(),
                next_event_id: state.get_next_event_id(),
                previous_started_event_id: state.get_previous_started_event_id(),
                workflow_state: info.state,
                workflow_close_state: info.close_status,
                version_histories: state.get_version_histories().unwrap_or_default(),
            });
    }
}

#[async_trait]
impl ExecutionContext for EngineExecutionContext {
    fn as_any(&self) -> Option<&dyn std::any::Any> {
        Some(self)
    }
    fn get_execution(&self) -> WorkflowExecution {
        self.execution.clone()
    }
    fn get_workflow_execution(&self) -> Option<MutableStateRef> {
        self.state
            .lock()
            .unwrap()
            .clone()
            .map(|s| s as MutableStateRef)
    }
    async fn load_workflow_execution(&self) -> HResult<MutableStateRef> {
        Ok(self.load_state().await? as MutableStateRef)
    }
    async fn update_workflow_execution_tasks(&self, now: i64) -> HResult<()> {
        self.update_tasks(now).await
    }
    async fn update_workflow_execution_as_active(&self, now: i64) -> HResult<()> {
        self.update_as_active(now).await
    }
    fn clear(&self) {
        EngineExecutionContext::clear(self)
    }
}

struct CacheEntry<V> {
    lock: Arc<tokio::sync::Mutex<()>>,
    context: V,
    created: i64,
}

type Entry = CacheEntry<Arc<EngineExecutionContext>>;
type Key = (String, String, String);

fn is_pinned<V>(e: &CacheEntry<V>) -> bool {
    Arc::strong_count(&e.lock) > 1
}

struct Slot<V> {
    entry: Arc<CacheEntry<V>>,
    created_seq: u64,
    accessed: i64,
    access_seq: u64,
}

/// Cache map with access-order and creation-order indexes (Go lru.go keeps an
/// access-ordered list), so expiry and victim selection avoid full scans.
struct CacheMap<V> {
    map: HashMap<Key, Slot<V>>,
    by_created: BTreeMap<(i64, u64), Key>,
    by_access: BTreeMap<(i64, u64), Key>,
    seq: u64,
}

impl<V> CacheMap<V> {
    fn new() -> Self {
        Self {
            map: HashMap::new(),
            by_created: BTreeMap::new(),
            by_access: BTreeMap::new(),
            seq: 0,
        }
    }
    fn len(&self) -> usize {
        self.map.len()
    }
    fn contains_key(&self, key: &Key) -> bool {
        self.map.contains_key(key)
    }
    fn get(&self, key: &Key) -> Option<&Arc<CacheEntry<V>>> {
        self.map.get(key).map(|s| &s.entry)
    }
    #[cfg(test)]
    fn clear(&mut self) {
        self.map.clear();
        self.by_created.clear();
        self.by_access.clear();
    }
    fn remove(&mut self, key: &Key) {
        if let Some(s) = self.map.remove(key) {
            self.by_created.remove(&(s.entry.created, s.created_seq));
            self.by_access.remove(&(s.accessed, s.access_seq));
        }
    }
    fn insert(&mut self, key: Key, entry: Arc<CacheEntry<V>>, accessed: i64) {
        self.remove(&key);
        self.seq += 1;
        let seq = self.seq;
        self.by_created.insert((entry.created, seq), key.clone());
        self.by_access.insert((accessed, seq), key.clone());
        self.map.insert(
            key,
            Slot {
                entry,
                created_seq: seq,
                accessed,
                access_seq: seq,
            },
        );
    }
    /// Update-on-access: move the entry to the most recently used position.
    fn touch(&mut self, key: &Key, now: i64) {
        self.seq += 1;
        let seq = self.seq;
        if let Some(s) = self.map.get_mut(key) {
            self.by_access.remove(&(s.accessed, s.access_seq));
            s.accessed = now;
            s.access_seq = seq;
            self.by_access.insert((now, seq), key.clone());
        }
    }
}

/// Go LRU: expire only unpinned entries, then evict the least recently accessed
/// unpinned entry. Never invalidate a context held by a caller waiting on its lock.
fn make_cache_room<V>(entries: &mut CacheMap<V>, now: i64, ttl: i64, max: usize) -> bool {
    if ttl != 0 {
        let expired: Vec<Key> = entries
            .by_created
            .iter()
            .take_while(|((created, _), _)| now > created.saturating_add(ttl))
            .filter(|(_, k)| !is_pinned(&entries.map[*k].entry))
            .map(|(_, k)| k.clone())
            .collect();
        for k in expired {
            entries.remove(&k);
        }
    }
    while entries.len() >= max {
        let oldest = entries
            .by_access
            .values()
            .find(|k| !is_pinned(&entries.map[*k].entry))
            .cloned();
        let Some(oldest) = oldest else {
            return false;
        };
        entries.remove(&oldest);
    }
    true
}

#[cfg(test)]
mod evict_tests {
    use super::*;
    use std::sync::atomic::Ordering;

    fn key(n: &str) -> Key {
        ("d".into(), n.into(), "r".into())
    }
    fn entry(created: i64) -> Arc<CacheEntry<()>> {
        Arc::new(CacheEntry {
            lock: Arc::new(tokio::sync::Mutex::new(())),
            context: (),
            created,
        })
    }
    fn map(items: &[(&str, i64, i64)]) -> CacheMap<()> {
        let mut m = CacheMap::new();
        for (n, created, accessed) in items {
            m.insert(key(n), entry(*created), *accessed);
        }
        m
    }

    #[tokio::test]
    async fn eviction_respects_lru_ttl_and_pins() {
        let mut entries = map(&[("old", 0, 1), ("recent", 0, 3), ("pinned", 0, 0)]);
        let pin = entries.get(&key("pinned")).unwrap().lock.clone();
        assert!(make_cache_room(&mut entries, 5, 10, 3));
        assert!(!entries.contains_key(&key("old")));
        assert!(entries.contains_key(&key("recent")));
        assert!(make_cache_room(&mut entries, 11, 10, 3));
        assert_eq!(entries.len(), 1);
        assert!(!make_cache_room(&mut entries, 11, 10, 1));
        drop(pin);
        assert!(make_cache_room(&mut entries, 11, 10, 1));
        assert_eq!(entries.len(), 0);
    }

    #[test]
    fn eviction_order_follows_access_and_touch() {
        let mut entries = map(&[("a", 0, 1), ("b", 0, 2), ("c", 0, 3)]);
        entries.touch(&key("a"), 4);
        assert!(make_cache_room(&mut entries, 5, 0, 3));
        assert!(!entries.contains_key(&key("b")));
        assert!(make_cache_room(&mut entries, 5, 0, 2));
        assert!(!entries.contains_key(&key("c")));
        assert!(entries.contains_key(&key("a")));
        assert_eq!(entries.by_access.len(), entries.len());
        assert_eq!(entries.by_created.len(), entries.len());
    }

    #[test]
    fn eviction_ties_break_by_insertion_order() {
        let mut entries = map(&[("a", 0, 1), ("b", 0, 1)]);
        assert!(make_cache_room(&mut entries, 1, 0, 2));
        assert!(!entries.contains_key(&key("a")));
        assert!(entries.contains_key(&key("b")));
    }

    #[test]
    fn pinned_entries_are_skipped_for_eviction_and_expiry() {
        let mut entries = map(&[("a", 0, 1), ("b", 0, 2)]);
        let pin = entries.get(&key("a")).unwrap().lock.clone();
        assert!(make_cache_room(&mut entries, 1, 0, 2));
        assert!(entries.contains_key(&key("a")));
        assert!(!entries.contains_key(&key("b")));
        entries.insert(key("c"), entry(0), 3);
        // ttl expired: unpinned c removed, pinned a kept.
        assert!(make_cache_room(&mut entries, 100, 10, 5));
        assert!(entries.contains_key(&key("a")));
        assert!(!entries.contains_key(&key("c")));
        drop(pin);
    }

    #[test]
    fn ttl_boundary_and_zero_ttl() {
        let mut entries = map(&[("a", 0, 1)]);
        assert!(make_cache_room(&mut entries, 10, 10, 5));
        assert!(entries.contains_key(&key("a")));
        assert!(make_cache_room(&mut entries, 11, 10, 5));
        assert!(!entries.contains_key(&key("a")));
        let mut entries = map(&[("a", 0, 1)]);
        assert!(make_cache_room(&mut entries, i64::MAX, 0, 5));
        assert!(entries.contains_key(&key("a")));
    }

    #[test]
    fn full_of_pinned_entries_fails() {
        let mut entries = map(&[("a", 0, 1), ("b", 0, 2)]);
        let pins: Vec<_> = ["a", "b"]
            .iter()
            .map(|n| entries.get(&key(n)).unwrap().lock.clone())
            .collect();
        assert!(!make_cache_room(&mut entries, 1, 0, 2));
        assert_eq!(entries.len(), 2);
        drop(pins);
        assert!(make_cache_room(&mut entries, 1, 0, 2));
        assert_eq!(entries.len(), 1);
    }

    #[tokio::test]
    async fn release_after_error_clears_context_and_unpins() {
        use crate::wiring::assembly::real_engine_harness::{Harness, DOMAIN_ID};
        let h = Harness::build_with_config(
            |_| {},
            |config| {
                config.history_cache_max_size = Arc::new(|| 1);
            },
        );
        let a = WorkflowExecution {
            workflow_id: "a".into(),
            run_id: uuid::Uuid::new_v4().to_string(),
        };
        let b = WorkflowExecution {
            workflow_id: "b".into(),
            run_id: uuid::Uuid::new_v4().to_string(),
        };
        let (_, release) = h.cache.acquire(DOMAIN_ID, &a, false).await.unwrap();
        assert!(h.cache.acquire(DOMAIN_ID, &b, false).await.is_err());
        release(Some(&HistoryError::internal("boom")));
        let (_, release_b) = h.cache.acquire(DOMAIN_ID, &b, false).await.unwrap();
        release_b(None);
        assert_eq!(h.cache.entries.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn configured_cache_capacity_and_ttl_apply_to_real_contexts() {
        use crate::wiring::assembly::real_engine_harness::{Harness, DOMAIN_ID};
        let h = Harness::build_with_config(
            |_| {},
            |config| {
                config.history_cache_max_size = Arc::new(|| 2);
                config.history_cache_ttl = Arc::new(|| std::time::Duration::from_secs(1));
            },
        );
        let execution = |id: &str| WorkflowExecution {
            workflow_id: id.into(),
            run_id: uuid::Uuid::new_v4().to_string(),
        };
        let first = execution("first");
        let second = execution("second");
        let third = execution("third");
        let (original, release_first) = h.cache.acquire(DOMAIN_ID, &first, false).await.unwrap();
        let (_, release_second) = h.cache.acquire(DOMAIN_ID, &second, false).await.unwrap();
        assert!(h.cache.acquire(DOMAIN_ID, &third, false).await.is_err());
        assert_eq!(h.cache.entries.lock().unwrap().len(), 2);
        release_first(None);
        let (_, release_third) = h.cache.acquire(DOMAIN_ID, &third, false).await.unwrap();
        assert_eq!(h.cache.entries.lock().unwrap().len(), 2);
        release_second(None);
        release_third(None);
        let (replacement, release) = h.cache.acquire(DOMAIN_ID, &first, false).await.unwrap();
        assert!(!Arc::ptr_eq(&original, &replacement));
        release(None);
        h.clock.0.fetch_add(2_000_000_000, Ordering::Relaxed);
        let (expired, release) = h.cache.acquire(DOMAIN_ID, &first, false).await.unwrap();
        assert!(!Arc::ptr_eq(&replacement, &expired));
        release(None);
    }
}

/// Owns the workflow lock until explicit release or cancellation. A dropped
/// operation may have changed mutable state without committing it; discard that
/// state before another operation can acquire the lock.
struct ExecutionLease {
    context: Arc<EngineExecutionContext>,
    guard: Mutex<Option<OwnedMutexGuard<()>>>,
    force_clear: bool,
}

impl ExecutionLease {
    fn release(&self, failed: bool) {
        let mut slot = self.guard.lock().unwrap();
        if slot.is_some() {
            if failed || self.force_clear {
                self.context.clear();
            }
            drop(slot.take());
        }
    }
}

impl Drop for ExecutionLease {
    fn drop(&mut self) {
        let slot = self.guard.get_mut().unwrap();
        if slot.is_some() {
            self.context.clear();
            drop(slot.take());
        }
    }
}

/// Go `execution.cacheImpl`: contexts keyed by domain/workflow/run, each guarded
/// by a lock held until the returned `ReleaseFunc` is called.
pub struct EngineExecutionCache {
    core: Arc<EngineCore>,
    entries: Mutex<CacheMap<Arc<EngineExecutionContext>>>,
    config: Arc<crate::config::Config>,
}

impl EngineExecutionCache {
    pub(super) fn core(&self) -> Arc<EngineCore> {
        self.core.clone()
    }

    /// Test-only: drops every cached context so the next load reads persistence (Go cache miss).
    #[cfg(test)]
    pub fn clear_all_for_test(&self) {
        self.entries.lock().unwrap().clear();
    }

    pub fn new(core: Arc<EngineCore>, config: Arc<crate::config::Config>) -> Arc<Self> {
        Arc::new(Self {
            core,
            entries: Mutex::new(CacheMap::new()),
            config,
        })
    }

    /// Go `validateWorkflowExecutionInfo`: fills the current run id when empty.
    pub(super) async fn validate(
        &self,
        domain_id: &str,
        execution: &WorkflowExecution,
    ) -> HResult<WorkflowExecution> {
        if execution.workflow_id.is_empty() {
            return Err(HistoryError::bad_request(
                "Can't load workflow execution.  WorkflowId not set.",
            ));
        }
        let mut execution = execution.clone();
        if execution.run_id.is_empty() {
            let current = self
                .core
                .executions
                .get_current_execution(
                    self.core.shard.shard_id(),
                    domain_id.to_string(),
                    execution.workflow_id.clone(),
                )
                .await
                .map_err(to_history_error)?;
            execution.run_id = current.run_id;
        } else if uuid::Uuid::parse_str(&execution.run_id).is_err() {
            return Err(HistoryError::bad_request("RunId is not valid UUID."));
        }
        Ok(execution)
    }

    /// Go `cacheImpl.cacheMetricsScope`.
    fn cache_scope(&self, scope: &'static str) -> Arc<dyn MetricsScope> {
        use crate::task::deps::Tag;
        self.core.metrics.scope(
            scope,
            vec![
                Tag {
                    key: "cache_type",
                    value: "mutablestate".to_string(),
                },
                Tag {
                    key: "source_cluster",
                    value: "none".to_string(),
                },
                Tag {
                    key: "shard_id",
                    value: self.core.shard.shard_id().to_string(),
                },
            ],
        )
    }

    /// Go base LRU cache scope (`cache.New` options `MetricsScope`).
    fn lru_scope(&self) -> Arc<dyn MetricsScope> {
        use crate::task::deps::Tag;
        self.core.metrics.scope(
            "HistoryExecutionCacheScope",
            vec![
                Tag {
                    key: "cache_type",
                    value: "lru".to_string(),
                },
                Tag {
                    key: "source_cluster",
                    value: "none".to_string(),
                },
                Tag {
                    key: "shard_id",
                    value: self.core.shard.shard_id().to_string(),
                },
            ],
        )
    }

    /// Returns the entry and whether it was newly created (a cache miss).
    /// The returned lock Arc is cloned while the map mutex is held, which pins the entry against
    /// eviction (Go pins on Get/PutIfNotExist before taking the workflow lock).
    fn entry(
        &self,
        key: &Key,
        domain_id: &str,
        execution: &WorkflowExecution,
    ) -> HResult<(Arc<Entry>, Arc<tokio::sync::Mutex<()>>, bool)> {
        let lru = self.lru_scope();
        let mut entries = self.entries.lock().unwrap();
        let now = self.core.clock.now();
        let ttl = (self.config.history_cache_ttl)()
            .as_nanos()
            .min(i64::MAX as u128) as i64;
        if let Some(e) = entries.get(key).cloned() {
            if is_pinned(&e) || ttl == 0 || now <= e.created.saturating_add(ttl) {
                lru.inc_counter("BaseCacheHit");
                entries.touch(key, now);
                return Ok((e.clone(), e.lock.clone(), false));
            }
        }
        entries.remove(key);
        lru.inc_counter("BaseCacheMiss");
        let max_size = (self.config.history_cache_max_size)().max(1) as usize;
        let before = entries.len();
        if !make_cache_room(&mut entries, now, ttl, max_size) {
            lru.inc_counter("BaseCacheFullCounter");
            return Err(HistoryError::internal(
                "cache capacity is fully occupied with pinned elements",
            ));
        }
        lru.add_counter("BaseCacheEvictCounter", (before - entries.len()) as i64);
        let entry = Arc::new(Entry {
            lock: Arc::new(tokio::sync::Mutex::new(())),
            context: EngineExecutionContext::new(self.core.clone(), domain_id, execution),
            created: now,
        });
        let pin = entry.lock.clone();
        entries.insert(key.clone(), entry.clone(), now);
        lru.update_gauge("BaseCacheCount", entries.len() as f64);
        lru.update_gauge("BaseCacheCountLimitGauge", max_size as f64);
        Ok((entry, pin, true))
    }

    /// Go `getOrCreateWorkflowExecutionInternal` (execution already validated).
    pub async fn acquire(
        &self,
        domain_id: &str,
        execution: &WorkflowExecution,
        force_clear: bool,
    ) -> HResult<(Arc<EngineExecutionContext>, ReleaseFunc)> {
        self.acquire_in(
            "HistoryCacheGetOrCreateScope",
            domain_id,
            execution,
            force_clear,
        )
        .await
    }

    /// Go `getOrCreateWorkflowExecutionInternal` with the caller's metrics scope.
    async fn acquire_in(
        &self,
        scope: &'static str,
        domain_id: &str,
        execution: &WorkflowExecution,
        force_clear: bool,
    ) -> HResult<(Arc<EngineExecutionContext>, ReleaseFunc)> {
        let key = (
            domain_id.to_string(),
            execution.workflow_id.clone(),
            execution.run_id.clone(),
        );
        let (entry, pin, created) = self.entry(&key, domain_id, execution)?;
        if created {
            self.cache_scope(scope).inc_counter("CacheMissCounter");
        }
        let guard: OwnedMutexGuard<()> = pin.lock_owned().await;
        let context = entry.context.clone();
        let lease = ExecutionLease {
            context: context.clone(),
            guard: Mutex::new(Some(guard)),
            force_clear,
        };
        let release: ReleaseFunc = Arc::new(move |err: Option<&HistoryError>| {
            lease.release(err.is_some());
        });
        Ok((context, release))
    }

    /// Go `GetOrCreateWorkflowExecution` with the concrete context type.
    pub async fn get_or_create(
        &self,
        domain_id: &str,
        execution: &WorkflowExecution,
    ) -> HResult<(Arc<EngineExecutionContext>, ReleaseFunc)> {
        const SCOPE: &str = "HistoryCacheGetOrCreateScope";
        let metrics = self.cache_scope(SCOPE);
        metrics.inc_counter("CacheRequests");
        let start = std::time::Instant::now();
        let result = async {
            let execution = match self.validate(domain_id, execution).await {
                Ok(e) => e,
                Err(e) => {
                    metrics.inc_counter("CacheFailures");
                    return Err(e);
                }
            };
            self.acquire_in(SCOPE, domain_id, &execution, false).await
        }
        .await;
        metrics.record_timer("CacheLatency", start.elapsed());
        result
    }
}

#[async_trait]
impl ExecutionCache for EngineExecutionCache {
    async fn get_or_create_workflow_execution(
        &self,
        domain_id: &str,
        execution: &WorkflowExecution,
    ) -> HResult<(ExecutionContextRef, ReleaseFunc)> {
        let (context, release) = self.get_or_create(domain_id, execution).await?;
        Ok((context, release))
    }

    async fn get_and_create_workflow_execution(
        &self,
        domain_id: &str,
        execution: &WorkflowExecution,
    ) -> HResult<(ExecutionContextRef, ExecutionContextRef, ReleaseFunc, bool)> {
        const SCOPE: &str = "HistoryCacheGetAndCreateScope";
        let metrics = self.cache_scope(SCOPE);
        metrics.inc_counter("CacheRequests");
        let start = std::time::Instant::now();
        let _latency = scopeguard_timer(metrics.clone(), start);
        let execution = match self.validate(domain_id, execution).await {
            Ok(e) => e,
            Err(e) => {
                metrics.inc_counter("CacheFailures");
                return Err(e);
            }
        };
        let key = (
            domain_id.to_string(),
            execution.workflow_id.clone(),
            execution.run_id.clone(),
        );
        let hit = self.entries.lock().unwrap().contains_key(&key);
        // The context loaded from the DB is never cached (Go comment).
        let from_db: ExecutionContextRef =
            EngineExecutionContext::new(self.core.clone(), domain_id, &execution);
        if hit {
            let (cached, release) = self.acquire_in(SCOPE, domain_id, &execution, false).await?;
            Ok((cached, from_db, release, true))
        } else {
            metrics.inc_counter("CacheMissCounter");
            let noop: ReleaseFunc = Arc::new(|_| {});
            Ok((from_db.clone(), from_db, noop, false))
        }
    }

    async fn get_or_create_current_workflow_execution(
        &self,
        domain_id: &str,
        workflow_id: &str,
    ) -> HResult<ReleaseFunc> {
        // Empty run id is the key of the "current workflow" lock; always cleared on release.
        let execution = WorkflowExecution {
            workflow_id: workflow_id.to_string(),
            run_id: String::new(),
        };
        const SCOPE: &str = "HistoryCacheGetOrCreateCurrentScope";
        let metrics = self.cache_scope(SCOPE);
        metrics.inc_counter("CacheRequests");
        let start = std::time::Instant::now();
        let result = self.acquire_in(SCOPE, domain_id, &execution, true).await;
        metrics.record_timer("CacheLatency", start.elapsed());
        result.map(|(_, release)| release)
    }
}

/// Go `workflow.UpdateWithActionFunc` / `UpdateCurrentWithActionFunc`.
pub struct EngineWorkflowUpdater {
    cache: Arc<EngineExecutionCache>,
    core: Arc<EngineCore>,
}

impl EngineWorkflowUpdater {
    pub fn new(cache: Arc<EngineExecutionCache>, core: Arc<EngineCore>) -> Self {
        Self { cache, core }
    }

    /// Go `workflow.Load`: for an empty run id, follow the current-run pointer
    /// until the loaded run is running or current.
    async fn load_current(
        &self,
        domain_id: &str,
        workflow_id: &str,
    ) -> HResult<(
        Arc<EngineExecutionContext>,
        Arc<EngineMutableState>,
        ReleaseFunc,
    )> {
        for _ in 0..CONDITIONAL_RETRY_COUNT {
            let (context, release) = self
                .cache
                .get_or_create(
                    domain_id,
                    &WorkflowExecution {
                        workflow_id: workflow_id.to_string(),
                        ..Default::default()
                    },
                )
                .await?;
            let state = match context.load_state().await {
                Ok(s) => s,
                Err(e) => {
                    release(Some(&e));
                    return Err(e);
                }
            };
            use crate::engine::deps::MutableState;
            if state.is_workflow_execution_running() {
                return Ok((context, state, release));
            }
            let current = self
                .core
                .executions
                .get_current_execution(
                    self.core.shard.shard_id(),
                    domain_id.to_string(),
                    workflow_id.to_string(),
                )
                .await;
            match current {
                Err(e) => {
                    let e = to_history_error(e);
                    release(Some(&e));
                    return Err(e);
                }
                Ok(c) if c.run_id == context.get_execution().run_id => {
                    return Ok((context, state, release))
                }
                Ok(_) => release(None),
            }
        }
        Err(HistoryError::internal(
            "unable to locate current workflow execution",
        ))
    }

    /// Go `updateHelper`.
    async fn update_helper<'a>(
        &self,
        context: &Arc<EngineExecutionContext>,
        now: i64,
        action: &UpdateFn<'a>,
    ) -> HResult<()> {
        use crate::engine::deps::MutableState;
        for attempt in 0..CONDITIONAL_RETRY_COUNT {
            let state = context.load_state().await?;
            let ctx_ref: ExecutionContextRef = context.clone();
            let post = match action(ctx_ref, state.clone() as MutableStateRef).await {
                Ok(p) => p,
                Err(HistoryError::StaleState) => {
                    context.clear();
                    if attempt != CONDITIONAL_RETRY_COUNT - 1 {
                        context.load_state().await?;
                    }
                    continue;
                }
                Err(e) => return Err(e),
            };
            let UpdateAction {
                noop,
                create_decision,
            } = post;
            if noop {
                return Ok(());
            }
            if create_decision && !state.has_pending_decision() {
                state.add_decision_task_scheduled(false)?;
            }
            match context.update_as_active(now).await {
                Err(HistoryError::DuplicateRequest { .. }) => return Ok(()),
                Err(e) if e.is_conflict_error() => {
                    if attempt != CONDITIONAL_RETRY_COUNT - 1 {
                        context.clear();
                        context.load_state().await?;
                    }
                    continue;
                }
                other => return other,
            }
        }
        Err(HistoryError::MaxAttemptsExceeded)
    }
}

#[async_trait]
impl WorkflowUpdater for EngineWorkflowUpdater {
    async fn update<'a>(
        &self,
        domain_id: &str,
        execution: &WorkflowExecution,
        current: bool,
        now: i64,
        action: UpdateFn<'a>,
    ) -> HResult<()> {
        let (context, release) = if current {
            // Go returns nil when the domain name cannot be resolved.
            if self.core.domains.get_domain_name(domain_id).is_err() {
                return Ok(());
            }
            if execution.run_id.is_empty() {
                let (c, _s, r) = self.load_current(domain_id, &execution.workflow_id).await?;
                (c, r)
            } else {
                let (c, r) = self.cache.get_or_create(domain_id, execution).await?;
                if let Err(e) = c.load_state().await {
                    r(Some(&e));
                    return Err(e);
                }
                (c, r)
            }
        } else {
            let (c, r) = self.cache.get_or_create(domain_id, execution).await?;
            if let Err(e) = c.load_state().await {
                r(Some(&e));
                return Err(e);
            }
            (c, r)
        };
        let result = self.update_helper(&context, now, &action).await;
        release(result.as_ref().err());
        result
    }
}

/// Records `CacheLatency` when dropped (Go `defer sw.Stop()`).
struct LatencyGuard(Arc<dyn MetricsScope>, std::time::Instant);
impl Drop for LatencyGuard {
    fn drop(&mut self) {
        self.0.record_timer("CacheLatency", self.1.elapsed());
    }
}
fn scopeguard_timer(scope: Arc<dyn MetricsScope>, start: std::time::Instant) -> LatencyGuard {
    LatencyGuard(scope, start)
}

#[cfg(test)]
mod notify_tests {
    use super::*;

    /// Go `isNotifyTaskNeeded`: ambiguous errors notify (with `PersistenceError`),
    /// definitive failures and duplicate requests do not.
    #[test]
    fn notify_needed_matches_go() {
        assert!(notify_needed_on_error(&pc::PersistenceError::Timeout(
            "t".into()
        )));
        assert!(!notify_needed_on_error(
            &pc::PersistenceError::ShardOwnershipLost {
                shard_id: 1,
                expected_range_id: 1,
                actual_range_id: 2,
            }
        ));
        assert!(!notify_needed_on_error(
            &pc::PersistenceError::ConditionFailed("x".into())
        ));
    }
}

#[cfg(test)]
mod range_renew_tests {
    use super::*;

    /// Go returns `ctx.Err()` before the error switch: an expired caller deadline never renews the range,
    /// while a write timeout (unknown outcome) still does.
    #[test]
    fn expired_caller_deadline_does_not_renew_range() {
        assert!(!write_outcome_unknown(
            &pc::PersistenceError::CallerDeadlineExpired
        ));
        assert!(!notify_needed_on_error(
            &pc::PersistenceError::CallerDeadlineExpired
        ));
        assert!(write_outcome_unknown(&pc::PersistenceError::Timeout(
            "t".into()
        )));
    }
}
