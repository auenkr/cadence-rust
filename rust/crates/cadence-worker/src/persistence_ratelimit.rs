//! Worker persistence rate limiting.
//!
//! Go: `common/resource/resource_impl.go` builds the persistence factory with
//! `permember.PerMember(service, worker.persistenceGlobalMaxQPS,
//! worker.persistenceMaxQPS, membershipResolver)`; `client/factory.go`
//! `buildRatelimiters` creates one `quotas.NewDynamicRateLimiter` per datastore
//! (only when the RPS is > 0 at construction) and `wrappers/ratelimited`
//! rejects every manager call with `ErrPersistenceLimitExceeded`
//! (`ServiceBusyError "Persistence Max QPS Reached."`) when `Allow()` is false.
//! The caller-bypass list (`system.rateLimiterBypassCallerTypes`, default empty)
//! cannot match: worker persistence contexts carry no caller type.
use std::sync::{Arc, Mutex};
use std::time::Instant;

use async_trait::async_trait;
use cadence_common::rate_limiter::RateLimiter;
use cadence_persistence::history_contract::*;
use cadence_persistence::history_reader::{
    CurrentExecutionRow, HistoryNodeRow, HistoryNodeStore, HistoryReadError,
};
use cadence_persistence::matching_domain_metadata::*;
use cadence_persistence::matching_task_store::{
    AllocatedTask, BackendErrorKind, ListTaskListPage, MatchingTaskStore, MatchingTaskStoreError,
    OrphanTask, TaskListKey, TaskListPageToken, TaskListRecord,
};
type TResult<T> = std::result::Result<T, MatchingTaskStoreError>;

pub const LIMIT_EXCEEDED: &str = "Persistence Max QPS Reached.";
const TTL_NANOS: i64 = 5_000_000_000;
const MIN_BURST: i64 = 1;

/// Go `permember.PerMember`.
pub fn per_member(global_rps: f64, instance_rps: f64, members: Result<usize, ()>) -> f64 {
    if global_rps <= 0.0 {
        return instance_rps;
    }
    match members {
        Ok(n) if n >= 1 => (global_rps / n as f64).max(1.0).min(instance_rps),
        _ => instance_rps,
    }
}

type RpsFn = Arc<dyn Fn() -> f64 + Send + Sync>;
type Clock = Arc<dyn Fn() -> i64 + Send + Sync>;

/// Go `quotas.DynamicRateLimiter` (ttl 5s, minBurst 1; rps 0 => burst 0).
pub struct DynamicLimiter {
    rps: RpsFn,
    clock: Clock,
    state: Mutex<(RateLimiter, i64)>,
}

fn limit_and_burst(rps: f64) -> (f64, i64) {
    let burst = if rps == 0.0 {
        0
    } else {
        (rps.ceil() as i64).max(MIN_BURST)
    };
    (rps, burst)
}

impl DynamicLimiter {
    pub fn new(rps: RpsFn, clock: Clock) -> Self {
        let (limit, burst) = limit_and_burst(rps());
        let now = clock();
        Self {
            rps,
            clock,
            state: Mutex::new((RateLimiter::new(limit, burst), now)),
        }
    }

    /// Go `DynamicRateLimiter.Allow`.
    pub fn allow(&self) -> bool {
        let now = (self.clock)();
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if now > st.1 + TTL_NANOS - 1 {
            st.1 = now;
            let (limit, burst) = limit_and_burst((self.rps)());
            st.0.set_limit_and_burst(limit, burst);
        }
        st.0.allow(now)
    }
}

/// Build one limiter for the service's default store. Go only wraps the
/// managers when the effective rate is positive at construction.
pub(crate) fn new_limiter(rps: RpsFn) -> Option<Arc<DynamicLimiter>> {
    if rps() <= 0.0 {
        return None;
    }
    let start = Instant::now();
    let clock: Clock = Arc::new(move || start.elapsed().as_nanos() as i64 + 1);
    Some(Arc::new(DynamicLimiter::new(rps, clock)))
}

#[derive(Clone)]
pub struct Gate(pub Option<Arc<DynamicLimiter>>);

impl Gate {
    fn ok(&self) -> bool {
        self.0.as_ref().is_none_or(|l| l.allow())
    }
    fn busy_s(&self) -> Result<(), String> {
        if self.ok() {
            Ok(())
        } else {
            Err(LIMIT_EXCEEDED.into())
        }
    }
    fn busy_p(&self) -> Result<(), PersistenceError> {
        if self.ok() {
            Ok(())
        } else {
            Err(PersistenceError::ServiceBusy(LIMIT_EXCEEDED.into()))
        }
    }
    fn busy_t(&self) -> Result<(), MatchingTaskStoreError> {
        if self.ok() {
            Ok(())
        } else {
            Err(MatchingTaskStoreError::Backend {
                kind: BackendErrorKind::Throttled,
                message: LIMIT_EXCEEDED.into(),
            })
        }
    }
    fn busy_h(&self) -> Result<(), HistoryReadError> {
        if self.ok() {
            Ok(())
        } else {
            Err(HistoryReadError::ServiceBusy(LIMIT_EXCEEDED.into()))
        }
    }
}

// ---- ExecutionManager ----
pub struct LimitedExecutions {
    pub inner: Arc<dyn GoExecutionStore>,
    pub gate: Gate,
}

macro_rules! px {
    ($tr:ident for $ty:ident { $($name:ident($($a:ident: $t:ty),*) -> $r:ty;)* }) => {
        #[async_trait]
        impl $tr for $ty {$(
            async fn $name(&self, $($a: $t),*) -> Result<$r, PersistenceError> {
                self.gate.busy_p()?;
                self.inner.$name($($a),*).await
            }
        )*}
    };
}

px! {
    GoExecutionStore for LimitedExecutions {
        create_workflow_execution(request: CreateWorkflowExecutionRequest) -> CurrentExecution;
        get_workflow_execution(shard_id: i32, domain_id: String, workflow_id: String, run_id: String, range_id: i64) -> WorkflowSnapshot;
        update_workflow_execution(request: UpdateWorkflowExecutionRequest) -> ();
        conflict_resolve_workflow_execution(request: ConflictResolveWorkflowExecutionRequest) -> ();
        delete_workflow_execution(shard_id: i32, domain_id: String, workflow_id: String, run_id: String) -> ();
        delete_current_workflow_execution(shard_id: i32, domain_id: String, workflow_id: String, run_id: String) -> ();
        get_current_execution(shard_id: i32, domain_id: String, workflow_id: String) -> CurrentExecution;
        is_workflow_execution_exists(shard_id: i32, domain_id: String, workflow_id: String, run_id: String) -> bool;
        list_concrete_executions(filter: ExecutionListFilter) -> ExecutionPage;
        list_current_executions(filter: ExecutionListFilter) -> ExecutionPage;
        create_transfer_tasks(shard_id: i32, tasks: Vec<TransferTask>) -> ();
        get_transfer_tasks(shard_id: i32, min_id: i64, max_id: i64, batch_size: i32) -> Vec<TransferTask>;
        complete_transfer_task(shard_id: i32, task_id: i64) -> ();
        create_failover_marker_tasks(shard_id: i32, tasks: Vec<Task>) -> ();
        create_history_tasks(request: CreateHistoryTasksRequest) -> ();
        create_timer_tasks(shard_id: i32, tasks: Vec<TimerTask>) -> ();
        select_timer_tasks(shard_id: i32, min_timestamp: i64, max_timestamp: i64, batch_size: i32) -> Vec<TimerTask>;
        select_timer_tasks_page(shard_id: i32, min_timestamp: i64, max_timestamp: i64, batch_size: i32, next_page_token: Vec<u8>) -> (Vec<TimerTask>, Vec<u8>);
        complete_timer_task(shard_id: i32, visibility_timestamp: i64, task_id: i64) -> ();
        select_workflow_timer_tasks(request: SelectWorkflowTimerTasksRequest) -> Vec<HistoryTaskKey>;
        create_replication_tasks(shard_id: i32, tasks: Vec<ReplicationTask>) -> ();
        get_replication_tasks(shard_id: i32, min_id: i64, max_id: i64, batch_size: i32) -> Vec<ReplicationTask>;
        complete_replication_task(shard_id: i32, task_id: i64) -> ();
        get_replication_dlq_size(shard_id: i32, source_cluster: String) -> i64;
        delete_replication_task_from_dlq(shard_id: i32, source_cluster: String, task_id: i64) -> ();
        put_replication_task_to_dlq(shard_id: i32, source_cluster: String, task: ReplicationTask) -> ();
        get_replication_tasks_from_dlq(source_cluster: String, min_id: i64, max_id: i64, batch_size: i32) -> Vec<ReplicationTask>;
        range_delete_replication_tasks_from_dlq(source_cluster: String, inclusive_max_id: i64, page_size: i32) -> u64;
        create_cross_cluster_tasks(shard_id: i32, tasks: Vec<CrossClusterTask>) -> ();
        get_cross_cluster_tasks(shard_id: i32, min_id: i64, max_id: i64, batch_size: i32) -> Vec<CrossClusterTask>;
        complete_cross_cluster_task(shard_id: i32, task_id: i64) -> ();
        create_replication_tasks_from_dlq(source_cluster: String, tasks: Vec<ReplicationTask>) -> ();
        get_history_tasks(range: TaskRange, category: HistoryTaskCategory) -> Vec<Task>;
        complete_history_task(shard_id: i32, category: HistoryTaskCategory, task_id: i64) -> ();
        range_complete_history_tasks(range: TaskRange, category: HistoryTaskCategory) -> u64;
        get_replication_dlq_page(request: cadence_persistence::history_task_sql::ReplicationDlqQuery) -> cadence_persistence::history_task_sql::ReplicationDlqPage;
        range_delete_replication_dlq_page(shard_id: i32, source_cluster: String, inclusive_min_id: i64, exclusive_max_id: i64, page_size: i32) -> u64;
        get_history_task_page(request: cadence_persistence::history_task_sql::HistoryTaskQuery) -> cadence_persistence::history_task_sql::HistoryTaskPage;
        complete_history_task_batch(shard_id: i32, category: HistoryTaskCategory, keys: Vec<(i64, i64)>) -> ();
        range_complete_history_task_page(request: cadence_persistence::history_task_sql::HistoryTaskQuery) -> u64;
        create_failover_markers_with_range(shard_id: i32, range_id: i64, markers: Vec<Task>) -> ();
        get_active_cluster_selection_policy(shard_id: i32, domain_id: String, workflow_id: String, run_id: String) -> Option<DataBlob>;
        delete_active_cluster_selection_policy(shard_id: i32, domain_id: String, workflow_id: String, run_id: String) -> ();
    }
}

// ---- HistoryManager (v2) ----
pub struct LimitedHistory {
    pub inner: Arc<dyn GoHistoryV2Store>,
    pub gate: Gate,
}

px! {
    GoHistoryV2Store for LimitedHistory {
        append_history_nodes(request: HistoryBranchRequest) -> ();
        read_history_branch(request: HistoryBranchRequest) -> HistoryBranchPage;
        fork_history_branch(request: HistoryBranchRequest, fork_node_id: i64, new_branch_id: String) -> HistoryBranchRequest;
        delete_history_branch(request: HistoryBranchRequest) -> ();
        get_history_tree(request: HistoryBranchRequest) -> Vec<HistoryTreeBranch>;
        get_all_history_tree_branches(shard_id: i32, page_size: i32, next_page_token: Vec<u8>) -> HistoryTreePage;
    }
}

// ---- history node reads ----
#[derive(Debug)]
pub struct LimitedNodes {
    pub inner: Arc<dyn HistoryNodeStore>,
    pub gate: Gate,
}

impl std::fmt::Debug for Gate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Gate")
    }
}

impl HistoryNodeStore for LimitedNodes {
    fn select_page(
        &self,
        shard_id: i32,
        tree_id: [u8; 16],
        branch_id: [u8; 16],
        min_node: i64,
        max_node: i64,
        limit: i64,
        token: Option<&[u8]>,
    ) -> Result<(Vec<HistoryNodeRow>, Option<Vec<u8>>), HistoryReadError> {
        self.gate.busy_h()?;
        self.inner.select_page(
            shard_id, tree_id, branch_id, min_node, max_node, limit, token,
        )
    }
    fn select_nodes(
        &self,
        shard_id: i32,
        tree_id: [u8; 16],
        branch_id: [u8; 16],
        min_node: i64,
        max_node: i64,
        limit: i64,
    ) -> Result<Vec<HistoryNodeRow>, HistoryReadError> {
        self.gate.busy_h()?;
        self.inner
            .select_nodes(shard_id, tree_id, branch_id, min_node, max_node, limit)
    }
    fn select_current_execution(
        &self,
        shard_id: i32,
        domain_id: [u8; 16],
        workflow_id: &str,
    ) -> Result<Option<CurrentExecutionRow>, HistoryReadError> {
        self.gate.busy_h()?;
        self.inner
            .select_current_execution(shard_id, domain_id, workflow_id)
    }
    fn select_active_cluster_policy(
        &self,
        shard_id: i32,
        domain_id: [u8; 16],
        workflow_id: &str,
        run_id: [u8; 16],
    ) -> Result<Option<(Vec<u8>, String)>, HistoryReadError> {
        self.gate.busy_h()?;
        self.inner
            .select_active_cluster_policy(shard_id, domain_id, workflow_id, run_id)
    }
}

// ---- TaskManager (+ ConfigStore) ----
pub struct LimitedTasks {
    pub inner: Arc<dyn MatchingTaskStore>,
    pub gate: Gate,
}

impl MatchingTaskStore for LimitedTasks {
    fn fetch_latest_config(
        &self,
        row_type: i32,
    ) -> Result<Option<cadence_persistence::config_store::ConfigStoreRow>, String> {
        self.gate.busy_s()?;
        self.inner.fetch_latest_config(row_type)
    }
    fn insert_config(
        &self,
        row_type: i32,
        row: &cadence_persistence::config_store::ConfigStoreRow,
    ) -> Result<(), cadence_persistence::config_store::ConfigWriteError> {
        if let Err(e) = self.gate.busy_s() {
            return Err(cadence_persistence::config_store::ConfigWriteError::Other(
                e,
            ));
        }
        self.inner.insert_config(row_type, row)
    }
    fn get_task_list(&self, key: &TaskListKey) -> TResult<TaskListRecord> {
        self.gate.busy_t()?;
        self.inner.get_task_list(key)
    }
    fn lease(
        &self,
        key: &TaskListKey,
        kind: i16,
        previous_range: i64,
        now_nanos: i64,
    ) -> TResult<TaskListRecord> {
        self.gate.busy_t()?;
        self.inner.lease(key, kind, previous_range, now_nanos)
    }
    fn update_task_list(
        &self,
        key: &TaskListKey,
        range: i64,
        data: cadence_persistence::matching_blob::TaskListData,
        now_nanos: i64,
    ) -> TResult<()> {
        self.gate.busy_t()?;
        self.inner.update_task_list(key, range, data, now_nanos)
    }
    fn create_tasks_with_domains(
        &self,
        key: &TaskListKey,
        range: i64,
        now_nanos: i64,
        tasks: &[(uuid::Uuid, &AllocatedTask)],
    ) -> TResult<()> {
        self.gate.busy_t()?;
        self.inner
            .create_tasks_with_domains(key, range, now_nanos, tasks)
    }
    fn get_tasks(
        &self,
        key: &TaskListKey,
        read_level: i64,
        max_read_level: i64,
        batch_size: i64,
    ) -> TResult<Vec<AllocatedTask>> {
        self.gate.busy_t()?;
        self.inner
            .get_tasks(key, read_level, max_read_level, batch_size)
    }
    fn task_list_size(&self, key: &TaskListKey, ack_level: i64) -> TResult<i64> {
        self.gate.busy_t()?;
        self.inner.task_list_size(key, ack_level)
    }
    fn complete_task(&self, key: &TaskListKey, task_id: i64) -> TResult<()> {
        self.gate.busy_t()?;
        self.inner.complete_task(key, task_id)
    }
    fn complete_tasks_less_than(
        &self,
        key: &TaskListKey,
        inclusive_task_id: i64,
        limit: i64,
    ) -> TResult<usize> {
        self.gate.busy_t()?;
        self.inner
            .complete_tasks_less_than(key, inclusive_task_id, limit)
    }
    fn delete_task_list(&self, key: &TaskListKey, range: i64) -> TResult<()> {
        self.gate.busy_t()?;
        self.inner.delete_task_list(key, range)
    }
    fn list_task_list(
        &self,
        page_size: usize,
        token: Option<&TaskListPageToken>,
    ) -> TResult<ListTaskListPage> {
        self.gate.busy_t()?;
        self.inner.list_task_list(page_size, token)
    }
    fn get_orphan_tasks(&self, limit: i64) -> TResult<Vec<OrphanTask>> {
        self.gate.busy_t()?;
        self.inner.get_orphan_tasks(limit)
    }
}

// ---- DomainManager (+ domain replication queue) ----
#[derive(Debug)]
pub struct LimitedDomains {
    pub inner: Arc<dyn DomainMetadataPersistence>,
    pub gate: Gate,
}

macro_rules! ds {
    ($($name:ident($($a:ident: $t:ty),*) -> $r:ty;)*) => {$(
        fn $name(&self, $($a: $t),*) -> Result<$r, String> {
            self.gate.busy_s()?;
            self.inner.$name($($a),*)
        }
    )*};
}

impl DomainMetadataPersistence for LimitedDomains {
    ds! {
        metadata_version() -> i64;
        get_domain(name: Option<&str>, id: Option<&str>) -> MatchingDomainMetadata;
        list_domains(page_size: i32, page_token: Option<&[u8]>) -> MatchingDomainPage;
        create_domain(metadata: &MatchingDomainMetadata, expected_version: i64) -> ();
        update_domain(metadata: &MatchingDomainMetadata, expected_version: i64) -> ();
        delete_domain(id: &str) -> ();
        enqueue_domain_replication_message(payload: Vec<u8>) -> i64;
        enqueue_domain_replication_dlq_message(payload: Vec<u8>) -> i64;
        read_domain_replication_messages(last_message_id: i64, max_count: usize) -> Vec<DomainReplicationQueueMessage>;
        delete_domain_replication_messages_before(message_id: i64) -> ();
        get_domain_replication_ack_levels() -> std::collections::HashMap<String, i64>;
        update_domain_replication_ack_level(cluster_name: String, message_id: i64) -> ();
        read_domain_replication_dlq(first_message_id: i64, last_message_id: i64, max_count: usize) -> Vec<DomainReplicationDlqMessage>;
        read_domain_replication_dlq_page(first_message_id: i64, last_message_id: i64, page_size: usize, page_token: &[u8]) -> (Vec<DomainReplicationDlqMessage>, Vec<u8>);
        delete_domain_replication_dlq_range(first_message_id: i64, last_message_id: i64) -> ();
        domain_replication_dlq_size() -> i64;
        get_domain_replication_dlq_ack_levels() -> std::collections::HashMap<String, i64>;
        update_domain_replication_dlq_ack_level(cluster_name: String, message_id: i64) -> ();
        get_domain_audit_logs(domain_id: &str, operation_type: i32, page_size: usize, page_token: Option<&[u8]>) -> cadence_persistence::domain_audit::DomainAuditLogPage;
    }
    fn delete_domain_replication_messages_before_typed(
        &self,
        message_id: i64,
    ) -> Result<(), PersistenceError> {
        self.gate.busy_p()?;
        self.inner
            .delete_domain_replication_messages_before_typed(message_id)
    }

    fn get_domain_replication_ack_levels_typed(
        &self,
    ) -> Result<std::collections::HashMap<String, i64>, PersistenceError> {
        self.gate.busy_p()?;
        self.inner.get_domain_replication_ack_levels_typed()
    }

    fn enqueue_domain_replication_dlq_message_typed(
        &self,
        payload: Vec<u8>,
    ) -> Result<i64, PersistenceError> {
        self.gate.busy_p()?;
        self.inner
            .enqueue_domain_replication_dlq_message_typed(payload)
    }

    fn get_domain_typed(
        &self,
        name: Option<&str>,
        id: Option<&str>,
    ) -> Result<MatchingDomainMetadata, DomainReadError> {
        self.gate.busy_s().map_err(DomainReadError::Other)?;
        self.inner.get_domain_typed(name, id)
    }
    fn supports_domain_audit_log(&self) -> bool {
        self.inner.supports_domain_audit_log()
    }
    fn create_domain_audit_log(
        &self,
        log: &cadence_persistence::domain_audit::DomainAuditLog,
        ttl_seconds: i32,
    ) -> Result<(), String> {
        self.gate.busy_s()?;
        self.inner.create_domain_audit_log(log, ttl_seconds)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicI64, Ordering};

    #[test]
    fn per_member_matches_go() {
        assert_eq!(per_member(0.0, 500.0, Ok(4)), 500.0);
        assert_eq!(per_member(1000.0, 500.0, Err(())), 500.0);
        assert_eq!(per_member(1000.0, 500.0, Ok(0)), 500.0);
        assert_eq!(per_member(1000.0, 500.0, Ok(4)), 250.0);
        assert_eq!(per_member(1000.0, 100.0, Ok(4)), 100.0);
        assert_eq!(per_member(2.0, 500.0, Ok(10)), 1.0);
    }

    #[test]
    fn dynamic_limiter_rejects_after_burst_and_refreshes() {
        let now = Arc::new(AtomicI64::new(1));
        let rps = Arc::new(Mutex::new(2.0f64));
        let (n, r) = (now.clone(), rps.clone());
        let lim = DynamicLimiter::new(
            Arc::new(move || *r.lock().unwrap()),
            Arc::new(move || n.load(Ordering::SeqCst)),
        );
        assert!(lim.allow());
        assert!(lim.allow());
        assert!(!lim.allow());
        // after the 5s ttl the new rps (0 => burst 0) is applied: everything is rejected
        *rps.lock().unwrap() = 0.0;
        now.store(6_000_000_000, Ordering::SeqCst);
        assert!(!lim.allow());
    }

    #[test]
    fn gate_returns_go_service_busy() {
        let lim = Arc::new(DynamicLimiter::new(Arc::new(|| 1.0), Arc::new(|| 1)));
        let gate = Gate(Some(lim));
        assert!(gate.busy_p().is_ok());
        match gate.busy_p() {
            Err(PersistenceError::ServiceBusy(m)) => assert_eq!(m, "Persistence Max QPS Reached."),
            other => panic!("{other:?}"),
        }
        assert!(Gate(None).busy_p().is_ok());
    }
}
