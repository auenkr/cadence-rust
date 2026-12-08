//! Go `common/reconciliation/fetcher` plus the shard-bound `persistence.Retryer`
//! the fetchers and invariants use.
use std::sync::Arc;
use std::time::Duration;

use cadence_api::service_types::HistoryEvent;
use cadence_common::{ExponentialRetryPolicy, Retrier};
use cadence_persistence::history_contract::{
    CurrentExecution as PCurrentExecution, ExecutionListFilter, ExecutionPage, GoExecutionStore,
    PersistenceError, TimerTask, WorkflowSnapshot,
};
use cadence_persistence::history_reader::{
    HistoryNodeStore, HistoryReadError, ReadHistoryBranchRequest, ReadHistoryBranchResponse,
};

use crate::sdk::activity::ActivityContext;

use super::entity::{ConcreteExecution, CurrentExecution, Execution, Timer};

/// Go `persistence.TaskTypeUserTimer`.
pub const TASK_TYPE_USER_TIMER: i32 = 2;
/// Go Cassandra `permanentRunID`, the primary key of a current execution row.
const CURRENT_EXECUTION_ROW_RUN_ID: &str = "30000000-0000-f000-f000-000000000001";

/// Go `fetcher.ExecutionRequest`.
#[derive(Debug, Clone, Default)]
pub struct ExecutionRequest {
    pub domain_id: String,
    pub workflow_id: String,
    pub run_id: String,
    pub domain_name: String,
}

/// Go `persistence.NewPersistenceRetryer` bound to one shard
/// (`CreatePersistenceRetryPolicy`: 50ms initial, 10s max interval, 30s
/// expiration; transient errors only).
#[derive(Clone)]
pub struct Retryer {
    shard_id: i32,
    exec: Arc<dyn GoExecutionStore>,
    history: Option<Arc<dyn HistoryNodeStore>>,
    activity: Option<ActivityContext>,
}

fn is_transient(e: &PersistenceError) -> bool {
    matches!(
        e,
        PersistenceError::ServiceBusy(_)
            | PersistenceError::Timeout(_)
            | PersistenceError::Internal(_)
            | PersistenceError::DbUnavailable(_)
    )
}

pub(crate) fn persistence_error_text(error: &PersistenceError) -> String {
    match error {
        PersistenceError::ConditionFailed(message)
        | PersistenceError::CurrentWorkflowConditionFailed(message)
        | PersistenceError::WorkflowAlreadyStarted { message, .. }
        | PersistenceError::EntityNotExists(message)
        | PersistenceError::AlreadyExists(message)
        | PersistenceError::InvalidPersistenceRequest(message)
        | PersistenceError::InternalDataInconsistency(message)
        | PersistenceError::InvalidArgument(message)
        | PersistenceError::Timeout(message)
        | PersistenceError::DbUnavailable(message)
        | PersistenceError::ServiceBusy(message)
        | PersistenceError::Internal(message)
        | PersistenceError::TransactionSizeLimit(message) => message.clone(),
        PersistenceError::CallerDeadlineExpired => "context deadline exceeded".into(),
        PersistenceError::DuplicateRequest { run_id, .. } => {
            format!("Request has already been applied to runID: {run_id}")
        }
        other => other.to_string(),
    }
}

async fn activity_done(activity: Option<&ActivityContext>) -> &'static str {
    match activity {
        Some(ctx) => ctx.done().await,
        None => std::future::pending().await,
    }
}

async fn retry_if<T, E, F, Fut>(
    mut op: F,
    is_transient: impl Fn(&E) -> bool,
    is_throttled: impl Fn(&E) -> bool,
    cancelled: impl std::future::Future<Output = E>,
) -> Result<T, E>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, E>>,
{
    let start = tokio::time::Instant::now();
    let mut retry = Retrier::new(
        ExponentialRetryPolicy::new(Duration::from_millis(50))
            .with_maximum_interval(Duration::from_secs(10))
            .with_expiration_interval(Duration::from_secs(30)),
    );
    let mut throttle = Retrier::new(
        ExponentialRetryPolicy::new(Duration::from_secs(1))
            .with_maximum_interval(Duration::from_secs(10))
            .with_expiration_interval(Duration::ZERO),
    );
    let mut previous_error = None;
    tokio::pin!(cancelled);
    loop {
        let attempt = tokio::select! {
            biased;
            error = &mut cancelled => return Err(previous_error.unwrap_or(error)),
            result = async { op().await } => result,
        };
        let error = match attempt {
            Ok(value) => return Ok(value),
            Err(error) => error,
        };
        if !is_transient(&error) {
            return Err(previous_error.unwrap_or(error));
        }
        let elapsed = start.elapsed();
        let Some(mut delay) = retry.next_backoff_at(&mut rand::thread_rng(), elapsed) else {
            return Err(previous_error.unwrap_or(error));
        };
        if is_throttled(&error) {
            if let Some(throttle_delay) = throttle.next_backoff_at(&mut rand::thread_rng(), elapsed)
            {
                delay = delay.max(throttle_delay);
            }
        }
        tokio::select! {
            biased;
            _ = &mut cancelled => return Err(previous_error.unwrap_or(error)),
            () = tokio::time::sleep(delay) => {}
        }
        previous_error = Some(error);
    }
}

impl Retryer {
    pub fn new(
        shard_id: i32,
        exec: Arc<dyn GoExecutionStore>,
        history: Option<Arc<dyn HistoryNodeStore>>,
    ) -> Self {
        Self {
            shard_id,
            exec,
            history,
            activity: None,
        }
    }

    pub fn with_activity(mut self, activity: &ActivityContext) -> Self {
        self.activity = Some(activity.clone());
        self
    }

    /// The stale-workflow history probes have their own five-second context.
    pub fn without_activity(&self) -> Self {
        Self {
            activity: None,
            ..self.clone()
        }
    }

    pub fn context_error(&self) -> Option<&'static str> {
        self.activity
            .as_ref()
            .and_then(ActivityContext::context_error)
    }

    async fn retry<T, F, Fut>(&self, op: F) -> Result<T, PersistenceError>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = Result<T, PersistenceError>>,
    {
        retry_if(
            op,
            is_transient,
            |error| matches!(error, PersistenceError::ServiceBusy(_)),
            async {
                PersistenceError::InvalidPersistenceRequest(
                    activity_done(self.activity.as_ref()).await.into(),
                )
            },
        )
        .await
    }

    pub fn shard_id(&self) -> i32 {
        self.shard_id
    }

    pub async fn get_workflow_execution(
        &self,
        domain_id: &str,
        workflow_id: &str,
        run_id: &str,
    ) -> Result<WorkflowSnapshot, PersistenceError> {
        self.retry(|| {
            self.exec.get_workflow_execution(
                self.shard_id,
                domain_id.into(),
                workflow_id.into(),
                run_id.into(),
                0,
            )
        })
        .await
    }

    pub async fn get_current_execution(
        &self,
        domain_id: &str,
        workflow_id: &str,
    ) -> Result<PCurrentExecution, PersistenceError> {
        self.retry(|| {
            self.exec
                .get_current_execution(self.shard_id, domain_id.into(), workflow_id.into())
        })
        .await
    }

    pub async fn is_workflow_execution_exists(
        &self,
        domain_id: &str,
        workflow_id: &str,
        run_id: &str,
    ) -> Result<bool, PersistenceError> {
        self.retry(|| {
            self.exec.is_workflow_execution_exists(
                self.shard_id,
                domain_id.into(),
                workflow_id.into(),
                run_id.into(),
            )
        })
        .await
    }

    pub async fn delete_workflow_execution(
        &self,
        domain_id: &str,
        workflow_id: &str,
        run_id: &str,
    ) -> Result<(), PersistenceError> {
        self.retry(|| {
            self.exec.delete_workflow_execution(
                self.shard_id,
                domain_id.into(),
                workflow_id.into(),
                run_id.into(),
            )
        })
        .await
    }

    pub async fn delete_current_workflow_execution(
        &self,
        domain_id: &str,
        workflow_id: &str,
        run_id: &str,
    ) -> Result<(), PersistenceError> {
        self.retry(|| {
            self.exec.delete_current_workflow_execution(
                self.shard_id,
                domain_id.into(),
                workflow_id.into(),
                run_id.into(),
            )
        })
        .await
    }

    pub async fn list_concrete_executions(
        &self,
        page_size: i32,
        token: Vec<u8>,
    ) -> Result<ExecutionPage, PersistenceError> {
        self.retry(|| {
            self.exec.list_concrete_executions(ExecutionListFilter {
                shard_id: self.shard_id,
                page_size,
                next_page_token: token.clone(),
                ..Default::default()
            })
        })
        .await
    }

    pub async fn list_current_executions(
        &self,
        page_size: i32,
        token: Vec<u8>,
    ) -> Result<ExecutionPage, PersistenceError> {
        self.retry(|| {
            self.exec.list_current_executions(ExecutionListFilter {
                shard_id: self.shard_id,
                page_size,
                next_page_token: token.clone(),
                ..Default::default()
            })
        })
        .await
    }

    /// Go `GetHistoryTasks` (timer category) with the store's page token.
    pub async fn get_timer_tasks(
        &self,
        min_ns: i64,
        max_ns: i64,
        page_size: i32,
        token: Vec<u8>,
    ) -> Result<(Vec<TimerTask>, Vec<u8>), PersistenceError> {
        self.retry(|| {
            self.exec.select_timer_tasks_page(
                self.shard_id,
                min_ns,
                max_ns,
                page_size,
                token.clone(),
            )
        })
        .await
    }

    pub async fn complete_timer_task(
        &self,
        ts_ns: i64,
        task_id: i64,
    ) -> Result<(), PersistenceError> {
        self.retry(|| self.exec.complete_timer_task(self.shard_id, ts_ns, task_id))
            .await
    }

    /// Go `ReadHistoryBranch` (history_node rows, with the request's page token).
    pub async fn read_history_branch(
        &self,
        mut request: ReadHistoryBranchRequest,
    ) -> Result<ReadHistoryBranchResponse, HistoryReadError> {
        let store = self.history.as_ref().ok_or_else(|| {
            HistoryReadError::InvalidRequest("history node store not configured".into())
        })?;
        request.shard_id = self.shard_id;
        read_history_with_retry(store, request, self.activity.as_ref()).await
    }
}

async fn read_history_with_retry(
    store: &Arc<dyn HistoryNodeStore>,
    request: ReadHistoryBranchRequest,
    activity: Option<&ActivityContext>,
) -> Result<ReadHistoryBranchResponse, HistoryReadError> {
    retry_if(
        || {
            let store = store.clone();
            let request = request.clone();
            async move {
                tokio::task::spawn_blocking(move || {
                    cadence_persistence::history_reader::read_history_branch(&*store, &request)
                })
                .await
                .map_err(|e| HistoryReadError::Internal(e.to_string()))?
            }
        },
        |error| {
            matches!(
                error,
                HistoryReadError::Internal(_)
                    | HistoryReadError::ServiceBusy(_)
                    | HistoryReadError::Timeout(_)
                    | HistoryReadError::DbUnavailable(_)
            )
        },
        |error| matches!(error, HistoryReadError::ServiceBusy(_)),
        async { HistoryReadError::InvalidRequest(activity_done(activity).await.into()) },
    )
    .await
}

/// Flattened events of a history page (Go `ReadHistoryBranch.HistoryEvents`).
pub fn events(resp: &ReadHistoryBranchResponse) -> Vec<HistoryEvent> {
    resp.batches.iter().flatten().cloned().collect()
}

/// Current-version-history branch token, or the execution-info token when
/// the snapshot has no version histories (Go `getBranchToken`).
pub fn current_branch_token(snapshot: &WorkflowSnapshot) -> Result<Option<Vec<u8>>, String> {
    // Go persistence.NewDataBlob normalizes absent and zero-length blobs to nil.
    let Some(blob) = snapshot
        .version_histories
        .as_ref()
        .filter(|blob| !blob.data.is_empty())
    else {
        return Ok(None);
    };
    let s = cadence_persistence::sqlblobs::Encoding::parse(&blob.encoding)
        .and_then(|e| e.decode(&blob.data))
        .map_err(|e| e.to_string())?;
    let index = s
        .opt_i32(10)
        .map_err(|e| e.to_string())?
        .unwrap_or_default();
    let histories = match s.get(20) {
        Some(cadence_thrift::Value::List(v)) => v.clone(),
        _ => Vec::new(),
    };
    if index < 0 || index as usize >= histories.len() {
        return Err(format!(
            "getting branch index: {index}, available branch count: {}",
            histories.len()
        ));
    }
    match &histories[index as usize] {
        cadence_thrift::Value::Struct(h) => {
            Ok(Some(h.bytes_or_empty(10).map_err(|e| e.to_string())?))
        }
        _ => Err("version history is not a struct".into()),
    }
}

/// Timestamp of the stored completion event (shared.HistoryEvent field 20).
pub fn completion_event_timestamp(snapshot: &WorkflowSnapshot) -> Option<i64> {
    let blob = snapshot.execution_info.completion_event.as_ref()?;
    let s = cadence_persistence::sqlblobs::Encoding::parse(&blob.encoding)
        .and_then(|e| e.decode(&blob.data))
        .ok()?;
    s.opt_i64(20).ok().flatten()
}

fn concrete_from_snapshot(
    shard_id: i32,
    e: &WorkflowSnapshot,
) -> Result<ConcreteExecution, String> {
    let bt = match current_branch_token(e)? {
        Some(t) => t,
        None => e.execution_info.branch_token.clone(),
    };
    let branch = cadence_persistence::history_branch::decode(&bt).map_err(|e| e.to_string())?;
    let info = &e.execution_info;
    Ok(ConcreteExecution {
        branch_token: bt,
        tree_id: branch.tree_id,
        branch_id: branch.branch_id,
        execution: Execution {
            shard_id,
            domain_id: info.domain_id.clone(),
            workflow_id: info.workflow_id.clone(),
            run_id: info.run_id.clone(),
            state: info.state,
        },
    })
}

/// Go `fetcher.ConcreteExecution`.
pub async fn concrete_execution(
    r: &Retryer,
    req: &ExecutionRequest,
) -> Result<ConcreteExecution, String> {
    let e = r
        .get_workflow_execution(&req.domain_id, &req.workflow_id, &req.run_id)
        .await
        .map_err(|e| persistence_error_text(&e))?;
    concrete_from_snapshot(r.shard_id(), &e)
}

/// Go `fetcher.CurrentExecution`.
pub async fn current_execution(
    r: &Retryer,
    req: &ExecutionRequest,
) -> Result<CurrentExecution, String> {
    let e = r
        .get_current_execution(&req.domain_id, &req.workflow_id)
        .await
        .map_err(|e| persistence_error_text(&e))?;
    Ok(CurrentExecution {
        current_run_id: e.run_id.clone(),
        execution: Execution {
            shard_id: r.shard_id(),
            domain_id: req.domain_id.clone(),
            workflow_id: req.workflow_id.clone(),
            run_id: e.run_id,
            state: e.state,
        },
    })
}

/// A page of entities and the next page token (None when done).
pub type Page<E> = (Vec<E>, Option<Vec<u8>>);

/// Go `getConcreteExecutions` page fetch.
pub async fn concrete_execution_page(
    r: &Retryer,
    page_size: i32,
    token: Option<Vec<u8>>,
) -> Result<Page<ConcreteExecution>, String> {
    let resp = r
        .list_concrete_executions(page_size, token.unwrap_or_default())
        .await
        .map_err(|e| persistence_error_text(&e))?;
    let mut out = Vec::with_capacity(resp.executions.len());
    for e in &resp.executions {
        let c = concrete_from_snapshot(r.shard_id(), e)?;
        super::entity::Entity::validate(&c)?;
        out.push(c);
    }
    Ok((
        out,
        (!resp.next_page_token.is_empty()).then_some(resp.next_page_token),
    ))
}

/// Go `getCurrentExecution` page fetch.
pub async fn current_execution_page(
    r: &Retryer,
    page_size: i32,
    token: Option<Vec<u8>>,
) -> Result<Page<CurrentExecution>, String> {
    let resp = r
        .list_current_executions(page_size, token.unwrap_or_default())
        .await
        .map_err(|e| persistence_error_text(&e))?;
    let mut out = Vec::with_capacity(resp.executions.len());
    for e in &resp.executions {
        let c = current_from_listed_snapshot(r.shard_id(), e);
        super::entity::Entity::validate(&c)?;
        out.push(c);
    }
    Ok((
        out,
        (!resp.next_page_token.is_empty()).then_some(resp.next_page_token),
    ))
}

fn current_from_listed_snapshot(shard_id: i32, snapshot: &WorkflowSnapshot) -> CurrentExecution {
    let info = &snapshot.execution_info;
    CurrentExecution {
        current_run_id: info.run_id.clone(),
        execution: Execution {
            shard_id,
            domain_id: info.domain_id.clone(),
            workflow_id: info.workflow_id.clone(),
            // Go ListCurrentExecutions carries both identifiers. The Rust
            // store exposes the target run in execution_info.run_id.
            run_id: CURRENT_EXECUTION_ROW_RUN_ID.into(),
            state: info.state,
        },
    }
}

/// Go `getUserTimers` page fetch over `[min, max)` using the store's page token.
pub async fn user_timer_page(
    r: &Retryer,
    min_ns: i64,
    max_ns: i64,
    page_size: i32,
    token: Option<Vec<u8>>,
) -> Result<Page<Timer>, String> {
    let (tasks, next) = r
        .get_timer_tasks(min_ns, max_ns, page_size, token.unwrap_or_default())
        .await
        .map_err(|e| persistence_error_text(&e))?;
    Ok((
        scanned_user_timers(r.shard_id(), tasks)?,
        (!next.is_empty()).then_some(next),
    ))
}

fn scanned_user_timers(shard_id: i32, tasks: Vec<TimerTask>) -> Result<Vec<Timer>, String> {
    let mut out = Vec::new();
    for t in tasks {
        if t.task_type != TASK_TYPE_USER_TIMER {
            continue;
        }
        let timer = Timer {
            shard_id,
            domain_id: t.domain_id,
            workflow_id: t.workflow_id,
            run_id: t.run_id,
            task_type: t.task_type,
            visibility_timestamp: chrono::DateTime::from_timestamp_nanos(
                t.visibility_timestamp_unix_nanos,
            ),
            task_id: t.task_id,
            ..Default::default()
        };
        super::entity::Entity::validate(&timer)?;
        out.push(timer);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use cadence_persistence::history_reader::HistoryNodeRow;

    use super::*;

    fn branch_token() -> Vec<u8> {
        cadence_persistence::history_branch::new_token(
            "11111111-1111-1111-1111-111111111111",
            "22222222-2222-2222-2222-222222222222",
        )
    }

    #[test]
    fn current_scan_records_keep_the_row_run_id_and_target_run_id() {
        let mut snapshot = WorkflowSnapshot::default();
        snapshot.execution_info.run_id = "target-run".into();
        let entity = current_from_listed_snapshot(7, &snapshot);
        assert_eq!(
            entity.execution.run_id,
            "30000000-0000-f000-f000-000000000001"
        );
        assert_eq!(entity.current_run_id, "target-run");
    }

    #[test]
    fn empty_version_histories_blob_uses_the_legacy_branch_token() {
        let mut snapshot = WorkflowSnapshot {
            version_histories: Some(Default::default()),
            ..Default::default()
        };
        snapshot.execution_info.branch_token = branch_token();

        let entity = concrete_from_snapshot(7, &snapshot).unwrap();
        assert_eq!(entity.branch_token, snapshot.execution_info.branch_token);
        assert_eq!(entity.branch_id, "22222222-2222-2222-2222-222222222222");
    }

    #[test]
    fn timer_scan_matches_go_user_timer_filter_and_report_fields() {
        let tasks = vec![
            TimerTask::default(),
            TimerTask {
                domain_id: "d".into(),
                workflow_id: "w".into(),
                run_id: "r".into(),
                task_type: TASK_TYPE_USER_TIMER,
                task_id: 21,
                visibility_timestamp_unix_nanos: 100,
                ..Default::default()
            },
        ];
        let timers = scanned_user_timers(7, tasks).unwrap();
        assert_eq!(timers.len(), 1);
        assert_eq!(timers[0].task_id, 21);
        assert_eq!(
            timers[0].visibility_timestamp.timestamp_nanos_opt(),
            Some(100)
        );
    }

    #[test]
    fn persistence_error_preserves_the_go_message() {
        let error = PersistenceError::Internal("Not yet implemented".into());
        assert_eq!(persistence_error_text(&error), "Not yet implemented");
    }

    #[tokio::test]
    async fn cancellation_interrupts_retry_backoff_without_another_attempt() {
        let (stop, cancelled) = tokio::sync::oneshot::channel();
        let mut stop = Some(stop);
        let mut attempts = 0;
        let result = retry_if(
            || {
                attempts += 1;
                stop.take().unwrap().send(()).unwrap();
                std::future::ready(Err::<(), _>("busy"))
            },
            |_| true,
            |_| true,
            async {
                cancelled.await.unwrap();
                "context canceled"
            },
        )
        .await;
        assert_eq!(result, Err("busy"));
        assert_eq!(attempts, 1);
    }

    #[derive(Debug, Default)]
    struct ThrottledMissingHistory(AtomicUsize);

    impl HistoryNodeStore for ThrottledMissingHistory {
        fn select_nodes(
            &self,
            _shard_id: i32,
            _tree_id: [u8; 16],
            _branch_id: [u8; 16],
            _min_node: i64,
            _max_node: i64,
            _limit: i64,
        ) -> Result<Vec<HistoryNodeRow>, HistoryReadError> {
            if self.0.fetch_add(1, Ordering::Relaxed) == 0 {
                Err(HistoryReadError::ServiceBusy("throttled".into()))
            } else {
                Ok(Vec::new())
            }
        }
    }

    #[tokio::test]
    async fn history_reads_throttle_and_return_the_previous_error() {
        let start = tokio::time::Instant::now();
        let history = Arc::new(ThrottledMissingHistory::default());
        let store: Arc<dyn HistoryNodeStore> = history.clone();
        let result = read_history_with_retry(
            &store,
            ReadHistoryBranchRequest {
                branch_token: branch_token(),
                min_event_id: 1,
                max_event_id: 2,
                page_size: 1,
                next_page_token: Vec::new(),
                shard_id: 7,
            },
            None,
        )
        .await;
        assert!(matches!(result, Err(HistoryReadError::ServiceBusy(_))));
        assert!(start.elapsed() >= Duration::from_millis(800));
        assert_eq!(history.0.load(Ordering::Relaxed), 2);
    }
}
