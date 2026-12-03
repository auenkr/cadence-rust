//! Go `common/reconciliation/fetcher` plus the shard-bound `persistence.Retryer`
//! the fetchers and invariants use.
use std::sync::Arc;
use std::time::Duration;

use cadence_api::service_types::HistoryEvent;
use cadence_persistence::history_contract::{
    CurrentExecution as PCurrentExecution, ExecutionListFilter, ExecutionPage, GoExecutionStore, PersistenceError,
    TimerTask, WorkflowSnapshot,
};
use cadence_persistence::history_reader::{HistoryNodeStore, ReadHistoryBranchRequest, ReadHistoryBranchResponse};

use super::entity::{ConcreteExecution, CurrentExecution, Execution, Timer};

/// Go `persistence.TaskTypeUserTimer`.
pub const TASK_TYPE_USER_TIMER: i32 = 2;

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

async fn retry<T, F, Fut>(mut op: F) -> Result<T, PersistenceError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, PersistenceError>>,
{
    let start = tokio::time::Instant::now();
    let mut delay = Duration::from_millis(50);
    loop {
        match op().await {
            Err(e) if is_transient(&e) && start.elapsed() + delay < Duration::from_secs(30) => {
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(Duration::from_secs(10));
            }
            r => return r,
        }
    }
}

impl Retryer {
    pub fn new(shard_id: i32, exec: Arc<dyn GoExecutionStore>, history: Option<Arc<dyn HistoryNodeStore>>) -> Self {
        Self { shard_id, exec, history }
    }

    pub fn shard_id(&self) -> i32 {
        self.shard_id
    }

    pub async fn get_workflow_execution(&self, domain_id: &str, workflow_id: &str, run_id: &str) -> Result<WorkflowSnapshot, PersistenceError> {
        retry(|| self.exec.get_workflow_execution(self.shard_id, domain_id.into(), workflow_id.into(), run_id.into(), 0)).await
    }

    pub async fn get_current_execution(&self, domain_id: &str, workflow_id: &str) -> Result<PCurrentExecution, PersistenceError> {
        retry(|| self.exec.get_current_execution(self.shard_id, domain_id.into(), workflow_id.into())).await
    }

    pub async fn is_workflow_execution_exists(&self, domain_id: &str, workflow_id: &str, run_id: &str) -> Result<bool, PersistenceError> {
        retry(|| self.exec.is_workflow_execution_exists(self.shard_id, domain_id.into(), workflow_id.into(), run_id.into())).await
    }

    pub async fn delete_workflow_execution(&self, domain_id: &str, workflow_id: &str, run_id: &str) -> Result<(), PersistenceError> {
        retry(|| self.exec.delete_workflow_execution(self.shard_id, domain_id.into(), workflow_id.into(), run_id.into())).await
    }

    pub async fn delete_current_workflow_execution(&self, domain_id: &str, workflow_id: &str, run_id: &str) -> Result<(), PersistenceError> {
        retry(|| self.exec.delete_current_workflow_execution(self.shard_id, domain_id.into(), workflow_id.into(), run_id.into())).await
    }

    pub async fn list_concrete_executions(&self, page_size: i32, token: Vec<u8>) -> Result<ExecutionPage, PersistenceError> {
        retry(|| {
            self.exec.list_concrete_executions(ExecutionListFilter {
                shard_id: self.shard_id,
                page_size,
                next_page_token: token.clone(),
                ..Default::default()
            })
        })
        .await
    }

    pub async fn list_current_executions(&self, page_size: i32, token: Vec<u8>) -> Result<ExecutionPage, PersistenceError> {
        retry(|| {
            self.exec.list_current_executions(ExecutionListFilter {
                shard_id: self.shard_id,
                page_size,
                next_page_token: token.clone(),
                ..Default::default()
            })
        })
        .await
    }

    pub async fn select_timer_tasks(&self, min_ns: i64, max_ns: i64, page_size: i32) -> Result<Vec<TimerTask>, PersistenceError> {
        retry(|| self.exec.select_timer_tasks(self.shard_id, min_ns, max_ns, page_size)).await
    }

    pub async fn complete_timer_task(&self, ts_ns: i64, task_id: i64) -> Result<(), PersistenceError> {
        retry(|| self.exec.complete_timer_task(self.shard_id, ts_ns, task_id)).await
    }

    /// Go `ReadHistoryBranch` (history_node rows, with the request's page token).
    pub async fn read_history_branch(&self, mut request: ReadHistoryBranchRequest) -> Result<ReadHistoryBranchResponse, String> {
        let store = self.history.clone().ok_or_else(|| "history node store not configured".to_string())?;
        request.shard_id = self.shard_id;
        tokio::task::spawn_blocking(move || {
            cadence_persistence::history_reader::read_history_branch(&*store, &request).map_err(|e| format!("{e:?}"))
        })
        .await
        .map_err(|e| e.to_string())?
    }

    /// Whether `read_history_branch` failed with EntityNotExists.
    pub fn is_not_exists(err: &str) -> bool {
        err.starts_with("EntityNotExists")
    }
}

/// Flattened events of a history page (Go `ReadHistoryBranch.HistoryEvents`).
pub fn events(resp: &ReadHistoryBranchResponse) -> Vec<HistoryEvent> {
    resp.batches.iter().flatten().cloned().collect()
}

/// Current-version-history branch token, or the execution-info token when
/// the snapshot has no version histories (Go `getBranchToken`).
pub fn current_branch_token(snapshot: &WorkflowSnapshot) -> Result<Option<Vec<u8>>, String> {
    let Some(blob) = &snapshot.version_histories else { return Ok(None) };
    let s = cadence_persistence::sqlblobs::Encoding::parse(&blob.encoding)
        .and_then(|e| e.decode(&blob.data))
        .map_err(|e| e.to_string())?;
    let index = s.opt_i32(10).map_err(|e| e.to_string())?.unwrap_or_default();
    let histories = match s.get(20) {
        Some(cadence_thrift::Value::List(v)) => v.clone(),
        _ => Vec::new(),
    };
    if index < 0 || index as usize >= histories.len() {
        return Err(format!("version histories index {index} out of range"));
    }
    match &histories[index as usize] {
        cadence_thrift::Value::Struct(h) => Ok(Some(h.bytes_or_empty(10).map_err(|e| e.to_string())?)),
        _ => Err("version history is not a struct".into()),
    }
}

/// Timestamp of the stored completion event (shared.HistoryEvent field 20).
pub fn completion_event_timestamp(snapshot: &WorkflowSnapshot) -> Option<i64> {
    let blob = snapshot.execution_info.completion_event.as_ref()?;
    let s = cadence_persistence::sqlblobs::Encoding::parse(&blob.encoding).and_then(|e| e.decode(&blob.data)).ok()?;
    s.opt_i64(20).ok().flatten()
}

fn concrete_from_snapshot(shard_id: i32, e: &WorkflowSnapshot) -> Result<ConcreteExecution, String> {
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
pub async fn concrete_execution(r: &Retryer, req: &ExecutionRequest) -> Result<ConcreteExecution, String> {
    let e = r.get_workflow_execution(&req.domain_id, &req.workflow_id, &req.run_id).await.map_err(|e| e.to_string())?;
    concrete_from_snapshot(r.shard_id(), &e)
}

/// Go `fetcher.CurrentExecution`.
pub async fn current_execution(r: &Retryer, req: &ExecutionRequest) -> Result<CurrentExecution, String> {
    let e = r.get_current_execution(&req.domain_id, &req.workflow_id).await.map_err(|e| e.to_string())?;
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
pub async fn concrete_execution_page(r: &Retryer, page_size: i32, token: Option<Vec<u8>>) -> Result<Page<ConcreteExecution>, String> {
    let resp = r.list_concrete_executions(page_size, token.unwrap_or_default()).await.map_err(|e| e.to_string())?;
    let mut out = Vec::with_capacity(resp.executions.len());
    for e in &resp.executions {
        let c = concrete_from_snapshot(r.shard_id(), e)?;
        super::entity::Entity::validate(&c)?;
        out.push(c);
    }
    Ok((out, (!resp.next_page_token.is_empty()).then_some(resp.next_page_token)))
}

/// Go `getCurrentExecution` page fetch.
pub async fn current_execution_page(r: &Retryer, page_size: i32, token: Option<Vec<u8>>) -> Result<Page<CurrentExecution>, String> {
    let resp = r.list_current_executions(page_size, token.unwrap_or_default()).await.map_err(|e| e.to_string())?;
    let mut out = Vec::with_capacity(resp.executions.len());
    for e in &resp.executions {
        let info = &e.execution_info;
        let c = CurrentExecution {
            current_run_id: info.run_id.clone(),
            execution: Execution {
                shard_id: r.shard_id(),
                domain_id: info.domain_id.clone(),
                workflow_id: info.workflow_id.clone(),
                run_id: info.run_id.clone(),
                state: info.state,
            },
        };
        super::entity::Entity::validate(&c)?;
        out.push(c);
    }
    Ok((out, (!resp.next_page_token.is_empty()).then_some(resp.next_page_token)))
}

/// Go `getUserTimers` page fetch over `[min, max)`. The Rust store has no
/// page token, so the token carries the last (timestamp, task id) seen.
pub async fn user_timer_page(
    r: &Retryer,
    min_ns: i64,
    max_ns: i64,
    page_size: i32,
    token: Option<Vec<u8>>,
) -> Result<Page<Timer>, String> {
    let after: Option<(i64, i64)> = match &token {
        Some(t) => Some(serde_json::from_slice(t).map_err(|e| e.to_string())?),
        None => None,
    };
    let start = after.map(|(ts, _)| ts).unwrap_or(min_ns);
    let tasks = r.select_timer_tasks(start, max_ns, page_size).await.map_err(|e| e.to_string())?;
    let full = page_size > 0 && tasks.len() >= page_size as usize;
    let mut last = None;
    let mut out = Vec::new();
    for t in tasks {
        if let Some(a) = after {
            if (t.visibility_timestamp_unix_nanos, t.task_id) <= a {
                continue;
            }
        }
        last = Some((t.visibility_timestamp_unix_nanos, t.task_id));
        if t.task_type != TASK_TYPE_USER_TIMER {
            continue;
        }
        let timer = Timer {
            shard_id: r.shard_id(),
            domain_id: t.domain_id,
            workflow_id: t.workflow_id,
            run_id: t.run_id,
            task_type: t.task_type,
            visibility_timestamp: chrono::DateTime::from_timestamp_nanos(t.visibility_timestamp_unix_nanos),
            ..Default::default()
        };
        super::entity::Entity::validate(&timer)?;
        out.push(timer);
    }
    let next = match (full, last) {
        (true, Some(l)) => Some(serde_json::to_vec(&l).map_err(|e| e.to_string())?),
        _ => None,
    };
    Ok((out, next))
}
