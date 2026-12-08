//! Port of go/service/history/task/visibility_task_executor.go.
//!
//! Executor of the visibility queue (category 4). Visibility records are built from local
//! mutable state and have no cross-workflow side effects, so one executor serves active and
//! standby domains. The start/upsert/close paths are the visibility-only paths of
//! [`TransferActiveTaskExecutor`] (`process_record_workflow_started` /
//! `process_upsert_workflow_search_attributes` / `process_record_workflow_closed`): the closed
//! path never replies to the parent and never applies the parent close policy, which stay with
//! the transfer queue's `CloseExecutionTask`.
use super::{
    deps::*,
    history_task::get_or_create_domain_tagged_scope,
    interface::*,
    transfer_active_task_executor::{TransferActiveDependencies, TransferActiveTaskExecutor},
    transfer_task_executor_base::{TransferTaskExecutorBase, TASK_DEFAULT_TIMEOUT},
};
use async_trait::async_trait;
use std::sync::Arc;

/// `errUnknownVisibilityTask`
pub fn err_unknown_visibility_task() -> TaskError {
    TaskError::Other("unknown visibility task".into())
}

/// `getVisibilityTaskMetricsScope`
pub fn get_visibility_task_metrics_scope(task_type: i32) -> ScopeIdx {
    match task_type {
        ptask_type::TRANSFER_TASK_TYPE_RECORD_WORKFLOW_STARTED => {
            metrics::VISIBILITY_TASK_RECORD_WORKFLOW_STARTED_SCOPE
        }
        ptask_type::TRANSFER_TASK_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES => {
            metrics::VISIBILITY_TASK_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES_SCOPE
        }
        ptask_type::TRANSFER_TASK_TYPE_RECORD_WORKFLOW_CLOSED => {
            metrics::VISIBILITY_TASK_RECORD_WORKFLOW_CLOSED_SCOPE
        }
        _ => metrics::VISIBILITY_QUEUE_PROCESSOR_V2_SCOPE,
    }
}

pub struct VisibilityTaskExecutor {
    inner: TransferActiveTaskExecutor,
}

/// `NewVisibilityTaskExecutor`. Visibility tasks are not written to the DLQ yet, so the base
/// must be built without one (Go passes `nil`).
pub fn new_visibility_task_executor(
    base: TransferTaskExecutorBase,
    dependencies: Arc<dyn TransferActiveDependencies>,
) -> Arc<dyn Executor> {
    Arc::new(VisibilityTaskExecutor {
        inner: TransferActiveTaskExecutor {
            base,
            dependencies,
            queue_metrics_scope: metrics::VISIBILITY_QUEUE_PROCESSOR_V2_SCOPE,
            workflow_started_metrics_scope: metrics::VISIBILITY_TASK_RECORD_WORKFLOW_STARTED_SCOPE,
        },
    })
}

#[async_trait]
impl Executor for VisibilityTaskExecutor {
    async fn execute(&self, task: Arc<dyn Task>) -> (ExecuteResponse, Result<()>) {
        let base = &self.inner.base;
        self.inner
            .dependencies
            .log_execute_history_task(base.shard.get_shard_id(), task.as_ref());
        let scope = get_or_create_domain_tagged_scope(
            &base.shard,
            get_visibility_task_metrics_scope(task.get_task_type()),
            task.get_domain_id(),
            &base.logger,
        );
        let response = ExecuteResponse {
            scope,
            // there is no standby counterpart, so the task always uses the active retry and
            // resubmit policy
            is_active_task: true,
        };
        let info = task.get_info();
        let operation = async {
            if let Some(t) = info.as_any().downcast_ref::<RecordWorkflowStartedTask>() {
                self.inner.process_record_workflow_started(t).await
            } else if let Some(t) = info
                .as_any()
                .downcast_ref::<UpsertWorkflowSearchAttributesTask>()
            {
                self.inner
                    .process_upsert_workflow_search_attributes(t)
                    .await
            } else if let Some(t) = info.as_any().downcast_ref::<RecordWorkflowClosedTask>() {
                self.inner.process_record_workflow_closed(t).await
            } else {
                Err(err_unknown_visibility_task())
            }
        };
        let result = tokio::time::timeout(TASK_DEFAULT_TIMEOUT, operation)
            .await
            .unwrap_or(Err(TaskError::ContextDeadlineExceeded));
        (response, result)
    }
    // Empty func for now
    fn stop(&self) {}
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn visibility_scope_per_task_type() {
        assert_eq!(
            get_visibility_task_metrics_scope(
                ptask_type::TRANSFER_TASK_TYPE_RECORD_WORKFLOW_STARTED
            ),
            metrics::VISIBILITY_TASK_RECORD_WORKFLOW_STARTED_SCOPE
        );
        assert_eq!(
            get_visibility_task_metrics_scope(
                ptask_type::TRANSFER_TASK_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES
            ),
            metrics::VISIBILITY_TASK_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES_SCOPE
        );
        assert_eq!(
            get_visibility_task_metrics_scope(
                ptask_type::TRANSFER_TASK_TYPE_RECORD_WORKFLOW_CLOSED
            ),
            metrics::VISIBILITY_TASK_RECORD_WORKFLOW_CLOSED_SCOPE
        );
        assert_eq!(
            get_visibility_task_metrics_scope(ptask_type::TRANSFER_TASK_TYPE_DECISION_TASK),
            metrics::VISIBILITY_QUEUE_PROCESSOR_V2_SCOPE
        );
    }

    #[test]
    fn unknown_task_error_message_matches_go() {
        assert_eq!(
            err_unknown_visibility_task().to_string(),
            "unknown visibility task"
        );
    }
}
