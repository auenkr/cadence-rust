//! Port of engineimpl/record_child_execution_completed.go.
use super::{deps::*, runtime::*, types::*};
use cadence_api::enums::EventType;

fn other_child_branch() -> HistoryError {
    HistoryError::entity_not_exists("Pending child execution is from another branch of the parent.")
}
impl HistoryEngine {
    pub async fn record_child_execution_completed(
        &self,
        request: &RecordChildExecutionCompletedRequest,
    ) -> HResult<()> {
        let execution = request.workflow_execution.clone().unwrap_or_default();
        let domain = self
            .get_active_domain_by_workflow(
                &request.domain_uuid,
                &execution.workflow_id,
                &execution.run_id,
            )
            .await?;
        let domain = domain.as_ref();
        self.updater.update(&domain.info.id, &execution, false, self.time_source.now(), Box::new(|_, state| Box::pin(async move {
            if !state.is_workflow_execution_running() { return Err(HistoryError::entity_not_exists("workflow execution already completed")); }
            let initiated = request.initiated_id;
            let completed = request.completed_execution.clone().unwrap_or_default();
            let child = state.get_child_execution_info(initiated);
            if child.is_none() {
                if initiated >= state.get_next_event_id() {
                    if let Some(child_version) = request.child_start_version {
                        let comparable = if domain.is_active_active() {
                            let child_policy = self.active_cluster_manager
                                .active_cluster_selection_policy_for_workflow(
                                    &domain.info.id, &completed.workflow_id, &completed.run_id,
                                )
                                .await?;
                            child_policy == state.get_execution_info().active_cluster_selection_policy
                        } else {
                            true
                        };
                        if comparable && state.get_last_write_version()? > child_version {
                            return Err(other_child_branch());
                        }
                    }
                    self.metrics.stale_mutable_state("RecordChildExecutionCompleted");
                    tracing::error!(initiated_id = initiated, started_id = request.started_id, "Encounter stale mutable state in RecordChildExecutionCompleted");
                    return Err(HistoryError::StaleState);
                }
                return Err(HistoryError::entity_not_exists("Pending child execution not found."));
            }
            let child = child.unwrap();
            if child.started_id == EMPTY_EVENT_ID {
                self.metrics.stale_mutable_state("RecordChildExecutionCompleted");
                tracing::error!(initiated_id = initiated, started_id = request.started_id, "Encounter stale mutable state in RecordChildExecutionCompleted");
                return Err(HistoryError::StaleState);
            }
            if child.started_workflow_id != completed.workflow_id { return Err(HistoryError::entity_not_exists("Pending child execution workflowID mismatch.")); }
            if !request.first_execution_run_id.is_empty() && request.first_execution_run_id != child.started_run_id {
                return Err(other_child_branch());
            }
            let event = request.completion_event.clone().unwrap_or_default();
            match event.event_type {
                Some(EventType::WorkflowExecutionCompleted) => state.add_child_workflow_execution_completed_event(initiated, &completed, event.workflow_execution_completed_event_attributes.as_ref())?,
                Some(EventType::WorkflowExecutionFailed) => state.add_child_workflow_execution_failed_event(initiated, &completed, event.workflow_execution_failed_event_attributes.as_ref())?,
                Some(EventType::WorkflowExecutionCanceled) => state.add_child_workflow_execution_canceled_event(initiated, &completed, event.workflow_execution_canceled_event_attributes.as_ref())?,
                Some(EventType::WorkflowExecutionTerminated) => state.add_child_workflow_execution_terminated_event(initiated, &completed, event.workflow_execution_terminated_event_attributes.as_ref())?,
                Some(EventType::WorkflowExecutionTimedOut) => state.add_child_workflow_execution_timed_out_event(initiated, &completed, event.workflow_execution_timed_out_event_attributes.as_ref())?,
                _ => {}
            }
            Ok(UpdateAction { create_decision: true, ..Default::default() })
        }))).await
    }
}
