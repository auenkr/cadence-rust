//! `mutable_state_builder_methods_completed.go` on [`TypedMutableState`].
//! `GetCompletionEvent` (events cache) and `AddContinueAsNewEvent` live on the production
//! `EngineMutableState` (wiring/assembly/engine_state.rs, engine_continue.rs).

use cadence_api::enums::EventType;
use cadence_api::service_types::HistoryEvent;
use cadence_api::tasks::{
    CompleteWorkflowExecutionDecisionAttributes, FailWorkflowExecutionDecisionAttributes,
    WorkflowExecutionCompletedEventAttributes, WorkflowExecutionFailedEventAttributes,
};

use super::mutable_state_builder::TypedMutableState;
use super::mutable_state_methods_common::{
    Result, CLOSE_STATUS_COMPLETED, CLOSE_STATUS_FAILED, WORKFLOW_STATE_COMPLETED,
};

impl TypedMutableState {
    /// Go `IsWorkflowCompleted`.
    pub fn is_workflow_completed(&self) -> bool {
        self.execution_info.state == WORKFLOW_STATE_COMPLETED
    }

    /// Go `AddCompletedWorkflowEvent`.
    pub fn add_completed_workflow_event(
        &mut self,
        timestamp_unix_nanos: i64,
        decision_completed_event_id: i64,
        attributes: &CompleteWorkflowExecutionDecisionAttributes,
    ) -> Result<HistoryEvent> {
        self.check_mutability()?;
        let event = self.add_history_event(
            timestamp_unix_nanos,
            EventType::WorkflowExecutionCompleted,
            |e| {
                e.workflow_execution_completed_event_attributes =
                    Some(WorkflowExecutionCompletedEventAttributes {
                        result: attributes.result.clone(),
                        decision_task_completed_event_id: decision_completed_event_id,
                    });
            },
        )?;
        self.replicate_workflow_execution_completed_event(decision_completed_event_id, &event)?;
        Ok(event)
    }

    /// Go `ReplicateWorkflowExecutionCompletedEvent` (close tasks generated; Go `writeEventToCache` is perf-only, the executor falls back to the history reader).
    pub fn replicate_workflow_execution_completed_event(
        &mut self,
        first_event_id: i64,
        event: &HistoryEvent,
    ) -> Result<()> {
        self.apply_workflow_close(first_event_id, CLOSE_STATUS_COMPLETED, event)
    }

    /// Go `AddWorkflowExecutionTerminatedEvent` .
    pub fn add_workflow_execution_terminated_event(
        &mut self,
        timestamp_unix_nanos: i64,
        first_event_id: i64,
        reason: &str,
        details: Vec<u8>,
        identity: &str,
    ) -> Result<HistoryEvent> {
        self.check_mutability()?;
        let event = self.add_history_event(
            timestamp_unix_nanos,
            EventType::WorkflowExecutionTerminated,
            |e| {
                e.workflow_execution_terminated_event_attributes = Some(
                    cadence_api::service_types::WorkflowExecutionTerminatedEventAttributes {
                        reason: reason.to_string(),
                        details,
                        identity: identity.to_string(),
                    },
                );
            },
        )?;
        self.replicate_workflow_execution_terminated_event(first_event_id, &event)?;
        let domain_id = self.execution_info.domain_id.clone();
        tracing::info!(
            domain_id = %domain_id,
            workflow_id = %self.execution_info.workflow_id,
            run_id = %self.execution_info.run_id,
            termination_reason = reason,
            "Workflow execution terminated."
        );
        if let Some(m) = &self.task_gen_env.metrics {
            m.inc_counter(
                "HistoryTerminateWorkflowExecutionScope",
                "WorkflowTerminateCounterPerDomain",
                &domain_id,
                Some(("termination_reason", reason)),
            );
        }
        Ok(event)
    }

    /// Go `ReplicateWorkflowExecutionTerminatedEvent` (close tasks generated; Go `writeEventToCache` is perf-only, the executor falls back to the history reader).
    pub fn replicate_workflow_execution_terminated_event(
        &mut self,
        first_event_id: i64,
        event: &HistoryEvent,
    ) -> Result<()> {
        self.apply_workflow_close(
            first_event_id,
            super::mutable_state_methods_common::CLOSE_STATUS_TERMINATED,
            event,
        )
    }

    /// Go `ReplicateWorkflowExecutionContinuedAsNewEvent`. The production path is
    /// `EngineMutableState` (wiring/assembly/engine_continue.rs, writeEventToCache in engine_events.rs).
    pub fn replicate_workflow_execution_continued_as_new_event(
        &mut self,
        first_event_id: i64,
        event: &HistoryEvent,
    ) -> Result<()> {
        self.apply_workflow_close(
            first_event_id,
            super::mutable_state_methods_common::CLOSE_STATUS_CONTINUED_AS_NEW,
            event,
        )
    }

    /// Go `AddFailWorkflowEvent`.
    pub fn add_fail_workflow_event(
        &mut self,
        timestamp_unix_nanos: i64,
        decision_completed_event_id: i64,
        attributes: &FailWorkflowExecutionDecisionAttributes,
    ) -> Result<HistoryEvent> {
        self.check_mutability()?;
        let event = self.add_history_event(
            timestamp_unix_nanos,
            EventType::WorkflowExecutionFailed,
            |e| {
                e.workflow_execution_failed_event_attributes =
                    Some(WorkflowExecutionFailedEventAttributes {
                        reason: attributes.reason.clone(),
                        details: attributes.details.clone(),
                        decision_task_completed_event_id: decision_completed_event_id,
                    });
            },
        )?;
        self.replicate_workflow_execution_failed_event(decision_completed_event_id, &event)?;
        Ok(event)
    }

    /// Go `ReplicateWorkflowExecutionFailedEvent` (close tasks generated; Go `writeEventToCache` is perf-only, the executor falls back to the history reader).
    pub fn replicate_workflow_execution_failed_event(
        &mut self,
        first_event_id: i64,
        event: &HistoryEvent,
    ) -> Result<()> {
        self.apply_workflow_close(first_event_id, CLOSE_STATUS_FAILED, event)
    }
}

#[cfg(test)]
mod close_task_tests {
    use super::super::mutable_state_builder::TypedMutableState;
    use super::super::mutable_state_task_generator::TaskKind;
    use cadence_api::service_types::HistoryEvent;

    fn assert_close_tasks(ms: &TypedMutableState) {
        assert!(ms
            .transfer_tasks
            .iter()
            .any(|t| matches!(t.kind, TaskKind::CloseExecution)));
        assert!(ms
            .timer_tasks
            .iter()
            .any(|t| matches!(t.kind, TaskKind::DeleteHistoryEvent)));
    }

    fn ev() -> HistoryEvent {
        HistoryEvent {
            timestamp: Some(1),
            ..Default::default()
        }
    }

    #[test]
    fn replicate_completed_generates_close_tasks() {
        let mut ms = TypedMutableState::new();
        ms.execution_info.state = 1; // running
        ms.replicate_workflow_execution_completed_event(3, &ev())
            .unwrap();
        assert_close_tasks(&ms);
    }

    #[test]
    fn replicated_import_close_preserves_phase_and_suppresses_close_tasks() {
        use super::super::mutable_state_methods_common::{
            CLOSE_STATUS_COMPLETED, WORKFLOW_STATE_ZOMBIE,
        };
        use cadence_persistence::history_contract::WORKFLOW_STATE_PREPARING;

        let mut ms = TypedMutableState::new();
        ms.execution_info.state = WORKFLOW_STATE_PREPARING;
        ms.execution_info.import_in_progress = true;
        ms.replicate_workflow_execution_completed_event(3, &ev())
            .unwrap();
        assert_eq!(ms.execution_info.state, WORKFLOW_STATE_PREPARING);
        assert_eq!(ms.execution_info.close_status, CLOSE_STATUS_COMPLETED);
        assert_eq!(ms.execution_info.completion_event_batch_id, 3);
        assert!(ms.transfer_tasks.is_empty());
        assert!(ms.timer_tasks.is_empty());

        ms.update_workflow_state_close_status(WORKFLOW_STATE_ZOMBIE, CLOSE_STATUS_COMPLETED)
            .unwrap();
        ms.update_workflow_state_close_status(WORKFLOW_STATE_PREPARING, CLOSE_STATUS_COMPLETED)
            .unwrap();
    }

    #[test]
    fn replicate_failed_generates_close_tasks() {
        let mut ms = TypedMutableState::new();
        ms.execution_info.state = 1; // running
        ms.replicate_workflow_execution_failed_event(3, &ev())
            .unwrap();
        assert_close_tasks(&ms);
    }

    #[test]
    fn replicate_terminated_generates_close_tasks() {
        let mut ms = TypedMutableState::new();
        ms.execution_info.state = 1; // running
        ms.replicate_workflow_execution_terminated_event(3, &ev())
            .unwrap();
        assert_close_tasks(&ms);
    }

    #[test]
    fn replicate_canceled_generates_close_tasks() {
        let mut ms = TypedMutableState::new();
        ms.execution_info.state = 1; // running
        ms.replicate_workflow_execution_canceled_event(3, &ev())
            .unwrap();
        assert_close_tasks(&ms);
    }

    #[test]
    fn replicate_timedout_generates_close_tasks() {
        let mut ms = TypedMutableState::new();
        ms.execution_info.state = 1; // running
        ms.replicate_workflow_execution_timedout_event(3, &ev())
            .unwrap();
        assert_close_tasks(&ms);
    }
}
