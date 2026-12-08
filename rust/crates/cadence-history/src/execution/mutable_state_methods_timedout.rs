//! `mutable_state_builder_methods_timedout.go` on [`TypedMutableState`].

use cadence_api::enums::{EventType, TimeoutType};
use cadence_api::service_types::HistoryEvent;
use cadence_api::tasks::WorkflowExecutionTimedOutEventAttributes;

use super::mutable_state_builder::TypedMutableState;
use super::mutable_state_methods_common::{
    Result, CLOSE_STATUS_TIMED_OUT,
};

impl TypedMutableState {
    /// Go `AddTimeoutWorkflowEvent`.
    pub fn add_timeout_workflow_event(
        &mut self,
        timestamp_unix_nanos: i64,
        first_event_id: i64,
    ) -> Result<HistoryEvent> {
        self.check_mutability()?;
        let event = self.add_history_event(
            timestamp_unix_nanos,
            EventType::WorkflowExecutionTimedOut,
            |e| {
                e.workflow_execution_timed_out_event_attributes =
                    Some(WorkflowExecutionTimedOutEventAttributes {
                        timeout_type: Some(TimeoutType::StartToClose),
                    });
            },
        )?;
        self.replicate_workflow_execution_timedout_event(first_event_id, &event)?;
        Ok(event)
    }

    /// Go `ReplicateWorkflowExecutionTimedoutEvent`. Generates close tasks
    /// (`taskGenerator.GenerateWorkflowCloseTasks`); `writeEventToCache` is
    /// perf-only (the executor falls back to the history reader).
    pub fn replicate_workflow_execution_timedout_event(
        &mut self,
        first_event_id: i64,
        event: &HistoryEvent,
    ) -> Result<()> {
        self.apply_workflow_close(first_event_id, CLOSE_STATUS_TIMED_OUT, event)
    }
}
