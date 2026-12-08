use super::{
    deps::{HResult, HistoryError},
    runtime::{HistoryEngine, UpdateAction},
    types::RecordSemaphoreAcquiredRequest,
};
use cadence_api::errors::EventAlreadyStartedError;
use std::sync::atomic::{AtomicBool, Ordering};

impl HistoryEngine {
    pub async fn record_semaphore_acquired(
        &self,
        request: &RecordSemaphoreAcquiredRequest,
    ) -> HResult<()> {
        let execution = request.workflow_execution.clone().unwrap_or_default();
        let domain = self
            .get_active_domain_by_workflow(
                &request.domain_uuid,
                &execution.workflow_id,
                &execution.run_id,
            )
            .await?;
        let reloaded = &AtomicBool::new(false);
        self.updater
            .update(
                &domain.info.id,
                &execution,
                false,
                self.time_source.now(),
                Box::new(|_, state| {
                    Box::pin(async move {
                        if !state.is_workflow_execution_running() {
                            return Err(super::workflow_mutations::already_completed());
                        }
                        let initiated = request.initiated_id;
                        let Some(hold) = state.get_semaphore_info(initiated) else {
                            if initiated >= state.get_next_event_id()
                                && !reloaded.swap(true, Ordering::Relaxed)
                            {
                                self.metrics.stale_mutable_state("RecordSemaphoreAcquired");
                                tracing::error!(
                                    initiated_id = initiated,
                                    "Encounter stale mutable state in RecordSemaphoreAcquired"
                                );
                                return Err(HistoryError::StaleState);
                            }
                            return Err(HistoryError::entity_not_exists(
                                "Pending semaphore hold not found.",
                            ));
                        };
                        if hold.semaphore_name != request.semaphore_name {
                            return Err(HistoryError::entity_not_exists(
                                "Pending semaphore hold is for a different semaphore.",
                            ));
                        }
                        if hold.token_id == request.token_id {
                            return Ok(UpdateAction {
                                noop: true,
                                ..Default::default()
                            });
                        }
                        if hold.token_id > 0 {
                            return Err(EventAlreadyStartedError {
                                message: "Semaphore hold already has a different token.".into(),
                            }
                            .into());
                        }
                        state.add_semaphore_acquired_event(initiated, request.token_id)?;
                        Ok(UpdateAction {
                            create_decision: true,
                            ..Default::default()
                        })
                    })
                }),
            )
            .await
    }
}
