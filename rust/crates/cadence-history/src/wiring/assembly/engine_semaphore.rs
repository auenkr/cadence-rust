//! group: assembly/engine_semaphore
//!
//! Engine-level semaphore hold transitions (Go `mutable_state_builder_methods_semaphore.go`):
//! Acquire initiation and grant recording run the semaphore state transitions
//! over the engine `Inner` so the hold is flushed through
//! `upsert_semaphore_infos` / `delete_semaphore_infos`.

use cadence_api::enums::{EventType, SemaphoreAcquireFailedCause};
use cadence_api::tasks::{
    SemaphoreAcquireFailedEventAttributes, SemaphoreAcquireInitiatedEventAttributes,
    SemaphoreAcquiredEventAttributes, SemaphoreReleasedEventAttributes,
};
use cadence_persistence::history_contract as pc;

use crate::engine::deps::{HResult, HistoryError, WORKFLOW_STATE_COMPLETED};
use crate::execution::semaphore::{
    SemaphoreEvent, SemaphoreEventAttributes, SemaphoreExecution, SemaphoreInfo,
};
use crate::wiring::assembly::engine_state::{EngineMutableState, Inner};

/// Failure of a semaphore transition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SemaphoreOpError {
    /// Go `createCallerError` (`BadRequestError`): the run already holds / waits for the semaphore.
    Caller(String),
    /// Go `createInternalServerError` / `ErrMissingSemaphoreInfo`.
    Internal(String),
}

struct Exec<'a> {
    g: &'a mut Inner,
    now_ns: i64,
}

impl SemaphoreExecution for Exec<'_> {
    type Error = SemaphoreOpError;

    fn check_mutability(&self, operation: &'static str) -> Result<(), SemaphoreOpError> {
        if self.g.exec.state == WORKFLOW_STATE_COMPLETED {
            return Err(SemaphoreOpError::Internal(format!(
                "{operation}: workflow execution is not mutable"
            )));
        }
        Ok(())
    }
    fn workflow_id(&self) -> &str {
        &self.g.exec.workflow_id
    }
    fn run_id(&self) -> &str {
        &self.g.exec.run_id
    }
    fn add_semaphore_event(&mut self, attributes: SemaphoreEventAttributes) -> SemaphoreEvent {
        let ev = match attributes.clone() {
            SemaphoreEventAttributes::AcquireInitiated {
                decision_completed_event_id,
                semaphore_name,
                wait_timeout_seconds,
                control,
            } => self
                .g
                .push_event(EventType::SemaphoreAcquireInitiated, self.now_ns, |e| {
                    e.semaphore_acquire_initiated_event_attributes =
                        Some(SemaphoreAcquireInitiatedEventAttributes {
                            semaphore_name,
                            wait_timeout_seconds: Some(wait_timeout_seconds),
                            decision_task_completed_event_id: decision_completed_event_id,
                            control,
                        });
                }),
            SemaphoreEventAttributes::Acquired {
                initiated_event_id,
                token_id,
            } => self
                .g
                .push_event(EventType::SemaphoreAcquired, self.now_ns, |e| {
                    e.semaphore_acquired_event_attributes =
                        Some(SemaphoreAcquiredEventAttributes {
                            initiated_event_id,
                            token_id,
                        });
                }),
            _ => unreachable!("unexpected semaphore event for the active engine"),
        };
        SemaphoreEvent {
            id: ev.event_id,
            version: ev.version,
            timestamp_unix_nanos: self.now_ns,
            attributes,
        }
    }
    fn caller_error(&self, operation: &'static str) -> SemaphoreOpError {
        SemaphoreOpError::Caller(format!("{operation}: invalid history action"))
    }
    fn internal_error(&self, operation: &'static str) -> SemaphoreOpError {
        SemaphoreOpError::Internal(format!("{operation}: internal error"))
    }
    fn missing_semaphore_info(&self) -> SemaphoreOpError {
        SemaphoreOpError::Internal("unable to get semaphore info".into())
    }
    fn log_missing_hold(&mut self, initiated_id: i64) {
        tracing::error!(
            initiated_id,
            "unable to find semaphore hold event ID in mutable state"
        );
        self.g.log_data_inconsistency();
    }
}

impl EngineMutableState {
    pub(super) fn record_semaphore_grant(&self, initiated_id: i64, token_id: i32) -> HResult<()> {
        let now_ns = self.now();
        let mut g = self.inner.lock().unwrap();
        let mut semaphores = std::mem::take(&mut g.semaphores);
        let result = semaphores.add_semaphore_acquired_event(
            &mut Exec { g: &mut g, now_ns },
            initiated_id,
            token_id,
        );
        g.semaphores = semaphores;
        result.map(|_| ()).map_err(|error| match error {
            SemaphoreOpError::Caller(message) => HistoryError::bad_request(message),
            SemaphoreOpError::Internal(message) => HistoryError::internal(message),
        })
    }

    /// Go `AddSemaphoreAcquireInitiatedEvent`.
    pub fn add_semaphore_acquire_initiated(
        &self,
        decision_completed_event_id: i64,
        name: &str,
        wait_timeout_seconds: i32,
        control: Vec<u8>,
    ) -> Result<SemaphoreInfo, SemaphoreOpError> {
        let now_ns = self.now();
        let mut g = self.inner.lock().unwrap();
        let mut sems = std::mem::take(&mut g.semaphores);
        let res = {
            let mut exec = Exec { g: &mut g, now_ns };
            sems.add_semaphore_acquire_initiated_event(
                &mut exec,
                decision_completed_event_id,
                name.to_string(),
                wait_timeout_seconds,
                control,
            )
        };
        g.semaphores = sems;
        res.map(|(_, info)| {
            g.gen_semaphore_acquire_tasks(&info);
            info
        })
    }

    pub(super) fn fail_semaphore_acquire(
        &self,
        initiated_id: i64,
        cause: SemaphoreAcquireFailedCause,
    ) -> HResult<()> {
        let now = self.now();
        let mut g = self.inner.lock().unwrap();
        if !g.exec.is_running()
            || g.semaphores
                .get_semaphore_info(initiated_id)
                .is_none_or(|hold| hold.token_id > 0)
        {
            return Err(HistoryError::internal("invalid semaphore acquire failure"));
        }
        g.push_event(EventType::SemaphoreAcquireFailed, now, |e| {
            e.semaphore_acquire_failed_event_attributes =
                Some(SemaphoreAcquireFailedEventAttributes {
                    initiated_event_id: initiated_id,
                    cause: Some(cause),
                });
        });
        g.delete_semaphore_hold(initiated_id);
        Ok(())
    }

    pub(super) fn release_semaphore(
        &self,
        completed_id: i64,
        initiated_id: i64,
    ) -> Result<(), SemaphoreOpError> {
        let now = self.now();
        let mut g = self.inner.lock().unwrap();
        const OP: &str = "add-semaphore-released-event";
        let exec = Exec {
            g: &mut g,
            now_ns: now,
        };
        exec.check_mutability(OP)?;
        let Some(hold) = g.semaphores.get_semaphore_info(initiated_id).cloned() else {
            return Err(SemaphoreOpError::Caller(format!(
                "{OP}: invalid history action"
            )));
        };
        g.push_event(EventType::SemaphoreReleased, now, |e| {
            e.semaphore_released_event_attributes = Some(SemaphoreReleasedEventAttributes {
                initiated_event_id: initiated_id,
                decision_task_completed_event_id: completed_id,
                token_id: hold.token_id,
            });
        });
        g.gen_semaphore_release_task(&hold);
        g.delete_semaphore_hold(initiated_id);
        Ok(())
    }

    /// Whether the run holds or waits for `name` (Go `GetSemaphoreInfoByName`).
    pub fn has_semaphore_named(&self, name: &str) -> bool {
        self.inner
            .lock()
            .unwrap()
            .semaphores
            .get_semaphore_info_by_name(name)
            .is_some()
    }
}

impl Inner {
    pub(super) fn delete_semaphore_hold(&mut self, initiated_id: i64) {
        let mut semaphores = std::mem::take(&mut self.semaphores);
        let _ = semaphores.delete_semaphore_info(&mut Exec { g: self, now_ns: 0 }, initiated_id);
        self.semaphores = semaphores;
    }
}

/// `SemaphoreInfoRecord` <-> library `SemaphoreInfo`.
pub(super) fn to_record(i: &SemaphoreInfo) -> pc::SemaphoreInfoRecord {
    pc::SemaphoreInfoRecord {
        version: i.version,
        initiated_id: i.initiated_id,
        semaphore_name: i.semaphore_name.clone(),
        owner_id: i.owner_id.clone(),
        token_id: i.token_id,
        acquire_deadline_unix_nanos: i.acquire_deadline_unix_nanos,
    }
}

pub(super) fn from_record(r: &pc::SemaphoreInfoRecord) -> SemaphoreInfo {
    SemaphoreInfo {
        version: r.version,
        initiated_id: r.initiated_id,
        semaphore_name: r.semaphore_name.clone(),
        owner_id: r.owner_id.clone(),
        acquire_deadline_unix_nanos: r.acquire_deadline_unix_nanos,
        token_id: r.token_id,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn record_round_trip() {
        let i = SemaphoreInfo {
            version: 3,
            initiated_id: 7,
            semaphore_name: "s".into(),
            owner_id: "o".into(),
            acquire_deadline_unix_nanos: 9,
            token_id: 2,
        };
        assert_eq!(from_record(&to_record(&i)), i);
    }
}
