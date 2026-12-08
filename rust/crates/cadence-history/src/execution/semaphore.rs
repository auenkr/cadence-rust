//! Semaphore mutable-state transitions from Go's execution semaphore methods.
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SemaphoreInfo {
    pub version: i64,
    pub initiated_id: i64,
    pub semaphore_name: String,
    pub owner_id: String,
    pub acquire_deadline_unix_nanos: i64,
    pub token_id: i32,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SemaphoreEventAttributes {
    AcquireInitiated {
        decision_completed_event_id: i64,
        semaphore_name: String,
        wait_timeout_seconds: i32,
        control: Vec<u8>,
    },
    Acquired {
        initiated_event_id: i64,
        token_id: i32,
    },
    Released {
        initiated_event_id: i64,
    },
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SemaphoreEvent {
    pub id: i64,
    pub version: i64,
    pub timestamp_unix_nanos: i64,
    pub attributes: SemaphoreEventAttributes,
}
impl SemaphoreInfo {
    pub(super) fn from_initiation(
        workflow_id: &str,
        run_id: &str,
        event: &SemaphoreEvent,
    ) -> Option<Self> {
        let SemaphoreEventAttributes::AcquireInitiated {
            semaphore_name,
            wait_timeout_seconds,
            ..
        } = &event.attributes
        else {
            return None;
        };
        let deadline = event
            .timestamp_unix_nanos
            .saturating_add(i64::from(*wait_timeout_seconds) * 1_000_000_000);
        Some(Self {
            version: event.version,
            initiated_id: event.id,
            semaphore_name: semaphore_name.clone(),
            owner_id: cadence_common::semaphore::Owner {
                workflow_id: workflow_id.into(),
                run_id: run_id.into(),
                hold_id: event.id,
            }
            .encode(),
            acquire_deadline_unix_nanos: deadline.div_euclid(1_000_000).saturating_mul(1_000_000),
            token_id: 0,
        })
    }
}

impl SemaphoreEvent {
    pub(super) fn from_initiation(event: &cadence_api::service_types::HistoryEvent) -> Self {
        let attributes = event
            .semaphore_acquire_initiated_event_attributes
            .clone()
            .unwrap_or_default();
        Self {
            id: event.event_id,
            version: event.version,
            timestamp_unix_nanos: event.timestamp.unwrap_or_default(),
            attributes: SemaphoreEventAttributes::AcquireInitiated {
                decision_completed_event_id: attributes.decision_task_completed_event_id,
                semaphore_name: attributes.semaphore_name,
                wait_timeout_seconds: attributes.wait_timeout_seconds.unwrap_or_default(),
                control: attributes.control,
            },
        }
    }
}

pub trait SemaphoreExecution {
    type Error;
    fn check_mutability(&self, operation: &'static str) -> Result<(), Self::Error>;
    fn workflow_id(&self) -> &str;
    fn run_id(&self) -> &str;
    fn add_semaphore_event(&mut self, attributes: SemaphoreEventAttributes) -> SemaphoreEvent;
    fn caller_error(&self, operation: &'static str) -> Self::Error;
    fn internal_error(&self, operation: &'static str) -> Self::Error;
    fn missing_semaphore_info(&self) -> Self::Error;
    fn log_missing_hold(&mut self, initiated_id: i64);
}
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SemaphoreState {
    pub pending: BTreeMap<i64, SemaphoreInfo>,
    pub updates: BTreeMap<i64, SemaphoreInfo>,
    pub deletes: BTreeSet<i64>,
}
impl SemaphoreState {
    pub fn get_semaphore_info(&self, id: i64) -> Option<&SemaphoreInfo> {
        self.pending.get(&id)
    }
    pub fn get_semaphore_info_by_name(&self, name: &str) -> Option<&SemaphoreInfo> {
        self.pending
            .values()
            .find(|info| info.semaphore_name == name)
    }
    pub fn get_pending_semaphore_infos(&self) -> &BTreeMap<i64, SemaphoreInfo> {
        &self.pending
    }
    pub fn upsert_semaphore_info(&mut self, info: SemaphoreInfo) {
        self.pending.insert(info.initiated_id, info.clone());
        self.updates.insert(info.initiated_id, info);
    }
    pub fn delete_semaphore_info<S: SemaphoreExecution>(
        &mut self,
        execution: &mut S,
        id: i64,
    ) -> Result<(), S::Error> {
        if self.remove_hold(id).is_none() {
            execution.log_missing_hold(id);
        }
        Ok(())
    }
    pub(super) fn remove_hold(&mut self, id: i64) -> Option<SemaphoreInfo> {
        self.updates.remove(&id);
        self.deletes.insert(id);
        self.pending.remove(&id)
    }
    pub fn add_semaphore_acquire_initiated_event<S: SemaphoreExecution>(
        &mut self,
        execution: &mut S,
        decision_completed_event_id: i64,
        name: String,
        wait_timeout_seconds: i32,
        control: Vec<u8>,
    ) -> Result<(SemaphoreEvent, SemaphoreInfo), S::Error> {
        const OP: &str = "add-semaphore-acquire-initiated-event";
        execution.check_mutability(OP)?;
        if !self.pending.is_empty() {
            return Err(execution.caller_error(OP));
        }
        let event = execution.add_semaphore_event(SemaphoreEventAttributes::AcquireInitiated {
            decision_completed_event_id,
            semaphore_name: name,
            wait_timeout_seconds,
            control,
        });
        let info = self.replicate_semaphore_acquire_initiated_event(execution, &event)?;
        Ok((event, info))
    }
    pub fn replicate_semaphore_acquire_initiated_event<S: SemaphoreExecution>(
        &mut self,
        execution: &S,
        event: &SemaphoreEvent,
    ) -> Result<SemaphoreInfo, S::Error> {
        let info =
            SemaphoreInfo::from_initiation(execution.workflow_id(), execution.run_id(), event)
                .ok_or_else(|| execution.internal_error("add-semaphore-acquire-initiated-event"))?;
        self.upsert_semaphore_info(info.clone());
        Ok(info)
    }
    pub fn add_semaphore_acquired_event<S: SemaphoreExecution>(
        &mut self,
        execution: &mut S,
        initiated_event_id: i64,
        token_id: i32,
    ) -> Result<SemaphoreEvent, S::Error> {
        const OP: &str = "add-semaphore-acquired-event";
        execution.check_mutability(OP)?;
        if self
            .get_semaphore_info(initiated_event_id)
            .is_none_or(|info| info.token_id > 0)
        {
            return Err(execution.internal_error(OP));
        }
        let event = execution.add_semaphore_event(SemaphoreEventAttributes::Acquired {
            initiated_event_id,
            token_id,
        });
        self.replicate_semaphore_acquired_event(execution, &event)?;
        Ok(event)
    }
    pub fn replicate_semaphore_acquired_event<S: SemaphoreExecution>(
        &mut self,
        execution: &S,
        event: &SemaphoreEvent,
    ) -> Result<(), S::Error> {
        let SemaphoreEventAttributes::Acquired {
            initiated_event_id,
            token_id,
        } = event.attributes
        else {
            return Err(execution.internal_error("add-semaphore-acquired-event"));
        };
        let mut info = self
            .get_semaphore_info(initiated_event_id)
            .cloned()
            .ok_or_else(|| execution.missing_semaphore_info())?;
        info.version = event.version;
        info.token_id = token_id;
        self.upsert_semaphore_info(info);
        Ok(())
    }
    pub fn replicate_semaphore_released_event<S: SemaphoreExecution>(
        &mut self,
        execution: &mut S,
        event: &SemaphoreEvent,
    ) -> Result<(), S::Error> {
        let SemaphoreEventAttributes::Released { initiated_event_id } = event.attributes else {
            return Err(execution.internal_error("SemaphoreReleased"));
        };
        self.delete_semaphore_info(execution, initiated_event_id)
    }
}
