//! Go `common/reconciliation/invariant` concrete invariants and helpers.
use std::sync::Arc;

use cadence_persistence::history_contract::PersistenceError;
use cadence_persistence::history_reader::{HistoryReadError, ReadHistoryBranchRequest};

use super::domain_cache::{DomainCache, DOMAIN_STATUS_DELETED, DOMAIN_STATUS_DEPRECATED};
use super::entity::{
    AnyEntity, CurrentExecution, Execution, WORKFLOW_STATE_COMPLETED, WORKFLOW_STATE_CORRUPTED,
    WORKFLOW_STATE_CREATED, WORKFLOW_STATE_PREPARING, WORKFLOW_STATE_RUNNING,
};
use super::fetcher::Retryer;
use super::invariant::{
    BoxFut, CheckResult, CheckResultType as C, FixResult, FixResultType as F, Invariant,
    CONCRETE_EXECUTION_EXISTS, HISTORY_EXISTS, HISTORY_INVALID, INACTIVE_DOMAIN_EXISTS,
    MISMATCHED_RECORDS, OPEN_CURRENT_EXECUTION, TIMER_INVALID,
};

pub const FIRST_EVENT_ID: i64 = 1;
/// Go `common.EndEventID`.
pub const END_EVENT_ID: i64 = i64::MAX;
const HISTORY_PAGE_SIZE: i64 = 1;

pub(crate) fn err_str(e: &PersistenceError) -> String {
    super::fetcher::persistence_error_text(e)
}

/// Go `Open`. A Preparing execution can append history before updating its execution row.
pub fn open(state: i32) -> bool {
    matches!(
        state,
        WORKFLOW_STATE_CREATED | WORKFLOW_STATE_RUNNING | WORKFLOW_STATE_PREPARING
    )
}

/// Go `getExecution` (panics for timers like Go).
pub fn get_execution(e: &AnyEntity) -> &Execution {
    match e {
        AnyEntity::Concrete(c) => &c.execution,
        AnyEntity::Current(c) => &c.execution,
        AnyEntity::Timer(_) => panic!("unexpected execution type"),
    }
}

/// Go `ExecutionOpen`.
pub fn execution_open(e: &AnyEntity) -> bool {
    open(get_execution(e).state)
}

#[allow(clippy::result_large_err)]
/// Go `checkBeforeFix`: Some(fix) when no fix is needed or possible.
pub async fn check_before_fix(iv: &dyn Invariant, e: &AnyEntity) -> Result<CheckResult, FixResult> {
    let r = iv.check(e).await;
    match r.check_result_type {
        C::Healthy => Err(FixResult {
            check_result: r,
            ..FixResult::new(
                F::Skipped,
                iv.name(),
                "skipped fix because execution was healthy",
                "",
            )
        }),
        C::Failed => Err(FixResult {
            check_result: r,
            ..FixResult::new(F::Failed, iv.name(), "failed fix because check failed", "")
        }),
        C::Corrupted => Ok(r),
    }
}

/// Go `DeleteExecution` (InvariantName and CheckResult are set by callers).
pub async fn delete_execution(e: &AnyEntity, pr: &Retryer, dc: &dyn DomainCache) -> FixResult {
    let ex = get_execution(e);
    if let Err(err) = dc.get_domain_name(&ex.domain_id) {
        return FixResult::new(F::Failed, "", "failed to fetch domainName", err);
    }
    if let Err(err) = pr
        .delete_workflow_execution(&ex.domain_id, &ex.workflow_id, &ex.run_id)
        .await
    {
        return FixResult::new(
            F::Failed,
            "",
            "failed to delete concrete workflow execution",
            err_str(&err),
        );
    }
    if let Err(err) = pr
        .delete_current_workflow_execution(&ex.domain_id, &ex.workflow_id, &ex.run_id)
        .await
    {
        return FixResult::new(
            F::Failed,
            "",
            "failed to delete current workflow execution",
            err_str(&err),
        );
    }
    FixResult::new(F::Fixed, "", "", "")
}

/// Shared Go `Fix` body: checkBeforeFix then DeleteExecution.
pub async fn fix_by_delete(
    iv: &dyn Invariant,
    e: &AnyEntity,
    pr: &Retryer,
    dc: &dyn DomainCache,
) -> FixResult {
    let check = match check_before_fix(iv, e).await {
        Ok(c) => c,
        Err(f) => return f,
    };
    let mut f = delete_execution(e, pr, dc).await;
    f.check_result = check;
    f.invariant_name = iv.name().into();
    f
}

/// Go `ExecutionStillExists`.
pub async fn execution_still_exists(
    ex: &Execution,
    pr: &Retryer,
    dc: &dyn DomainCache,
) -> Result<bool, String> {
    dc.get_domain_name(&ex.domain_id)?;
    match pr
        .get_workflow_execution(&ex.domain_id, &ex.workflow_id, &ex.run_id)
        .await
    {
        Ok(_) => Ok(true),
        Err(PersistenceError::EntityNotExists(_)) => Ok(false),
        Err(e) => Err(err_str(&e)),
    }
}

/// Go `ExecutionStillOpen`.
pub async fn execution_still_open(
    ex: &Execution,
    pr: &Retryer,
    dc: &dyn DomainCache,
) -> Result<bool, String> {
    dc.get_domain_name(&ex.domain_id)?;
    match pr
        .get_workflow_execution(&ex.domain_id, &ex.workflow_id, &ex.run_id)
        .await
    {
        Ok(s) => Ok(open(s.execution_info.state)),
        Err(PersistenceError::EntityNotExists(_)) => Ok(false),
        Err(e) => Err(err_str(&e)),
    }
}

fn failed(name: &str, info: &str, details: impl Into<String>) -> CheckResult {
    CheckResult::new(C::Failed, name, info, details)
}

const CONTEXT_ERROR: &str = "failed to check: context expired or cancelled";

fn check_context(pr: &Retryer, name: &str) -> Option<CheckResult> {
    pr.context_error()
        .map(|error| failed(name, CONTEXT_ERROR, error))
}

fn fix_context(pr: &Retryer, name: &str) -> Option<FixResult> {
    pr.context_error()
        .map(|error| FixResult::new(F::Failed, name, CONTEXT_ERROR, error))
}

macro_rules! fix_by_delete_impl {
    () => {
        fn fix<'a>(&'a self, e: &'a AnyEntity) -> BoxFut<'a, FixResult> {
            Box::pin(async move {
                if let Some(result) = fix_context(&self.pr, self.name()) {
                    return result;
                }
                fix_by_delete(self, e, &self.pr, &*self.dc).await
            })
        }
    };
}

/// Go `historyExists`.
pub struct HistoryExists {
    pub pr: Retryer,
    pub dc: Arc<dyn DomainCache>,
}

impl Invariant for HistoryExists {
    fn check<'a>(&'a self, e: &'a AnyEntity) -> BoxFut<'a, CheckResult> {
        Box::pin(async move {
            let n = self.name();
            if let Some(result) = check_context(&self.pr, n) {
                return result;
            }
            let AnyEntity::Concrete(ce) = e else {
                return failed(n, "failed to check: expected concrete execution", "");
            };
            if let Err(err) = self.dc.get_domain_name(&ce.execution.domain_id) {
                return failed(n, "failed to check: expected DomainName", err);
            }
            let read = self
                .pr
                .read_history_branch(ReadHistoryBranchRequest {
                    branch_token: ce.branch_token.clone(),
                    min_event_id: FIRST_EVENT_ID,
                    max_event_id: FIRST_EVENT_ID + 1,
                    page_size: HISTORY_PAGE_SIZE,
                    next_page_token: Vec::new(),
                    shard_id: ce.execution.shard_id,
                })
                .await;
            match execution_still_exists(&ce.execution, &self.pr, &*self.dc).await {
                Err(err) => {
                    return failed(n, "failed to check if concrete execution still exists", err)
                }
                Ok(false) => return CheckResult::new(
                    C::Healthy,
                    n,
                    "determined execution was healthy because concrete execution no longer exists",
                    "",
                ),
                Ok(true) => {}
            }
            match read {
                Err(HistoryReadError::EntityNotExists(err)) => CheckResult::new(
                    C::Corrupted,
                    n,
                    "concrete execution exists but history does not exist",
                    err,
                ),
                Err(err) => failed(n, "failed to verify if history exists", err.to_string()),
                Ok(r) if r.batches.iter().all(|b| b.is_empty()) => CheckResult::new(
                    C::Corrupted,
                    n,
                    "concrete execution exists but got empty history",
                    "",
                ),
                Ok(_) => CheckResult::new(C::Healthy, n, "", ""),
            }
        })
    }
    fix_by_delete_impl!();
    fn name(&self) -> &'static str {
        HISTORY_EXISTS
    }
}

/// Go `inactiveDomainExists`.
pub struct InactiveDomainExists {
    pub pr: Retryer,
    pub dc: Arc<dyn DomainCache>,
}

impl Invariant for InactiveDomainExists {
    fn check<'a>(&'a self, e: &'a AnyEntity) -> BoxFut<'a, CheckResult> {
        Box::pin(async move {
            let n = self.name();
            if let Some(result) = check_context(&self.pr, n) {
                return result;
            }
            let AnyEntity::Concrete(ce) = e else {
                return failed(n, "failed to check: expected concrete execution", "");
            };
            let d = match self.dc.get_domain_by_id(&ce.execution.domain_id) {
                Ok(d) => d,
                Err(err) => return failed(n, "failed to check: expected Domain", err),
            };
            if d.status == DOMAIN_STATUS_DEPRECATED || d.status == DOMAIN_STATUS_DELETED {
                return CheckResult::new(
                    C::Corrupted,
                    n,
                    "domain is not active",
                    "The domain has been deprecated or deleted",
                );
            }
            CheckResult::new(
                C::Healthy,
                n,
                "workflow's domain is active",
                "workflow's domain is active",
            )
        })
    }
    fix_by_delete_impl!();
    fn name(&self) -> &'static str {
        INACTIVE_DOMAIN_EXISTS
    }
}

/// Go `openCurrentExecution`.
pub struct OpenCurrentExecution {
    pub pr: Retryer,
    pub dc: Arc<dyn DomainCache>,
}

impl Invariant for OpenCurrentExecution {
    fn check<'a>(&'a self, e: &'a AnyEntity) -> BoxFut<'a, CheckResult> {
        Box::pin(async move {
            let n = self.name();
            if let Some(result) = check_context(&self.pr, n) {
                return result;
            }
            let AnyEntity::Concrete(ce) = e else {
                return failed(n, "failed to check: expected concrete execution", "");
            };
            let ex = &ce.execution;
            if !open(ex.state) {
                return CheckResult::new(C::Healthy, n, "", "");
            }
            if let Err(err) = self.dc.get_domain_name(&ex.domain_id) {
                return failed(n, "failed to fetch Domain Name", err);
            }
            let current = self
                .pr
                .get_current_execution(&ex.domain_id, &ex.workflow_id)
                .await;
            match execution_still_open(ex, &self.pr, &*self.dc).await {
                Err(err) => {
                    return failed(
                        n,
                        "failed to check if concrete execution is still open",
                        err,
                    )
                }
                Ok(false) => return CheckResult::new(C::Healthy, n, "", ""),
                Ok(true) => {}
            }
            match current {
                Err(PersistenceError::EntityNotExists(message)) => CheckResult::new(
                    C::Corrupted,
                    n,
                    "execution is open without having current execution",
                    message,
                ),
                Err(err) => failed(
                    n,
                    "failed to check if current execution exists",
                    err_str(&err),
                ),
                Ok(c) if c.run_id != ex.run_id => CheckResult::new(
                    C::Corrupted,
                    n,
                    "execution is open but current points at a different execution",
                    format!("current points at {}", c.run_id),
                ),
                Ok(_) => CheckResult::new(C::Healthy, n, "", ""),
            }
        })
    }
    fix_by_delete_impl!();
    fn name(&self) -> &'static str {
        OPEN_CURRENT_EXECUTION
    }
}

/// Go `concreteExecutionExists` (current executions).
pub struct ConcreteExecutionExists {
    pub pr: Retryer,
    pub dc: Arc<dyn DomainCache>,
}

impl ConcreteExecutionExists {
    /// Go `validateCurrentRunID`: Ok(updated execution) or a final check result.
    async fn validate_current_run_id(
        &self,
        ce: &CurrentExecution,
    ) -> Result<CurrentExecution, CheckResult> {
        let n = self.name();
        if let Err(err) = self.dc.get_domain_name(&ce.execution.domain_id) {
            return Err(failed(n, "failed to fetch domainName", err));
        }
        let resp = match self
            .pr
            .get_current_execution(&ce.execution.domain_id, &ce.execution.workflow_id)
            .await
        {
            Ok(r) => r,
            Err(e @ PersistenceError::EntityNotExists(_)) => {
                return Err(CheckResult::new(
                    C::Healthy,
                    n,
                    "current execution does not exist.",
                    err_str(&e),
                ))
            }
            Err(e) => return Err(failed(n, "failed to get current execution.", err_str(&e))),
        };
        let mut ce = ce.clone();
        if ce.current_run_id.is_empty() {
            ce.current_run_id = resp.run_id.clone();
        }
        if ce.current_run_id != resp.run_id {
            return Err(CheckResult::new(C::Healthy, n, "", ""));
        }
        Ok(ce)
    }
}

impl Invariant for ConcreteExecutionExists {
    fn check<'a>(&'a self, e: &'a AnyEntity) -> BoxFut<'a, CheckResult> {
        Box::pin(async move {
            let n = self.name();
            if let Some(result) = check_context(&self.pr, n) {
                return result;
            }
            let AnyEntity::Current(ce) = e else {
                return failed(n, "failed to check: expected current execution", "");
            };
            let mut ce = ce.clone();
            if ce.current_run_id.is_empty() {
                ce = match self.validate_current_run_id(&ce).await {
                    Ok(c) => c,
                    Err(r) => return r,
                };
            }
            if let Err(err) = self.dc.get_domain_name(&ce.execution.domain_id) {
                return failed(n, "Failed to fetch Domain Name", err);
            }
            let x = &ce.execution;
            match self
                .pr
                .is_workflow_execution_exists(&x.domain_id, &x.workflow_id, &ce.current_run_id)
                .await
            {
                Err(err) => failed(
                    n,
                    "failed to check if concrete execution exists",
                    err_str(&err),
                ),
                Ok(false) => {
                    if let Err(r) = self.validate_current_run_id(&ce).await {
                        return r;
                    }
                    CheckResult::new(
                        C::Corrupted,
                        n,
                        "execution is open without having concrete execution",
                        format!(
                            "concrete execution not found. WorkflowId: {}, RunId: {}",
                            x.workflow_id, ce.current_run_id
                        ),
                    )
                }
                Ok(true) => CheckResult::new(C::Healthy, n, "", ""),
            }
        })
    }

    fn fix<'a>(&'a self, e: &'a AnyEntity) -> BoxFut<'a, FixResult> {
        Box::pin(async move {
            let n = self.name();
            if let Some(result) = fix_context(&self.pr, n) {
                return result;
            }
            let AnyEntity::Current(ce) = e else {
                return FixResult::new(
                    F::Failed,
                    n,
                    "failed to fix: expected current execution",
                    "",
                );
            };
            let mut ce = ce.clone();
            if ce.current_run_id.is_empty() {
                ce = match self.validate_current_run_id(&ce).await {
                    Ok(c) => c,
                    Err(r) => {
                        return FixResult {
                            check_result: r,
                            ..FixResult::new(F::Skipped, n, "", "")
                        }
                    }
                };
            }
            let entity = AnyEntity::Current(ce.clone());
            let check = match check_before_fix(self, &entity).await {
                Ok(c) => c,
                Err(f) => return f,
            };
            let x = &ce.execution;
            if let Err(err) = self.dc.get_domain_name(&x.domain_id) {
                return FixResult::new(F::Failed, n, "failed to fetch Domain Name", err);
            }
            if let Err(err) = self
                .pr
                .delete_current_workflow_execution(&x.domain_id, &x.workflow_id, &ce.current_run_id)
                .await
            {
                return FixResult::new(
                    F::Failed,
                    n,
                    "failed to delete current workflow execution",
                    err_str(&err),
                );
            }
            FixResult {
                check_result: check,
                ..FixResult::new(F::Fixed, n, "", "")
            }
        })
    }

    fn name(&self) -> &'static str {
        CONCRETE_EXECUTION_EXISTS
    }
}

/// Go `mismatchedRecords`.
pub struct MismatchedRecords {
    pub pr: Retryer,
    pub dc: Arc<dyn DomainCache>,
}

impl Invariant for MismatchedRecords {
    fn check<'a>(&'a self, e: &'a AnyEntity) -> BoxFut<'a, CheckResult> {
        Box::pin(async move {
            let n = self.name();
            if let Some(result) = check_context(&self.pr, n) {
                return result;
            }
            let AnyEntity::Concrete(ce) = e else {
                return failed(n, "failed to check: expected concrete execution", "");
            };
            let x = &ce.execution;
            if let Err(err) = self.dc.get_domain_name(&x.domain_id) {
                return failed(n, "failed to check: expected DomainName", err);
            }
            let current = match self
                .pr
                .get_current_execution(&x.domain_id, &x.workflow_id)
                .await
            {
                Ok(c) => c,
                Err(err) => {
                    return failed(n, "failed to get current execution record", err_str(&err))
                }
            };
            let concrete = match self
                .pr
                .get_workflow_execution(&x.domain_id, &x.workflow_id, &x.run_id)
                .await
            {
                Ok(c) => c,
                Err(err) => return failed(n, "failed to get workflow execution", err_str(&err)),
            };
            if current.run_id != x.run_id {
                return CheckResult::new(C::Healthy, n, "", "");
            }
            if concrete.execution_info.close_status != current.close_status {
                return CheckResult::new(
                    C::Corrupted,
                    n,
                    "current record does not agree with concrete record about workflow being closed",
                    format!("current: {} concrete: {}", current.close_status, concrete.execution_info.close_status),
                );
            }
            CheckResult::new(C::Healthy, n, "", "")
        })
    }
    fix_by_delete_impl!();
    fn name(&self) -> &'static str {
        MISMATCHED_RECORDS
    }
}

/// Go `historyInvalid`.
pub struct HistoryInvalid {
    pub pr: Retryer,
    pub dc: Arc<dyn DomainCache>,
}

impl Invariant for HistoryInvalid {
    fn check<'a>(&'a self, e: &'a AnyEntity) -> BoxFut<'a, CheckResult> {
        Box::pin(async move {
            let n = self.name();
            if let Some(result) = check_context(&self.pr, n) {
                return result;
            }
            let AnyEntity::Concrete(ce) = e else {
                return failed(n, "failed to check: expected concrete execution", "");
            };
            let x = &ce.execution;
            if let Err(err) = self.dc.get_domain_name(&x.domain_id) {
                return failed(n, "failed to check: expected DomainName", err);
            }
            let mut token = Vec::new();
            let mut last_event_id = 0i64;
            loop {
                let resp = self
                    .pr
                    .read_history_branch(ReadHistoryBranchRequest {
                        branch_token: ce.branch_token.clone(),
                        min_event_id: FIRST_EVENT_ID,
                        max_event_id: i64::MAX,
                        page_size: 100,
                        next_page_token: token.clone(),
                        shard_id: x.shard_id,
                    })
                    .await;
                let resp = match resp {
                    Ok(r) => r,
                    Err(HistoryReadError::DataInconsistency(err)) => {
                        return CheckResult::new(C::Corrupted, n, "corrupt history", err)
                    }
                    Err(err) => return failed(n, "failed to read history", err.to_string()),
                };
                if let Some(ev) = resp.batches.iter().flatten().last() {
                    last_event_id = ev.event_id;
                }
                if resp.next_page_token.is_empty() {
                    break;
                }
                token = resp.next_page_token;
            }
            if last_event_id == 0 {
                return CheckResult::new(
                    C::Corrupted,
                    n,
                    "empty history",
                    "no history events found for workflow",
                );
            }
            let wf = match self
                .pr
                .get_workflow_execution(&x.domain_id, &x.workflow_id, &x.run_id)
                .await
            {
                Ok(w) => w,
                Err(err) => return failed(n, "failed to get workflow execution", err_str(&err)),
            };
            let expected = wf.execution_info.next_event_id - 1;
            if !open(wf.execution_info.state) && last_event_id != expected {
                return CheckResult::new(
                    C::Corrupted,
                    n,
                    "event count mismatch",
                    format!("history has last event ID {last_event_id} but execution record expects {expected}"),
                );
            }
            CheckResult::new(C::Healthy, n, "", "")
        })
    }
    fix_by_delete_impl!();
    fn name(&self) -> &'static str {
        HISTORY_INVALID
    }
}

/// Go `timerInvalid`.
pub struct TimerInvalid {
    pub pr: Retryer,
    pub dc: Arc<dyn DomainCache>,
}

impl Invariant for TimerInvalid {
    fn check<'a>(&'a self, e: &'a AnyEntity) -> BoxFut<'a, CheckResult> {
        Box::pin(async move {
            let n = self.name();
            if let Some(result) = check_context(&self.pr, n) {
                return result;
            }
            let AnyEntity::Timer(t) = e else {
                return failed(n, "failed to check: expected timer entity", "");
            };
            if self.dc.get_domain_name(&t.domain_id).is_err() {
                return failed(n, "failed to check: expected Domain Name", "");
            }
            match self
                .pr
                .get_workflow_execution(&t.domain_id, &t.workflow_id, &t.run_id)
                .await
            {
                Err(PersistenceError::EntityNotExists(_)) => CheckResult::new(
                    C::Corrupted,
                    n,
                    "timer scheduled for non existing workflow",
                    "",
                ),
                Err(_) => failed(n, "failed to get workflow for timer", ""),
                Ok(w)
                    if matches!(
                        w.execution_info.state,
                        WORKFLOW_STATE_COMPLETED | WORKFLOW_STATE_CORRUPTED
                    ) =>
                {
                    CheckResult::new(
                        C::Corrupted,
                        n,
                        "timer scheduled for workflow in final state",
                        "",
                    )
                }
                Ok(_) => CheckResult::new(C::Healthy, n, "", ""),
            }
        })
    }

    fn fix<'a>(&'a self, e: &'a AnyEntity) -> BoxFut<'a, FixResult> {
        Box::pin(async move {
            let n = self.name();
            if let Some(result) = fix_context(&self.pr, n) {
                return result;
            }
            let check = match check_before_fix(self, e).await {
                Ok(c) => c,
                Err(f) => return f,
            };
            let AnyEntity::Timer(t) = e else {
                unreachable!("check accepted a non-timer")
            };
            if t.task_type != super::fetcher::TASK_TYPE_USER_TIMER {
                return FixResult::new(F::Skipped, n, "timer is not a TaskTypeUserTimer", "");
            }
            let ts = t
                .visibility_timestamp
                .timestamp_nanos_opt()
                .unwrap_or_default();
            if let Err(err) = self.pr.complete_timer_task(ts, t.task_id).await {
                return FixResult::new(F::Failed, n, err_str(&err), "");
            }
            FixResult {
                check_result: check,
                ..FixResult::new(F::Fixed, n, "", "")
            }
        })
    }

    fn name(&self) -> &'static str {
        TIMER_INVALID
    }
}
