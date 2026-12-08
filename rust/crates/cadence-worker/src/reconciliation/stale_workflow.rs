//! Go `common/reconciliation/invariant/stale_workflow.go`.
use std::sync::Arc;
use std::time::Duration;

use cadence_api::service_types::{HistoryEvent, WorkflowExecutionStartedEventAttributes};
use cadence_persistence::history_contract::WorkflowSnapshot;
use cadence_persistence::history_reader::ReadHistoryBranchRequest;
use chrono::{DateTime, TimeZone, Utc};

use super::domain_cache::DomainCache;
use super::entity::{AnyEntity, WORKFLOW_STATE_CREATED, WORKFLOW_STATE_RUNNING};
use super::fetcher::{completion_event_timestamp, current_branch_token, events, Retryer};
use super::invariant::{
    BoxFut, CheckResult, CheckResultType as C, FixResult, FixResultType as F, Invariant,
    STALE_WORKFLOW,
};
use super::invariants::{delete_execution, err_str, END_EVENT_ID, FIRST_EVENT_ID};

/// Go `persistence.WorkflowStateCompleted` / `WorkflowStateZombie`.
const WORKFLOW_STATE_COMPLETED: i32 = 2;
const WORKFLOW_STATE_ZOMBIE: i32 = 3;
const MAX_RETENTION_DAYS: i32 = 200;
const DAY_NANOS: i128 = 24 * 3600 * 1_000_000_000;
/// Go's zero `time.Time` (0001-01-01) in Unix nanoseconds.
const GO_ZERO_TIME_NANOS: i128 = -62_135_596_800 * 1_000_000_000;

/// Go `time.Date(2015, 0, 0, ...)` normalizes to 2014-11-30.
fn impossibly_old() -> i128 {
    nanos(Utc.with_ymd_and_hms(2014, 11, 30, 0, 0, 0).unwrap())
}
/// Go `time.Date(2100, 0, 0, ...)` normalizes to 2099-11-30.
fn impossibly_future() -> i128 {
    nanos(Utc.with_ymd_and_hms(2099, 11, 30, 0, 0, 0).unwrap())
}

fn nanos(t: DateTime<Utc>) -> i128 {
    t.timestamp() as i128 * 1_000_000_000 + t.timestamp_subsec_nanos() as i128
}

fn now_nanos() -> i128 {
    nanos(Utc::now())
}

fn to_dt(n: i128) -> DateTime<Utc> {
    let secs = n.div_euclid(1_000_000_000) as i64;
    let sub = n.rem_euclid(1_000_000_000) as u32;
    DateTime::from_timestamp(secs, sub).unwrap_or_default()
}

/// Go `time.DateOnly`.
fn date_only(n: i128) -> String {
    to_dt(n).format("%Y-%m-%d").to_string()
}

/// Go `time.Time.String()`.
fn go_time(n: i128) -> String {
    let t = to_dt(n);
    let sub = t.timestamp_subsec_nanos();
    let frac = if sub == 0 {
        String::new()
    } else {
        format!(".{sub:09}").trim_end_matches('0').to_string()
    };
    format!("{}{} +0000 UTC", t.format("%Y-%m-%d %H:%M:%S"), frac)
}

/// Go `staleWorkflowCheck`.
pub struct StaleWorkflow {
    pub pr: Retryer,
    pub dc: Arc<dyn DomainCache>,
}

fn failed(info: &str, details: impl Into<String>) -> CheckResult {
    CheckResult::new(C::Failed, STALE_WORKFLOW, info, details)
}

impl StaleWorkflow {
    async fn check_inner(&self, e: &AnyEntity) -> (bool, CheckResult) {
        let AnyEntity::Concrete(ce) = e else {
            return (false, failed("expected concrete execution", ""));
        };
        let x = &ce.execution;
        if x.workflow_id.is_empty() || x.run_id.is_empty() || x.domain_id.is_empty() {
            return (false, failed("missing critical data", ""));
        }
        let wf = match self
            .pr
            .get_workflow_execution(&x.domain_id, &x.workflow_id, &x.run_id)
            .await
        {
            Ok(w) => w,
            Err(err) => {
                return (
                    false,
                    failed("failed to get concrete execution record", err_str(&err)),
                )
            }
        };
        let (past, result) = self.check_age(&wf).await;
        if past && result.check_result_type == C::Corrupted {
            return (true, result);
        }
        (false, result)
    }

    /// Go `CheckAge`.
    pub async fn check_age(&self, wf: &WorkflowSnapshot) -> (bool, CheckResult) {
        let info = &wf.execution_info;
        let (retention, domain_name) = match self.dc.get_domain_by_id(&info.domain_id) {
            Ok(d) => (d.get_retention_days(&info.workflow_id), d.name),
            Err(err) => {
                return (
                    false,
                    failed(
                        "unable to get domain retention",
                        format!("domain: {}, name: , err: {}", info.domain_id, err),
                    ),
                )
            }
        };
        if retention <= 0 {
            return (
                false,
                failed(
                    "non-positive retention days in domain",
                    format!("domain: {}, name: {}", info.domain_id, domain_name),
                ),
            );
        }
        if retention > MAX_RETENTION_DAYS {
            return (
                false,
                failed(
                    "irrationally-large retention days in domain",
                    format!(
                        "domain: {}, name: {}, days: {}, max: {}",
                        info.domain_id, domain_name, retention, MAX_RETENTION_DAYS
                    ),
                ),
            );
        }
        let max_lifespan = retention as i128 * DAY_NANOS + 10 * DAY_NANOS;
        let log_stale = |state: &str, expected: i128| {
            eprintln!(
                "scanner found stale {state} workflow wid={} rid={} domain_name={} domain_id={} started_at={} expected_cleanup_at={} state={state}",
                info.workflow_id,
                info.run_id,
                domain_name,
                info.domain_id,
                date_only(start_nanos(wf)),
                date_only(expected)
            );
        };
        if info.state == WORKFLOW_STATE_RUNNING || info.state == WORKFLOW_STATE_CREATED {
            let (stale, expected, r) = self.check_running_age(wf, max_lifespan, &domain_name).await;
            if stale {
                log_stale("running", expected);
            }
            (stale, r)
        } else if info.state == WORKFLOW_STATE_ZOMBIE {
            let (stale, expected, mut r) =
                self.check_running_age(wf, max_lifespan, &domain_name).await;
            r.info = r.info.replacen("running workflow", "zombie workflow", 1);
            r.info_details = r
                .info_details
                .replacen("running workflow", "zombie workflow", 1);
            if stale {
                log_stale("zombie", expected);
            }
            (stale, r)
        } else if info.state == WORKFLOW_STATE_COMPLETED {
            let (stale, expected, r) = self.check_closed_age(wf, max_lifespan, &domain_name).await;
            if stale {
                log_stale("closed", expected);
            }
            (stale, r)
        } else {
            (
                false,
                failed(
                    "unhandled workflow state",
                    format!("info.State value: {}", info.state),
                ),
            )
        }
    }

    async fn check_running_age(
        &self,
        wf: &WorkflowSnapshot,
        max_lifespan: i128,
        domain_name: &str,
    ) -> (bool, i128, CheckResult) {
        let first = match self.first_event(wf, domain_name).await {
            Ok(f) => f,
            Err(r) => return (false, 0, r),
        };
        let started_at = start_nanos(wf);
        let timeout =
            (wf.execution_info.workflow_timeout_nanos as i128 / 1_000_000_000) * 1_000_000_000;
        let backoff = first
            .first_decision_task_backoff_seconds
            .unwrap_or_default() as i128
            * 1_000_000_000;
        let times_out_at = started_at + timeout + backoff;
        let cleans_up_at = times_out_at + max_lifespan;
        if let Err(r) = check_time_in_sane_range(times_out_at, "workflow timeout") {
            return (false, 0, r);
        }
        if let Err(r) = check_time_in_sane_range(cleans_up_at, "workflow cleanup time") {
            return (false, 0, r);
        }
        if cleans_up_at < now_nanos() {
            return (
                true,
                cleans_up_at,
                CheckResult::new(
                    C::Corrupted,
                    STALE_WORKFLOW,
                    "stale running workflow",
                    format!(
                        "running workflow should have timed out by {} and been cleaned up by {}, but it still exists",
                        date_only(times_out_at),
                        date_only(cleans_up_at)
                    ),
                ),
            );
        }
        (
            false,
            cleans_up_at,
            CheckResult::new(
                C::Healthy,
                STALE_WORKFLOW,
                "running workflow is within expiration window",
                "",
            ),
        )
    }

    async fn check_closed_age(
        &self,
        wf: &WorkflowSnapshot,
        max_lifespan: i128,
        domain_name: &str,
    ) -> (bool, i128, CheckResult) {
        let closed = match self.close_event_time(wf, domain_name).await {
            Ok(c) => c,
            Err(result) => {
                let (stale, expected, rr) =
                    self.check_running_age(wf, max_lifespan, domain_name).await;
                let from = "running workflow";
                let to = "completed workflow (err, treating as running)";
                return (
                    stale,
                    expected,
                    CheckResult::new(
                        rr.check_result_type,
                        &rr.invariant_name,
                        format!(
                            "{}. closed info: {}",
                            rr.info.replacen(from, to, 1),
                            result.info
                        ),
                        format!(
                            "{}. closed info details: {}",
                            rr.info_details.replacen(from, to, 1),
                            result.info_details
                        ),
                    ),
                );
            }
        };
        if let Err(r) = check_time_in_sane_range(closed, "workflow close") {
            return (false, 0, r);
        }
        let expected = closed + max_lifespan;
        if expected < now_nanos() {
            return (
                true,
                expected,
                CheckResult::new(
                    C::Corrupted,
                    STALE_WORKFLOW,
                    "completed workflow exists beyond retention window",
                    format!(
                        "completed workflow exists beyond retention window, should have disappeared by {}",
                        date_only(expected)
                    ),
                ),
            );
        }
        (
            false,
            expected,
            CheckResult::new(
                C::Healthy,
                STALE_WORKFLOW,
                "completed workflow still within retention + 10-day buffer",
                format!(
                    "completed workflow still within retention + 10-day buffer, closed {} and allowed to exist until {}",
                    go_time(closed),
                    date_only(expected)
                ),
            ),
        )
    }

    async fn first_event(
        &self,
        wf: &WorkflowSnapshot,
        _domain_name: &str,
    ) -> Result<WorkflowExecutionStartedEventAttributes, CheckResult> {
        let branch_token = get_branch_token(wf)?;
        let req = ReadHistoryBranchRequest {
            branch_token: branch_token.clone(),
            min_event_id: FIRST_EVENT_ID,
            max_event_id: FIRST_EVENT_ID + 1,
            page_size: 1,
            next_page_token: Vec::new(),
            shard_id: self.pr.shard_id(),
        };
        let resp =
            match tokio::time::timeout(Duration::from_secs(5), self.pr.without_activity().read_history_branch(req))
                .await
            {
                Ok(Ok(r)) => r,
                Ok(Err(err)) => {
                    return Err(read_err(self.pr.shard_id(), &branch_token, err.to_string()))
                }
                Err(_) => {
                    return Err(read_err(
                        self.pr.shard_id(),
                        &branch_token,
                        "context deadline exceeded".into(),
                    ))
                }
            };
        let evs = events(&resp);
        let Some(first) = evs.first() else {
            return Err(failed(
                "incomplete history, missing first event?",
                format!("got: {evs:?}"),
            ));
        };
        match &first.workflow_execution_started_event_attributes {
            Some(a) => Ok(a.clone()),
            None => Err(failed(
                "missing start event attributes",
                format!("got: {first:?}"),
            )),
        }
    }

    async fn close_event_time(
        &self,
        wf: &WorkflowSnapshot,
        _domain_name: &str,
    ) -> Result<i128, CheckResult> {
        let branch_token = get_branch_token(wf)?;
        let last = match self.get_last_event(&branch_token).await {
            Ok(l) => l,
            Err(err) => return Err(failed("failed to get last event", err)),
        };
        let Some(last) = last else {
            return Err(failed("empty last event, should be impossible", ""));
        };
        let any = last.workflow_execution_canceled_event_attributes.is_some()
            || last.workflow_execution_completed_event_attributes.is_some()
            || last
                .workflow_execution_continued_as_new_event_attributes
                .is_some()
            || last.workflow_execution_failed_event_attributes.is_some()
            || last
                .workflow_execution_terminated_event_attributes
                .is_some()
            || last.workflow_execution_timed_out_event_attributes.is_some();
        if !any {
            return Err(failed(
                "last event is not a completion-type",
                format!("missing data? got: {last:?}"),
            ));
        }
        let Some(ts) = last.timestamp else {
            return Err(failed(
                "last event has a nil timestamp",
                format!("bad data? got: {last:?}"),
            ));
        };
        if let Some(cts) = completion_event_timestamp(wf) {
            if ts != cts {
                return Err(failed(
                    "workflow execution info and final event disagree",
                    format!(
                        "bad data? got execution-completion-event timestamp: {} and final history event timestamp: {}",
                        go_time(ts as i128),
                        go_time(cts as i128)
                    ),
                ));
            }
        }
        let ts = ts as i128;
        check_time_in_sane_range(ts, "last event timestamp")?;
        Ok(ts)
    }

    async fn get_last_event(&self, branch_token: &[u8]) -> Result<Option<HistoryEvent>, String> {
        const MAX_HISTORY_LEN: i64 = 250_000;
        const PAGE_SIZE: i64 = 1000;
        let mut token = Vec::new();
        let mut last = None;
        let mut iter = 0;
        while iter < MAX_HISTORY_LEN / PAGE_SIZE {
            let req = ReadHistoryBranchRequest {
                branch_token: branch_token.to_vec(),
                min_event_id: FIRST_EVENT_ID,
                max_event_id: END_EVENT_ID,
                page_size: PAGE_SIZE,
                next_page_token: token.clone(),
                shard_id: self.pr.shard_id(),
            };
            let resp = match tokio::time::timeout(
                Duration::from_secs(5),
                self.pr.without_activity().read_history_branch(req),
            )
            .await
            {
                Ok(r) => r.map_err(|err| err.to_string())?,
                Err(_) => return Err("context deadline exceeded".into()),
            };
            if let Some(ev) = resp.batches.iter().flatten().last() {
                last = Some(ev.clone());
            }
            if resp.next_page_token.is_empty() {
                return Ok(last);
            }
            token = resp.next_page_token;
            iter += 1;
        }
        Err(format!(
            "exceeded max history requests ({iter}), failing for branch token: {}",
            String::from_utf8_lossy(branch_token)
        ))
    }
}

fn read_err(shard: i32, token: &[u8], err: String) -> CheckResult {
    failed(
        "could not read first event history",
        format!(
            "read branch error for shard: {shard}, token: {}, err: {err}",
            String::from_utf8_lossy(token)
        ),
    )
}

/// Go `StartTimestamp`; an unset (0) start maps to Go's zero time.
fn start_nanos(wf: &WorkflowSnapshot) -> i128 {
    match wf.execution_info.start_time_unix_nanos {
        0 => GO_ZERO_TIME_NANOS,
        n => n as i128,
    }
}

/// Go `getBranchToken`: requires version histories.
fn get_branch_token(wf: &WorkflowSnapshot) -> Result<Vec<u8>, CheckResult> {
    match current_branch_token(wf) {
        Ok(None) => Err(failed("no version histories", "")),
        Err(err) => Err(failed(
            "unable to get current version history",
            format!("err: {err}"),
        )),
        Ok(Some(t)) if t.is_empty() => Err(failed("no current branch token", "")),
        Ok(Some(t)) => Ok(t),
    }
}

/// Go `checkTimeInSaneRange`.
fn check_time_in_sane_range(t: i128, kind: &str) -> Result<(), CheckResult> {
    if t == GO_ZERO_TIME_NANOS {
        return Err(failed(
            "calculated time is zero, failing",
            format!("kind: {kind}"),
        ));
    }
    let (old, fut) = (impossibly_old(), impossibly_future());
    if t < old || t > fut {
        return Err(failed(
            "calculated time seems insane, failing",
            format!(
                "kind: {kind}, expected to be within range: {:?} < actual {:?} < {:?}",
                go_time(old),
                go_time(t),
                go_time(fut)
            ),
        ));
    }
    Ok(())
}

impl Invariant for StaleWorkflow {
    fn check<'a>(&'a self, e: &'a AnyEntity) -> BoxFut<'a, CheckResult> {
        Box::pin(async move { self.check_inner(e).await.1 })
    }

    fn fix<'a>(&'a self, e: &'a AnyEntity) -> BoxFut<'a, FixResult> {
        Box::pin(async move {
            let (delete, cr) = self.check_inner(e).await;
            if cr.check_result_type == C::Healthy {
                return FixResult::new(
                    F::Skipped,
                    STALE_WORKFLOW,
                    format!("no need to fix: {}", cr.info),
                    cr.info_details,
                );
            }
            if cr.check_result_type != C::Corrupted {
                return FixResult::new(
                    F::Failed,
                    STALE_WORKFLOW,
                    format!("unable to determine if beyond expiration: {}", cr.info),
                    cr.info_details,
                );
            }
            if delete {
                let mut fr = delete_execution(e, &self.pr, &*self.dc).await;
                fr.check_result = cr;
                fr.invariant_name = STALE_WORKFLOW.to_string();
                return fr;
            }
            FixResult::new(
                F::Failed,
                STALE_WORKFLOW,
                format!("current record deletion not yet built: {}", cr.info),
                cr.info_details,
            )
        })
    }

    fn name(&self) -> &'static str {
        STALE_WORKFLOW
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sane_range() {
        assert!(check_time_in_sane_range(GO_ZERO_TIME_NANOS, "x").is_err());
        assert!(check_time_in_sane_range(0, "x").is_err());
        assert!(check_time_in_sane_range(now_nanos(), "x").is_ok());
        assert_eq!(date_only(impossibly_old()), "2014-11-30");
    }

    #[test]
    fn go_time_format() {
        assert_eq!(go_time(1_500_000_000), "1970-01-01 00:00:01.5 +0000 UTC");
    }
}
