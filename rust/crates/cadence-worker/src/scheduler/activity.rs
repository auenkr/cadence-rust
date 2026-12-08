//! Go `service/worker/scheduler/activity.go`.

use std::collections::HashMap;
use std::time::Duration;

use cadence_proto::api as pb;
use cadence_service_core::matching_metrics::HistogramSpec;
use prost::Message;

use super::policy::effective_concurrency_limit;
use super::types::*;
use crate::client::CadenceClient;
use crate::metrics::{self, Sink};
use crate::sdk::activity::{ActivityContext, ActivityFailure, ActivityOutput};
use crate::sdk::converter;

/// Go `defaultTaskStartToCloseTimeoutSeconds`.
const DEFAULT_TASK_START_TO_CLOSE_TIMEOUT_SECONDS: i32 = 10;
/// Go `watcherPollInterval`.
const WATCHER_POLL_INTERVAL: Duration = Duration::from_secs(5);

const SCOPE: &str = "SchedulerActivity";
const FIRE_STARTED: &str = "scheduler_fire_started_per_domain";
const FIRE_SKIPPED: &str = "scheduler_fire_skipped_per_domain";
const FIRE_BUFFERED: &str = "scheduler_fire_buffered_per_domain";
const FIRE_ALREADY_RUNNING: &str = "scheduler_fire_already_running_per_domain";
const FIRE_ERROR: &str = "scheduler_fire_error_per_domain";
const FIRE_LATENCY: &str = "scheduler_fire_latency_per_domain_ns";
const OVERLAP_CANCEL: &str = "scheduler_overlap_cancel_per_domain";
const OVERLAP_TERMINATE: &str = "scheduler_overlap_terminate_per_domain";

const SA_SCHEDULE_ID: &str = "CadenceScheduleID";
const SA_SCHEDULE_TIME: &str = "CadenceScheduleTime";
const SA_IS_BACKFILL: &str = "CadenceScheduleIsBackfill";
const SA_BACKFILL_ID: &str = "CadenceScheduleBackfillID";

/// Go `schedulerContext`.
#[derive(Clone)]
pub struct SchedulerContext {
    pub frontend: CadenceClient,
    pub metrics: Sink,
}

/// Go `metricWithUnknown`.
fn tag_value(v: &str) -> &str {
    if v.is_empty() {
        "_unknown_"
    } else {
        v
    }
}

/// Go `processScheduleFireActivity`. Errors are Go `error` strings.
pub async fn process_schedule_fire_activity(
    sc: &SchedulerContext,
    req: &ProcessFireRequest,
) -> Result<ProcessFireResult, String> {
    let result = process_fire(sc, req).await;
    if result.is_err() {
        metrics::inc_counter(
            sc.metrics.as_ref(),
            SCOPE,
            FIRE_ERROR,
            &[("domain", tag_value(&req.domain))],
        );
    }
    result
}

async fn process_fire(
    sc: &SchedulerContext,
    req: &ProcessFireRequest,
) -> Result<ProcessFireResult, String> {
    let sink = sc.metrics.as_ref();
    let domain = tag_value(&req.domain);
    let mut result = ProcessFireResult::default();

    let mut policy = req.overlap_policy;
    if policy.is_invalid() {
        policy = OverlapPolicy::SKIP_NEW;
    }
    let policy_str = policy.as_go_string();
    let trigger = tag_value(&req.trigger_source);
    let policy_tags = [
        ("domain", domain),
        ("overlap_policy", tag_value(&policy_str)),
        ("trigger_source", trigger),
    ];

    let bounded = policy == OverlapPolicy::CONCURRENT && req.concurrency_limit > 0;
    let mut still_running = Vec::new();
    if bounded {
        let limit = effective_concurrency_limit(req.concurrency_limit);
        for wf in &req.running_workflows {
            if is_workflow_running(&sc.frontend, &req.domain, wf).await? {
                still_running.push(wf.clone());
            }
        }
        if still_running.len() >= limit.max(0) as usize {
            metrics::inc_counter(sink, SCOPE, FIRE_SKIPPED, &policy_tags);
            result.skipped_delta = 1;
            result.active_workflows = Some(still_running);
            return Ok(result);
        }
    }

    if policy != OverlapPolicy::CONCURRENT {
        if let Some(last) = &req.last_started_workflow {
            if is_workflow_running(&sc.frontend, &req.domain, last).await? {
                if policy == OverlapPolicy::SKIP_NEW {
                    metrics::inc_counter(sink, SCOPE, FIRE_SKIPPED, &policy_tags);
                    result.skipped_delta = 1;
                    result.started_workflow = Some(last.clone());
                    return Ok(result);
                } else if policy == OverlapPolicy::BUFFER {
                    metrics::inc_counter(sink, SCOPE, FIRE_BUFFERED, &policy_tags);
                    result.buffered = true;
                    result.started_workflow = Some(last.clone());
                    return Ok(result);
                } else if policy == OverlapPolicy::CANCEL_PREVIOUS {
                    if cancel_workflow(&sc.frontend, &req.domain, last).await? {
                        metrics::inc_counter(sink, SCOPE, OVERLAP_CANCEL, &[("domain", domain)]);
                    }
                } else if policy == OverlapPolicy::TERMINATE_PREVIOUS
                    && terminate_workflow(&sc.frontend, &req.domain, last).await?
                {
                    metrics::inc_counter(sink, SCOPE, OVERLAP_TERMINATE, &[("domain", domain)]);
                }
            }
        }
    }

    let workflow_id = generate_workflow_id(
        &req.action.workflow_id_prefix,
        &req.schedule_id,
        &req.scheduled_time,
    );
    let task_timeout = match req.action.task_start_to_close_timeout_seconds {
        Some(t) if t > 0 => t,
        _ => DEFAULT_TASK_START_TO_CLOSE_TIMEOUT_SECONDS,
    };
    let start = pb::StartWorkflowExecutionRequest {
        domain: req.domain.clone(),
        workflow_id: workflow_id.clone(),
        workflow_type: req.action.workflow_type.as_ref().map(|t| pb::WorkflowType {
            name: t.name.clone(),
        }),
        task_list: req.action.task_list.as_ref().map(|t| pb::TaskList {
            name: t.name.clone(),
            // The Go proto mapper emits INVALID for absent and unknown kinds.
            kind: match t.kind {
                Some(TaskListKind::NORMAL) => 1,
                Some(TaskListKind::STICKY) => 2,
                Some(TaskListKind::EPHEMERAL) => 3,
                _ => 0,
            },
            base_name: t.base_name.clone(),
        }),
        // Go `FromPayload(nil)` is nil.
        input: (!req.action.input.is_empty()).then(|| pb::Payload {
            data: req.action.input.clone(),
        }),
        execution_start_to_close_timeout: req.action.execution_start_to_close_timeout_seconds.map(
            |s| prost_types::Duration {
                seconds: i64::from(s),
                nanos: 0,
            },
        ),
        task_start_to_close_timeout: Some(prost_types::Duration {
            seconds: i64::from(task_timeout),
            nanos: 0,
        }),
        request_id: generate_request_id(
            &req.schedule_id,
            req.scheduled_time.unix_nano(),
            &req.trigger_source,
        ),
        // proto WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE
        workflow_id_reuse_policy: 2,
        retry_policy: req.action.retry_policy.as_ref().map(retry_policy_to_proto),
        memo: req.action.memo.as_ref().map(|m| pb::Memo {
            fields: m
                .fields
                .iter()
                .map(|(k, v)| (k.clone(), pb::Payload { data: v.clone() }))
                .collect(),
        }),
        search_attributes: Some(build_search_attributes(req)),
        ..Default::default()
    };

    let mut client = sc.frontend.clone();
    let resp = match client.start_workflow(start).await {
        Ok(r) => r,
        Err(status) => {
            if let Some(run_id) = already_started_run_id(&status) {
                metrics::inc_counter(
                    sink,
                    SCOPE,
                    FIRE_ALREADY_RUNNING,
                    &[("domain", domain), ("trigger_source", trigger)],
                );
                let existing = RunningWorkflowInfo {
                    workflow_id,
                    run_id,
                };
                result.skipped_delta = 1;
                result.started_workflow = Some(existing.clone());
                if bounded {
                    still_running.push(existing);
                    result.active_workflows = Some(still_running);
                }
                return Ok(result);
            }
            return Err(format!("failed to start workflow: {}", status.message()));
        }
    };

    let started_tags = [("domain", domain), ("trigger_source", trigger)];
    metrics::inc_counter(sink, SCOPE, FIRE_STARTED, &started_tags);
    if req.trigger_source == TRIGGER_SOURCE_SCHEDULE {
        let now = GoTime::from_unix_nanos(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos() as i64)
                .unwrap_or_default(),
        );
        let since = Duration::from_nanos(now.sub(&req.scheduled_time).max(0) as u64);
        metrics::record_histogram_tagged(
            sink,
            SCOPE,
            FIRE_LATENCY,
            since,
            HistogramSpec::GoDefault1ms100s,
            &started_tags,
        );
    }
    result.total_delta = 1;
    let started = RunningWorkflowInfo {
        workflow_id,
        run_id: resp.run_id,
    };
    result.started_workflow = Some(started.clone());
    if bounded {
        still_running.push(started);
        result.active_workflows = Some(still_running);
    }
    Ok(result)
}

fn retry_policy_to_proto(p: &RetryPolicy) -> pb::RetryPolicy {
    let secs = |s: i32| {
        Some(prost_types::Duration {
            seconds: i64::from(s),
            nanos: 0,
        })
    };
    pb::RetryPolicy {
        initial_interval: secs(p.initial_interval_in_seconds),
        backoff_coefficient: p.backoff_coefficient,
        maximum_interval: secs(p.maximum_interval_in_seconds),
        maximum_attempts: p.maximum_attempts,
        non_retryable_error_reasons: p.non_retriable_error_reasons.clone(),
        expiration_interval: secs(p.expiration_interval_in_seconds),
        jitter_coefficient: p.jitter_coefficient,
    }
}

/// Go `generateWorkflowID`.
pub fn generate_workflow_id(prefix: &str, schedule_id: &str, scheduled_time: &GoTime) -> String {
    let prefix = if prefix.is_empty() {
        schedule_id
    } else {
        prefix
    };
    format!("{prefix}-{}", scheduled_time.format_rfc3339_utc())
}

/// Go `generateRequestID`: UUIDv5 (SHA1) in the scheduler namespace.
pub fn generate_request_id(schedule_id: &str, scheduled_time_nanos: i64, source: &str) -> String {
    let namespace = uuid::Uuid::new_v5(&uuid::Uuid::NAMESPACE_DNS, b"cadence.scheduler");
    let name = format!("{schedule_id}-{scheduled_time_nanos}-{source}");
    uuid::Uuid::new_v5(&namespace, name.as_bytes()).to_string()
}

#[derive(Clone, PartialEq, Message)]
struct RpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
    #[prost(message, repeated, tag = "3")]
    details: Vec<prost_types::Any>,
}

pub(crate) fn status_detail(status: &tonic::Status) -> Option<prost_types::Any> {
    RpcStatus::decode(status.details())
        .ok()
        .and_then(|s| s.details.into_iter().next())
}

/// Go `isEntityNotExistsError`.
fn is_entity_not_exists(status: &tonic::Status) -> bool {
    status.code() == tonic::Code::NotFound
        && status_detail(status).is_some_and(|d| {
            d.type_url
                .ends_with("uber.cadence.api.v1.EntityNotExistsError")
        })
}

/// Go `errors.As(err, *types.WorkflowExecutionAlreadyStartedError)`.
pub(crate) fn already_started_run_id(status: &tonic::Status) -> Option<String> {
    if status.code() != tonic::Code::AlreadyExists {
        return None;
    }
    let d = status_detail(status)?;
    if !d
        .type_url
        .ends_with("uber.cadence.api.v1.WorkflowExecutionAlreadyStartedError")
    {
        return None;
    }
    Some(
        pb::WorkflowExecutionAlreadyStartedError::decode(d.value.as_slice())
            .ok()?
            .run_id,
    )
}

fn execution(wf: &RunningWorkflowInfo) -> Option<pb::WorkflowExecution> {
    Some(pb::WorkflowExecution {
        workflow_id: wf.workflow_id.clone(),
        run_id: wf.run_id.clone(),
    })
}

/// Go `isWorkflowRunning`.
async fn is_workflow_running(
    client: &CadenceClient,
    domain: &str,
    wf: &RunningWorkflowInfo,
) -> Result<bool, String> {
    let req = pb::DescribeWorkflowExecutionRequest {
        domain: domain.to_owned(),
        workflow_execution: execution(wf),
        ..Default::default()
    };
    match client.workflow_api().describe_workflow_execution(req).await {
        Ok(resp) => Ok(resp
            .into_inner()
            .workflow_execution_info
            .is_some_and(|i| i.close_status == 0)),
        Err(s) if is_entity_not_exists(&s) => Ok(false),
        Err(s) => Err(format!("failed to describe workflow: {}", s.message())),
    }
}

/// Go `cancelWorkflow`.
async fn cancel_workflow(
    client: &CadenceClient,
    domain: &str,
    wf: &RunningWorkflowInfo,
) -> Result<bool, String> {
    let req = pb::RequestCancelWorkflowExecutionRequest {
        domain: domain.to_owned(),
        workflow_execution: execution(wf),
        cause: "schedule overlap policy: CANCEL_PREVIOUS".to_owned(),
        ..Default::default()
    };
    match client
        .workflow_api()
        .request_cancel_workflow_execution(req)
        .await
    {
        Ok(_) => Ok(true),
        Err(s) if is_entity_not_exists(&s) => Ok(false),
        Err(s) => Err(format!("failed to cancel workflow: {}", s.message())),
    }
}

/// Go `terminateWorkflow`.
async fn terminate_workflow(
    client: &CadenceClient,
    domain: &str,
    wf: &RunningWorkflowInfo,
) -> Result<bool, String> {
    let req = pb::TerminateWorkflowExecutionRequest {
        domain: domain.to_owned(),
        workflow_execution: execution(wf),
        reason: "schedule overlap policy: TERMINATE_PREVIOUS".to_owned(),
        ..Default::default()
    };
    match client
        .workflow_api()
        .terminate_workflow_execution(req)
        .await
    {
        Ok(_) => Ok(true),
        Err(s) if is_entity_not_exists(&s) => Ok(false),
        Err(s) => Err(format!("failed to terminate workflow: {}", s.message())),
    }
}

/// Go `watchWorkflowActivity(ctx, domain, workflowID, runID)`.
pub async fn watch_workflow_activity(
    sc: SchedulerContext,
    ctx: ActivityContext,
    input: Vec<u8>,
) -> ActivityOutput {
    let args =
        converter::decode_args(&input).map_err(|e| ActivityFailure::generic(e.to_string()))?;
    let arg = |i: usize| {
        args.get(i)
            .and_then(|v| v.as_str())
            .unwrap_or_default()
            .to_owned()
    };
    let domain = arg(0);
    let wf = RunningWorkflowInfo {
        workflow_id: arg(1),
        run_id: arg(2),
    };
    loop {
        let running = is_workflow_running(&sc.frontend, &domain, &wf).await;
        if let Ok(false) = running {
            return Ok(None);
        }
        if running.is_ok() {
            let _ = ctx.record_heartbeat(None).await;
        }
        if ctx.is_cancelled() {
            return Err(ActivityFailure::Canceled);
        }
        tokio::time::sleep(WATCHER_POLL_INTERVAL).await;
        if ctx.is_cancelled() {
            return Err(ActivityFailure::Canceled);
        }
    }
}

pub(crate) async fn recount_backfill_activity(
    ctx: ActivityContext,
    input: Vec<u8>,
) -> ActivityOutput {
    let args = converter::decode_args(&input)
        .map_err(|error| ActivityFailure::generic(error.to_string()))?;
    let (spec, backfill): (ScheduleSpec, BackfillRequest) =
        serde_json::from_value(serde_json::Value::Array(args))
            .map_err(|error| ActivityFailure::generic(error.to_string()))?;
    let base =
        super::cron::parse_standard(&spec.cron_expression).map_err(ActivityFailure::generic)?;
    let sched = super::cron::Schedule::FractionalStart {
        base: Box::new(base),
        start: spec.start_time,
    };
    let total =
        super::workflow::backfill_total(&sched, &spec, &backfill, backfill.runs_completed, || {
            ctx.is_cancelled()
        });
    if ctx.is_cancelled() {
        return Err(ActivityFailure::Canceled);
    }
    converter::encode(&total)
        .map(Some)
        .map_err(|error| ActivityFailure::generic(error.to_string()))
}

/// Go `buildSearchAttributes`.
fn build_search_attributes(req: &ProcessFireRequest) -> pb::SearchAttributes {
    let mut fields: HashMap<String, pb::Payload> = HashMap::new();
    if let Some(sa) = &req.action.search_attributes {
        for (k, v) in &sa.indexed_fields {
            fields.insert(k.clone(), pb::Payload { data: v.clone() });
        }
    }
    let mut put = |k: &str, v: Result<Vec<u8>, serde_json::Error>| {
        if let Ok(data) = v {
            fields.insert(k.to_owned(), pb::Payload { data });
        }
    };
    put(SA_SCHEDULE_ID, serde_json::to_vec(&req.schedule_id));
    put(SA_SCHEDULE_TIME, serde_json::to_vec(&req.scheduled_time));
    put(
        SA_IS_BACKFILL,
        serde_json::to_vec(&(req.trigger_source == TRIGGER_SOURCE_BACKFILL)),
    );
    if req.trigger_source == TRIGGER_SOURCE_BACKFILL && !req.backfill_id.is_empty() {
        put(SA_BACKFILL_ID, serde_json::to_vec(&req.backfill_id));
    }
    pb::SearchAttributes {
        indexed_fields: fields,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_id_is_deterministic_uuid_v5() {
        let a = generate_request_id("s1", 1_700_000_000_000_000_000, "schedule");
        let b = generate_request_id("s1", 1_700_000_000_000_000_000, "schedule");
        assert_eq!(a, b);
        assert_ne!(
            a,
            generate_request_id("s1", 1_700_000_000_000_000_000, "backfill")
        );
        assert_eq!(uuid::Uuid::parse_str(&a).unwrap().get_version_num(), 5);
    }

    #[test]
    fn workflow_id_uses_prefix_or_schedule_id() {
        let t = GoTime::from_unix_nanos(0);
        assert_eq!(
            generate_workflow_id("", "sched", &t),
            "sched-1970-01-01T00:00:00Z"
        );
        assert_eq!(
            generate_workflow_id("p", "sched", &t),
            "p-1970-01-01T00:00:00Z"
        );
    }
}
