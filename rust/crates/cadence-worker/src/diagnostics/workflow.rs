//! Port of Go `service/worker/diagnostics/{workflow,parent_workflow,activities}.go`,
//! the invariant `Check`/`RootCause` implementations in
//! `diagnostics/invariant/{timeout,failure,retry,timeoutrisk,antipatterns}` and the
//! analytics emitter. Invariant metadata is JSON in Go `encoding/json` shape
//! (field names as in the Go structs, durations as int64 nanoseconds, Go
//! `types.*` enums as their string names).

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use cadence_api::enums::{TaskListKind, TimeoutType};
use cadence_api::service_types::HistoryEvent as GoHistoryEvent;
use cadence_api::types::{TaskList, WorkflowExecution};
use cadence_proto::api as pb;
use cadence_proto::api::history_event::Attributes as A;
use cadence_service_core::config::KafkaConfig;
use cadence_service_core::matching_metrics::{
    HistogramSpec, CADENCE_CLIENT_ERRORS, CADENCE_CLIENT_LATENCY, CADENCE_CLIENT_LATENCY_NS,
    CADENCE_CLIENT_REQUESTS,
};
#[cfg(feature = "kafka")]
use rdkafka::producer::Producer as _;
use serde::{Deserialize, Serialize};

use super::invariants as inv;
use super::*;
use crate::client::CadenceClient;
use crate::metrics::Sink;
use crate::sdk::activity::{ActivityContext, ActivityFailure, ActivityOutput};
use crate::sdk::converter;
use crate::sdk::core::{ActivityOptions, WorkflowContext, WorkflowError, WorkflowResult};
use crate::sdk::features::{format_rfc3339_nanos, ChildWorkflowOptions};

// ---- metrics (Go common/metrics defs.go) ----
pub const DIAGNOSTICS_WORKFLOW_SCOPE: &str = "DiagnosticsWorkflow";
pub const DIAGNOSTICS_WORKFLOW_STARTED_COUNT: &str = "diagnostics_workflow_count";
pub const DIAGNOSTICS_WORKFLOW_SUCCESS: &str = "diagnostics_workflow_success";
pub const DIAGNOSTICS_WORKFLOW_EXECUTION_LATENCY: &str = "diagnostics_workflow_execution_latency";
pub const DIAGNOSTICS_WORKFLOW_EXECUTION_LATENCY_HISTOGRAM: &str =
    "diagnostics_workflow_execution_latency_ns";
const HISTORY_SCOPE: &str = "FrontendClientGetWorkflowExecutionHistory";
#[cfg(feature = "kafka")]
const PUBLISH_SCOPE: &str = "MessagingClientPublish";
const EMPTY_EVENT_ID: i64 = -23;

// ---- antipattern invariant types (antipatterns/types.go) ----
pub const ACTIVITY_SCHEDULE_BURST: &str = "Activities scheduled in quick succession";
pub const CONTINUE_AS_NEW_IN_CRON_WORKFLOW: &str = "Continue-As-New used in cron workflow";

/// Dependencies of the diagnostics workflows and activities (Go `dw`).
#[derive(Clone)]
pub struct DiagnosticsContext {
    pub client: CadenceClient,
    pub metrics: Sink,
    /// Go `messagingClient`; `None` when the service has no messaging client.
    pub kafka: Option<KafkaConfig>,
    /// Go `clusterMetadata.GetCurrentClusterName()`.
    pub cluster: String,
}

// ---------------------------------------------------------------- JSON shapes

mod b64 {
    use base64::Engine;
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(v: &[u8], s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&base64::engine::general_purpose::STANDARD.encode(v))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        let s: Option<String> = Option::deserialize(d)?;
        match s {
            None => Ok(Vec::new()),
            Some(s) => base64::engine::general_purpose::STANDARD
                .decode(s)
                .map_err(serde::de::Error::custom),
        }
    }
}

/// `invariant.InvariantCheckResult`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct InvariantCheckResult {
    #[serde(rename = "IssueID")]
    pub issue_id: i64,
    #[serde(rename = "InvariantType")]
    pub invariant_type: String,
    #[serde(rename = "Reason")]
    pub reason: String,
    #[serde(rename = "Metadata", with = "b64", default)]
    pub metadata: Vec<u8>,
}

/// `invariant.InvariantRootCauseResult`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct InvariantRootCauseResult {
    #[serde(rename = "IssueID")]
    pub issue_id: i64,
    #[serde(rename = "RootCause")]
    pub root_cause: String,
    #[serde(rename = "Metadata", with = "b64", default)]
    pub metadata: Vec<u8>,
}

/// `identifyIssuesParams`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct IdentifyIssuesParams {
    #[serde(rename = "Execution")]
    pub execution: Option<WorkflowExecution>,
    #[serde(rename = "Domain")]
    pub domain: String,
}

/// `rootCauseIssuesParams`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RootCauseIssuesParams {
    #[serde(rename = "Domain")]
    pub domain: String,
    #[serde(rename = "Issues")]
    pub issues: Option<Vec<InvariantCheckResult>>,
}

/// Go `types.RetryPolicy` JSON (every field omitempty).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct GoRetryPolicy {
    #[serde(
        rename = "initialIntervalInSeconds",
        default,
        skip_serializing_if = "is_zero_i32"
    )]
    pub initial_interval_in_seconds: i32,
    #[serde(
        rename = "backoffCoefficient",
        default,
        skip_serializing_if = "is_zero_f64"
    )]
    pub backoff_coefficient: f64,
    #[serde(
        rename = "maximumIntervalInSeconds",
        default,
        skip_serializing_if = "is_zero_i32"
    )]
    pub maximum_interval_in_seconds: i32,
    #[serde(
        rename = "maximumAttempts",
        default,
        skip_serializing_if = "is_zero_i32"
    )]
    pub maximum_attempts: i32,
    #[serde(
        rename = "nonRetriableErrorReasons",
        default,
        skip_serializing_if = "Vec::is_empty"
    )]
    pub non_retriable_error_reasons: Vec<String>,
    #[serde(
        rename = "expirationIntervalInSeconds",
        default,
        skip_serializing_if = "is_zero_i32"
    )]
    pub expiration_interval_in_seconds: i32,
    #[serde(
        rename = "jitterCoefficient",
        default,
        skip_serializing_if = "is_zero_f64"
    )]
    pub jitter_coefficient: f64,
}

fn is_zero_i32(v: &i32) -> bool {
    *v == 0
}
fn is_zero_f64(v: &f64) -> bool {
    *v == 0.0
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct ExecutionTimeoutMetadata {
    pub execution_time: i64,
    pub tasklist: Option<TaskList>,
    #[serde(serialize_with = "serialize_last_ongoing_event")]
    pub last_ongoing_event: Option<GoHistoryEvent>,
}

fn serialize_last_ongoing_event<S: serde::Serializer>(
    event: &Option<GoHistoryEvent>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    let mut value = serde_json::to_value(event).map_err(serde::ser::Error::custom)?;
    if let Some(event) = value.as_object_mut() {
        for key in ["eventId", "version", "taskId"] {
            if event.get(key).and_then(serde_json::Value::as_i64) == Some(0) {
                event.remove(key);
            }
        }
        // Keep the archival encoder's existing blob sizes stable across retries.
        if let Some(attributes) = event
            .get_mut("decisionTaskScheduledEventAttributes")
            .and_then(serde_json::Value::as_object_mut)
        {
            if attributes
                .get("attempt")
                .and_then(serde_json::Value::as_i64)
                == Some(0)
            {
                attributes.remove("attempt");
            }
        }
    }
    value.serialize(serializer)
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct ChildWfTimeoutMetadata {
    pub execution_time: i64,
    pub execution: Option<WorkflowExecution>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct ActivityTimeoutMetadata {
    pub timeout_type: Option<TimeoutType>,
    pub time_elapsed: i64,
    pub retry_policy: Option<GoRetryPolicy>,
    #[serde(rename = "HeartBeatTimeout")]
    pub heart_beat_timeout: i64,
    pub tasklist: Option<TaskList>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct PollersMetadata {
    pub task_list_name: String,
    pub current_task_list_backlog: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct HeartbeatingMetadata {
    pub time_elapsed: i64,
    pub retry_policy: Option<GoRetryPolicy>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct TimeoutIssuesMetadata {
    #[serde(rename = "EventID")]
    pub event_id: i64,
    #[serde(rename = "ConfiguredTimeout")]
    pub configured_timeout: i64,
    #[serde(
        rename = "ExecutionTimeout",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub execution_timeout: Option<ExecutionTimeoutMetadata>,
    #[serde(
        rename = "ActivityTimeout",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub activity_timeout: Option<ActivityTimeoutMetadata>,
    #[serde(
        rename = "ChildWfTimeout",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub child_wf_timeout: Option<ChildWfTimeoutMetadata>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct TimeoutRootcauseMetadata {
    #[serde(rename = "PollersMetadata")]
    pub pollers_metadata: Option<PollersMetadata>,
    #[serde(rename = "HeartBeatingMetadata")]
    pub heart_beating_metadata: Option<HeartbeatingMetadata>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct FailureIssuesMetadata {
    #[serde(rename = "EventID")]
    pub event_id: i64,
    #[serde(rename = "Identity")]
    pub identity: String,
    #[serde(rename = "ActivityType")]
    pub activity_type: String,
    #[serde(rename = "ActivityScheduledID")]
    pub activity_scheduled_id: i64,
    #[serde(rename = "ActivityStartedID")]
    pub activity_started_id: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct BlobSizeMetadata {
    pub blob_size_warn_limit: i32,
    pub blob_size_error_limit: i32,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct FailureRootcauseMetadata {
    pub blob_size_metadata: Option<BlobSizeMetadata>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct RetryMetadata {
    #[serde(rename = "EventID")]
    pub event_id: i64,
    #[serde(rename = "RetryPolicy")]
    pub retry_policy: Option<GoRetryPolicy>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct WorkflowTimeoutCapMetadata {
    pub workflow_timeout: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct MissingHeartbeatTimeoutMetadata {
    pub threshold: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct TimeoutRiskIssuesMetadata {
    #[serde(rename = "EventID")]
    pub event_id: i64,
    #[serde(rename = "ActivityID")]
    pub activity_id: String,
    #[serde(rename = "ActivityType")]
    pub activity_type: String,
    #[serde(rename = "StartToCloseTimeout")]
    pub start_to_close_timeout: i64,
    #[serde(
        rename = "ActivityStartToCloseAtWorkflowTimeoutCap",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub activity_start_to_close_at_workflow_timeout_cap: Option<WorkflowTimeoutCapMetadata>,
    #[serde(
        rename = "ActivityMissingHeartbeatTimeout",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub activity_missing_heartbeat_timeout: Option<MissingHeartbeatTimeoutMetadata>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ActivityScheduleBurstMetadata {
    #[serde(rename = "LastEventID")]
    pub last_event_id: i64,
    #[serde(rename = "EventCount")]
    pub event_count: i64,
    /// Go `time.Time` (RFC3339Nano, UTC).
    #[serde(rename = "WindowStart")]
    pub window_start: String,
    #[serde(rename = "WindowEnd")]
    pub window_end: String,
    #[serde(rename = "WindowInSeconds")]
    pub window_in_seconds: i64,
    #[serde(rename = "Threshold")]
    pub threshold: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ContinueAsNewInCronWorkflowMetadata {
    #[serde(rename = "StartedEventID")]
    pub started_event_id: i64,
    #[serde(rename = "CronSchedule")]
    pub cron_schedule: String,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct AntipatternIssuesMetadata {
    #[serde(rename = "EventID")]
    pub event_id: i64,
    #[serde(
        rename = "ActivityScheduleBurst",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub activity_schedule_burst: Option<ActivityScheduleBurstMetadata>,
    #[serde(
        rename = "ContinueAsNewInCronWorkflow",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub continue_as_new_in_cron_workflow: Option<ContinueAsNewInCronWorkflowMetadata>,
}

/// Issue entry of every `*Diagnostics` section (`timeoutIssuesResult`, ...).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct IssueResult<M> {
    #[serde(rename = "IssueID")]
    pub issue_id: i64,
    #[serde(rename = "InvariantType")]
    pub invariant_type: String,
    #[serde(rename = "Reason")]
    pub reason: String,
    #[serde(rename = "Metadata")]
    pub metadata: M,
}

/// Root cause entry (`timeoutRootCauseResult`, `failureRootCauseResult`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct RootCauseEntry<M> {
    #[serde(rename = "IssueID")]
    pub issue_id: i64,
    #[serde(rename = "RootCauseType")]
    pub root_cause_type: String,
    #[serde(rename = "Metadata")]
    pub metadata: Option<M>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SectionWithRootCause<I, R> {
    #[serde(rename = "Issues")]
    pub issues: Vec<IssueResult<I>>,
    #[serde(rename = "RootCause")]
    pub root_cause: Vec<RootCauseEntry<R>>,
    #[serde(rename = "Runbook")]
    pub runbook: String,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Section<I> {
    #[serde(rename = "Issues")]
    pub issues: Vec<IssueResult<I>>,
    #[serde(rename = "Runbook")]
    pub runbook: String,
}

/// `DiagnosticsWorkflowResult`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DiagnosticsWorkflowResult {
    #[serde(rename = "Timeouts")]
    pub timeouts:
        Option<SectionWithRootCause<Option<TimeoutIssuesMetadata>, TimeoutRootcauseMetadata>>,
    #[serde(rename = "Failures")]
    pub failures:
        Option<SectionWithRootCause<Option<FailureIssuesMetadata>, FailureRootcauseMetadata>>,
    #[serde(rename = "Retries")]
    pub retries: Option<Section<RetryMetadata>>,
    #[serde(rename = "TimeoutRisks")]
    pub timeout_risks: Option<Section<Option<TimeoutRiskIssuesMetadata>>>,
    #[serde(rename = "Antipatterns")]
    pub antipatterns: Option<Section<Option<AntipatternIssuesMetadata>>>,
}

impl DiagnosticsWorkflowResult {
    pub fn sections(&self) -> ResultSections {
        ResultSections {
            timeouts: self.timeouts.is_some(),
            failures: self.failures.is_some(),
            retries: self.retries.is_some(),
            timeout_risks: self.timeout_risks.is_some(),
            antipatterns: self.antipatterns.is_some(),
        }
    }
}

/// `DiagnosticsStarterWorkflowResult` (query `query-diagnostics-report`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DiagnosticsStarterWorkflowResult {
    #[serde(rename = "DiagnosticsResult")]
    pub diagnostics_result: Option<DiagnosticsWorkflowResult>,
    #[serde(rename = "DiagnosticsCompleted")]
    pub diagnostics_completed: bool,
}

/// `analytics.WfDiagnosticsUsageData` as the emitUsageLogs activity input
/// (Go `time.Time` fields as RFC3339Nano).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct UsageDataInput {
    pub domain: String,
    #[serde(rename = "WorkflowID")]
    pub workflow_id: String,
    #[serde(rename = "RunID")]
    pub run_id: String,
    pub identity: String,
    pub issue_type: String,
    #[serde(rename = "DiagnosticsWorkflowID")]
    pub diagnostics_workflow_id: String,
    #[serde(rename = "DiagnosticsRunID")]
    pub diagnostics_run_id: String,
    pub environment: String,
    pub diagnostics_start_time: String,
    pub diagnostics_end_time: String,
    pub satisfaction_feedback: bool,
}

/// Go `invariant.MarshalData`: `json.Marshal`, ignoring the error.
fn marshal<T: Serialize>(v: &T) -> Vec<u8> {
    cadence_api::enums::to_go_json_value(v)
        .and_then(|v| serde_json::to_vec(&v))
        .unwrap_or_default()
}

// ------------------------------------------------------------ proto helpers

const NANOS_PER_SEC: i64 = 1_000_000_000;

fn secs(d: &Option<prost_types::Duration>) -> i32 {
    d.as_ref().map(|d| d.seconds as i32).unwrap_or(0)
}

fn sec_dur(s: i32) -> i64 {
    i64::from(s) * NANOS_PER_SEC
}

fn event_nanos(e: &pb::HistoryEvent) -> Option<i64> {
    e.event_time
        .as_ref()
        .map(|t| t.seconds * NANOS_PER_SEC + i64::from(t.nanos))
}

/// Go `mapper/proto.ToTimeoutType`; `None` for INVALID.
fn timeout_type(v: i32) -> Option<TimeoutType> {
    match v {
        1 => Some(TimeoutType::StartToClose),
        2 => Some(TimeoutType::ScheduleToStart),
        3 => Some(TimeoutType::ScheduleToClose),
        4 => Some(TimeoutType::Heartbeat),
        _ => None,
    }
}

/// Go `GetTimeoutType()` / `TimeoutType.String()` on a nil value gives the
/// zero enum, START_TO_CLOSE.
fn timeout_type_or_default(v: i32) -> TimeoutType {
    timeout_type(v).unwrap_or(TimeoutType::StartToClose)
}

fn task_list(t: &Option<pb::TaskList>) -> Option<TaskList> {
    t.as_ref().map(|t| TaskList {
        name: t.name.clone(),
        kind: match t.kind {
            1 => Some(TaskListKind::Normal),
            2 => Some(TaskListKind::Sticky),
            3 => Some(TaskListKind::Ephemeral),
            _ => None,
        },
        base_name: t.base_name.clone(),
    })
}

fn retry_policy(p: &Option<pb::RetryPolicy>) -> Option<GoRetryPolicy> {
    p.as_ref().map(|p| GoRetryPolicy {
        initial_interval_in_seconds: secs(&p.initial_interval),
        backoff_coefficient: p.backoff_coefficient,
        maximum_interval_in_seconds: secs(&p.maximum_interval),
        maximum_attempts: p.maximum_attempts,
        non_retriable_error_reasons: p.non_retryable_error_reasons.clone(),
        expiration_interval_in_seconds: secs(&p.expiration_interval),
        jitter_coefficient: p.jitter_coefficient,
    })
}

fn find(events: &[pb::HistoryEvent], id: i64) -> Option<&pb::HistoryEvent> {
    events.iter().find(|e| e.event_id == id)
}

fn wf_started(e: &pb::HistoryEvent) -> Option<&pb::WorkflowExecutionStartedEventAttributes> {
    match &e.attributes {
        Some(A::WorkflowExecutionStartedEventAttributes(a)) => Some(a),
        _ => None,
    }
}

fn activity_scheduled(e: &pb::HistoryEvent) -> Option<&pb::ActivityTaskScheduledEventAttributes> {
    match &e.attributes {
        Some(A::ActivityTaskScheduledEventAttributes(a)) => Some(a),
        _ => None,
    }
}

/// Go `getExecutionTime`: events sorted by id, indexed by `id - 1`. Go panics
/// on an out-of-range id; this returns 0 instead.
fn get_execution_time(start_id: i64, timeout_id: i64, events: &[pb::HistoryEvent]) -> i64 {
    let mut sorted: Vec<&pb::HistoryEvent> = events.iter().collect();
    sorted.sort_by_key(|e| e.event_id);
    let at = |id: i64| -> Option<i64> {
        let i = usize::try_from(id.checked_sub(1)?).ok()?;
        Some(
            sorted
                .get(i)
                .map(|e| event_nanos(e).unwrap_or(0))
                .unwrap_or(0),
        )
    };
    match (at(start_id), at(timeout_id)) {
        (Some(first), Some(last)) => last - first,
        _ => 0,
    }
}

// --------------------------------------------------------- invariant: timeout

fn execution_timeout_type(event: &pb::HistoryEvent) -> Option<TimeoutType> {
    match &event.attributes {
        Some(A::WorkflowExecutionTimedOutEventAttributes(a)) => {
            Some(timeout_type_or_default(a.timeout_type))
        }
        Some(A::WorkflowExecutionContinuedAsNewEventAttributes(a))
            if a.failure.is_some() && a.decision_task_completed_event_id == EMPTY_EVENT_ID =>
        {
            Some(TimeoutType::StartToClose)
        }
        _ => None,
    }
}

fn timeout_check(events: &[pb::HistoryEvent]) -> Result<Vec<InvariantCheckResult>, String> {
    let mut result = Vec::new();
    let mut issue_id = 0;
    for event in events {
        if let Some(timeout_type) = execution_timeout_type(event) {
            let started = find(events, 1).and_then(wf_started);
            let timeout_limit = started
                .map(|s| secs(&s.execution_start_to_close_timeout))
                .unwrap_or(0);
            let last_ongoing = events
                .len()
                .checked_sub(2)
                .and_then(|i| events.get(i))
                .and_then(|e| cadence_proto::convert::history_in::event(e.clone()).ok());
            let data = TimeoutIssuesMetadata {
                event_id: event.event_id,
                configured_timeout: sec_dur(timeout_limit),
                execution_timeout: Some(ExecutionTimeoutMetadata {
                    execution_time: get_execution_time(1, event.event_id, events),
                    tasklist: started.and_then(|s| task_list(&s.task_list)),
                    last_ongoing_event: last_ongoing,
                }),
                ..Default::default()
            };
            result.push(InvariantCheckResult {
                issue_id,
                invariant_type: inv::TIMEOUT_TYPE_EXECUTION.to_owned(),
                reason: timeout_type.as_str().to_owned(),
                metadata: marshal(&data),
            });
            issue_id += 1;
            continue;
        }
        match &event.attributes {
            Some(A::ActivityTaskTimedOutEventAttributes(a)) => {
                let metadata = get_activity_task_metadata(event, a, events)?;
                result.push(InvariantCheckResult {
                    issue_id,
                    invariant_type: inv::TIMEOUT_TYPE_ACTIVITY.to_owned(),
                    reason: timeout_type_or_default(a.timeout_type).as_str().to_owned(),
                    metadata: marshal(&metadata),
                });
                issue_id += 1;
            }
            Some(A::DecisionTaskTimedOutEventAttributes(a)) => {
                // Go reasonForDecisionTaskTimeouts: cause RESET (proto 2) or TIMEOUT.
                let reason = if a.cause == 2 {
                    format!("{} - New run ID: {}", a.reason, a.new_run_id)
                } else {
                    timeout_type_or_default(a.timeout_type).as_str().to_owned()
                };
                let configured = find(events, a.scheduled_event_id)
                    .and_then(|e| match &e.attributes {
                        Some(A::DecisionTaskScheduledEventAttributes(s)) => {
                            Some(secs(&s.start_to_close_timeout))
                        }
                        _ => None,
                    })
                    .unwrap_or(0);
                let data = TimeoutIssuesMetadata {
                    event_id: event.event_id,
                    configured_timeout: sec_dur(configured),
                    ..Default::default()
                };
                result.push(InvariantCheckResult {
                    issue_id,
                    invariant_type: inv::TIMEOUT_TYPE_DECISION.to_owned(),
                    reason,
                    metadata: marshal(&data),
                });
                issue_id += 1;
            }
            Some(A::ChildWorkflowExecutionTimedOutEventAttributes(a)) => {
                let configured = find(events, a.initiated_event_id)
                    .and_then(|e| match &e.attributes {
                        Some(A::StartChildWorkflowExecutionInitiatedEventAttributes(s)) => {
                            Some(secs(&s.execution_start_to_close_timeout))
                        }
                        _ => None,
                    })
                    .unwrap_or(0);
                let data = TimeoutIssuesMetadata {
                    event_id: event.event_id,
                    configured_timeout: sec_dur(configured),
                    child_wf_timeout: Some(ChildWfTimeoutMetadata {
                        execution_time: get_execution_time(
                            a.started_event_id,
                            event.event_id,
                            events,
                        ),
                        execution: a.workflow_execution.as_ref().map(|x| WorkflowExecution {
                            workflow_id: x.workflow_id.clone(),
                            run_id: x.run_id.clone(),
                        }),
                    }),
                    ..Default::default()
                };
                result.push(InvariantCheckResult {
                    issue_id,
                    invariant_type: inv::TIMEOUT_TYPE_CHILD_WORKFLOW.to_owned(),
                    reason: timeout_type_or_default(a.timeout_type).as_str().to_owned(),
                    metadata: marshal(&data),
                });
                issue_id += 1;
            }
            _ => {}
        }
    }
    Ok(result)
}

/// Go `getActivityTaskMetadata`.
fn get_activity_task_metadata(
    e: &pb::HistoryEvent,
    a: &pb::ActivityTaskTimedOutEventAttributes,
    events: &[pb::HistoryEvent],
) -> Result<TimeoutIssuesMetadata, String> {
    let tt = timeout_type_or_default(a.timeout_type);
    for event in events {
        if event.event_id != a.scheduled_event_id {
            continue;
        }
        let default_attr = pb::ActivityTaskScheduledEventAttributes::default();
        let attr = activity_scheduled(event).unwrap_or(&default_attr);
        let (configured, elapsed) = match tt {
            TimeoutType::Heartbeat => (
                secs(&attr.heartbeat_timeout),
                get_execution_time(a.started_event_id, e.event_id, events),
            ),
            TimeoutType::ScheduleToClose => (
                secs(&attr.schedule_to_close_timeout),
                get_execution_time(a.scheduled_event_id, e.event_id, events),
            ),
            TimeoutType::ScheduleToStart => (
                secs(&attr.schedule_to_start_timeout),
                get_execution_time(a.scheduled_event_id, e.event_id, events),
            ),
            TimeoutType::StartToClose => (
                secs(&attr.start_to_close_timeout),
                get_execution_time(a.started_event_id, e.event_id, events),
            ),
            _ => return Err("unknown timeout type".to_owned()),
        };
        return Ok(TimeoutIssuesMetadata {
            event_id: e.event_id,
            configured_timeout: sec_dur(configured),
            activity_timeout: Some(ActivityTimeoutMetadata {
                timeout_type: Some(tt),
                time_elapsed: elapsed,
                retry_policy: retry_policy(&attr.retry_policy),
                heart_beat_timeout: sec_dur(secs(&attr.heartbeat_timeout)),
                tasklist: task_list(&attr.task_list),
            }),
            ..Default::default()
        });
    }
    Err("activity scheduled event not found".to_owned())
}

async fn timeout_root_cause(
    client: &CadenceClient,
    domain: &str,
    issues: &[InvariantCheckResult],
    actx: &ActivityContext,
) -> Result<Vec<InvariantRootCauseResult>, String> {
    let mut result = Vec::new();
    for issue in issues {
        let is_execution = issue.invariant_type == inv::TIMEOUT_TYPE_EXECUTION;
        let is_activity = issue.invariant_type == inv::TIMEOUT_TYPE_ACTIVITY;
        let is_schedule_to_close = issue.reason == TimeoutType::ScheduleToClose.as_str();
        let is_activity_poller = is_activity
            && (issue.reason == TimeoutType::ScheduleToStart.as_str() || is_schedule_to_close);
        if is_execution || is_activity_poller {
            let mut status = check_tasklist(client, issue, domain, actx).await?;
            if is_schedule_to_close && status.root_cause == root_cause::POLLERS_STATUS {
                status.root_cause = root_cause::SCHEDULE_TO_CLOSE_TIMEOUT_POLLERS_STATUS.to_owned();
            }
            result.push(status);
        }
        if is_activity {
            result.extend(check_heartbeat_status(issue)?);
        }
    }
    Ok(result)
}

async fn check_tasklist(
    client: &CadenceClient,
    issue: &InvariantCheckResult,
    domain: &str,
    actx: &ActivityContext,
) -> Result<InvariantRootCauseResult, String> {
    let metadata: TimeoutIssuesMetadata =
        serde_json::from_slice(&issue.metadata).map_err(|e| e.to_string())?;
    let (tl, tl_type) = if issue.invariant_type == inv::TIMEOUT_TYPE_EXECUTION {
        (metadata.execution_timeout.and_then(|m| m.tasklist), 1)
    } else if issue.invariant_type == inv::TIMEOUT_TYPE_ACTIVITY {
        (metadata.activity_timeout.and_then(|m| m.tasklist), 2)
    } else {
        (None, 0)
    };
    let tl = tl.ok_or_else(|| "tasklist not set".to_owned())?;
    // Go taskListKind: NORMAL stays NORMAL, everything else is STICKY.
    let kind = if tl.kind.unwrap_or(TaskListKind::Normal) == TaskListKind::Normal {
        1
    } else {
        2
    };
    let request = actx.frontend_request(pb::DescribeTaskListRequest {
        domain: domain.to_owned(),
        task_list: Some(pb::TaskList {
            name: tl.name.clone(),
            kind,
            ..Default::default()
        }),
        task_list_type: tl_type,
        ..Default::default()
    });
    let mut api = client.workflow_api();
    let resp = actx
        .frontend_call(api.describe_task_list(request))
        .await
        .map_err(|e| e.message().to_owned())?
        .into_inner();
    let backlog = resp
        .task_list_status
        .as_ref()
        .map(|s| s.backlog_count_hint)
        .unwrap_or(0);
    Ok(InvariantRootCauseResult {
        issue_id: issue.issue_id,
        root_cause: inv::poller_root_cause(resp.pollers.len(), false).to_owned(),
        metadata: marshal(&PollersMetadata {
            task_list_name: tl.name,
            current_task_list_backlog: backlog,
        }),
    })
}

fn check_heartbeat_status(
    issue: &InvariantCheckResult,
) -> Result<Vec<InvariantRootCauseResult>, String> {
    let metadata: TimeoutIssuesMetadata =
        serde_json::from_slice(&issue.metadata).map_err(|e| e.to_string())?;
    let act = metadata
        .activity_timeout
        .ok_or_else(|| "activity timeout metadata not set".to_owned())?;
    let tt = act.timeout_type.unwrap_or(TimeoutType::StartToClose);
    let rc = inv::heartbeat_root_cause(
        act.heart_beat_timeout,
        tt.as_str(),
        act.retry_policy.is_some(),
    );
    Ok(rc
        .map(|rc| InvariantRootCauseResult {
            issue_id: issue.issue_id,
            root_cause: rc.to_owned(),
            metadata: marshal(&HeartbeatingMetadata {
                time_elapsed: act.time_elapsed,
                retry_policy: act.retry_policy.clone(),
            }),
        })
        .into_iter()
        .collect())
}

// --------------------------------------------------------- invariant: failure

fn workflow_failure(event: &pb::HistoryEvent) -> Option<(&str, i64)> {
    let (failure, decision_id) = match &event.attributes {
        Some(A::WorkflowExecutionFailedEventAttributes(a)) => {
            (a.failure.as_ref(), a.decision_task_completed_event_id)
        }
        Some(A::WorkflowExecutionContinuedAsNewEventAttributes(a))
            if a.decision_task_completed_event_id != EMPTY_EVENT_ID =>
        {
            (a.failure.as_ref(), a.decision_task_completed_event_id)
        }
        _ => return None,
    };
    Some((failure?.reason.as_str(), decision_id))
}

fn failure_check(events: &[pb::HistoryEvent]) -> Vec<InvariantCheckResult> {
    let mut result = Vec::new();
    let mut issue_id = 0;
    for event in events {
        if let Some((reason, decision_id)) = workflow_failure(event) {
            let identity = find(events, decision_id)
                .and_then(|e| match &e.attributes {
                    Some(A::DecisionTaskCompletedEventAttributes(d)) => Some(d.identity.clone()),
                    _ => None,
                })
                .unwrap_or_default();
            let (t, r) = inv::workflow_failure_issue(reason);
            result.push(InvariantCheckResult {
                issue_id,
                invariant_type: t.to_owned(),
                reason: r.to_owned(),
                metadata: marshal(&FailureIssuesMetadata {
                    event_id: event.event_id,
                    identity,
                    ..Default::default()
                }),
            });
            issue_id += 1;
            continue;
        }
        if let Some(A::ActivityTaskFailedEventAttributes(a)) = &event.attributes {
            let Some(f) = &a.failure else { continue };
            let activity_type = find(events, a.scheduled_event_id)
                .and_then(activity_scheduled)
                .and_then(|s| s.activity_type.as_ref())
                .map(|t| t.name.clone())
                .unwrap_or_default();
            let (t, r) = inv::activity_failure_issue(&f.reason);
            result.push(InvariantCheckResult {
                issue_id,
                invariant_type: t.to_owned(),
                reason: r.to_owned(),
                metadata: marshal(&FailureIssuesMetadata {
                    event_id: event.event_id,
                    identity: a.identity.clone(),
                    activity_type,
                    activity_scheduled_id: a.scheduled_event_id,
                    activity_started_id: a.started_event_id,
                }),
            });
            issue_id += 1;
        }
    }
    result
}

fn failure_root_cause(issues: &[InvariantCheckResult]) -> Vec<InvariantRootCauseResult> {
    issues
        .iter()
        .filter_map(|issue| {
            inv::failure_root_cause(&issue.reason).map(|rc| InvariantRootCauseResult {
                issue_id: issue.issue_id,
                root_cause: rc.to_owned(),
                metadata: issue.metadata.clone(),
            })
        })
        .collect()
}

// ----------------------------------------------------------- invariant: retry

fn go_check_retry_policy(p: &Option<GoRetryPolicy>) -> Option<&'static str> {
    let p = p.as_ref().map(|p| inv::RetryPolicy {
        initial_interval_in_seconds: p.initial_interval_in_seconds,
        maximum_attempts: p.maximum_attempts,
        expiration_interval_in_seconds: p.expiration_interval_in_seconds,
    });
    inv::check_retry_policy(p.as_ref())
}

fn retry_check(events: &[pb::HistoryEvent]) -> Vec<InvariantCheckResult> {
    let mut result = Vec::new();
    let mut issue_id = 0;
    // Go dereferences the first started event (it always exists).
    let started = events.iter().find_map(wf_started);
    let started_policy = started.and_then(|s| retry_policy(&s.retry_policy));
    if let Some(issue) = go_check_retry_policy(&started_policy) {
        result.push(InvariantCheckResult {
            issue_id,
            invariant_type: inv::WORKFLOW_RETRY_ISSUE.to_owned(),
            reason: issue.to_owned(),
            metadata: marshal(&RetryMetadata {
                event_id: 1,
                retry_policy: started_policy.clone(),
            }),
        });
        issue_id += 1;
    }
    for event in events {
        let Some(attr) = activity_scheduled(event) else {
            continue;
        };
        let policy = retry_policy(&attr.retry_policy);
        if let Some(issue) = go_check_retry_policy(&policy) {
            result.push(InvariantCheckResult {
                issue_id,
                invariant_type: inv::ACTIVITY_RETRY_ISSUE.to_owned(),
                reason: issue.to_owned(),
                metadata: marshal(&RetryMetadata {
                    event_id: event.event_id,
                    retry_policy: policy,
                }),
            });
            issue_id += 1;
        }
        if inv::heartbeat_not_below_start_to_close(
            secs(&attr.start_to_close_timeout),
            secs(&attr.heartbeat_timeout),
        ) {
            result.push(InvariantCheckResult {
                issue_id,
                invariant_type: inv::ACTIVITY_HEARTBEAT_ISSUE.to_owned(),
                reason: inv::HEARTBEAT_TIMEOUT_EQUAL_TO_START_TO_CLOSE.to_owned(),
                metadata: marshal(&RetryMetadata {
                    event_id: event.event_id,
                    retry_policy: None,
                }),
            });
            issue_id += 1;
        }
    }
    result
}

// ----------------------------------------------------- invariant: timeoutrisk

fn timeout_risk_check(events: &[pb::HistoryEvent]) -> Vec<InvariantCheckResult> {
    let mut result = Vec::new();
    let mut issue_id = 0;
    let workflow_timeout = events
        .iter()
        .find_map(wf_started)
        .map(|s| secs(&s.execution_start_to_close_timeout))
        .unwrap_or(0);
    for event in events {
        let Some(attr) = activity_scheduled(event) else {
            continue;
        };
        let stc = secs(&attr.start_to_close_timeout);
        let base = TimeoutRiskIssuesMetadata {
            event_id: event.event_id,
            activity_id: attr.activity_id.clone(),
            activity_type: attr
                .activity_type
                .as_ref()
                .map(|t| t.name.clone())
                .unwrap_or_default(),
            start_to_close_timeout: sec_dur(stc),
            ..Default::default()
        };
        for risk in inv::timeout_risks(workflow_timeout, stc, secs(&attr.heartbeat_timeout)) {
            let (t, r, m) = match risk {
                inv::TimeoutRisk::StartToCloseAtWorkflowTimeoutCap => (
                    inv::ACTIVITY_START_TO_CLOSE_AT_WORKFLOW_TIMEOUT_CAP,
                    inv::START_TO_CLOSE_AT_WORKFLOW_TIMEOUT_CAP,
                    TimeoutRiskIssuesMetadata {
                        activity_start_to_close_at_workflow_timeout_cap: Some(
                            WorkflowTimeoutCapMetadata {
                                workflow_timeout: sec_dur(workflow_timeout),
                            },
                        ),
                        ..base.clone()
                    },
                ),
                inv::TimeoutRisk::MissingHeartbeatTimeout => (
                    inv::ACTIVITY_MISSING_HEARTBEAT_TIMEOUT,
                    inv::MISSING_HEARTBEAT_TIMEOUT_FOR_LONG_ACTIVITY,
                    TimeoutRiskIssuesMetadata {
                        activity_missing_heartbeat_timeout: Some(MissingHeartbeatTimeoutMetadata {
                            threshold: sec_dur(inv::LONG_RUNNING_ACTIVITY_THRESHOLD_SECONDS),
                        }),
                        ..base.clone()
                    },
                ),
            };
            result.push(InvariantCheckResult {
                issue_id,
                invariant_type: t.to_owned(),
                reason: r.to_owned(),
                metadata: marshal(&m),
            });
            issue_id += 1;
        }
    }
    result
}

// ---------------------------------------------------- invariant: antipatterns

fn antipatterns_check(events: &[pb::HistoryEvent]) -> Vec<InvariantCheckResult> {
    let mut result: Vec<InvariantCheckResult> = Vec::new();
    // detectContinueAsNewInCronWorkflow
    let started = events.iter().find(|e| wf_started(e).is_some());
    if let Some(started) = started {
        let cron = wf_started(started)
            .map(|s| s.cron_schedule.clone())
            .unwrap_or_default();
        if !cron.is_empty() {
            let can = events.iter().find(|e| {
                matches!(&e.attributes,
                    Some(A::WorkflowExecutionContinuedAsNewEventAttributes(a)) if a.initiator == 1)
            });
            // Go returns at the first continued-as-new event only when its
            // initiator is DECIDER; it keeps scanning otherwise.
            if let Some(event) = can {
                result.push(InvariantCheckResult {
                    issue_id: result.len() as i64,
                    invariant_type: CONTINUE_AS_NEW_IN_CRON_WORKFLOW.to_owned(),
                    reason: inv::ANTIPATTERN_CONTINUE_AS_NEW_IN_CRON.to_owned(),
                    metadata: marshal(&AntipatternIssuesMetadata {
                        event_id: event.event_id,
                        continue_as_new_in_cron_workflow: Some(
                            ContinueAsNewInCronWorkflowMetadata {
                                started_event_id: started.event_id,
                                cron_schedule: cron,
                            },
                        ),
                        ..Default::default()
                    }),
                });
            }
        }
    }
    let scheduled: Vec<(i64, i64)> = events
        .iter()
        .filter(|e| activity_scheduled(e).is_some())
        .filter_map(|e| event_nanos(e).map(|t| (e.event_id, t)))
        .collect();
    for burst in inv::detect_activity_schedule_bursts(&scheduled) {
        result.push(InvariantCheckResult {
            issue_id: result.len() as i64,
            invariant_type: ACTIVITY_SCHEDULE_BURST.to_owned(),
            reason: inv::ANTIPATTERN_ACTIVITY_SCHEDULE_BURST.to_owned(),
            metadata: marshal(&AntipatternIssuesMetadata {
                event_id: burst.first_event_id,
                activity_schedule_burst: Some(ActivityScheduleBurstMetadata {
                    last_event_id: burst.last_event_id,
                    event_count: burst.event_count as i64,
                    window_start: format_rfc3339_nanos(burst.window_start_nanos),
                    window_end: format_rfc3339_nanos(burst.window_end_nanos),
                    window_in_seconds: inv::ACTIVITY_BURST_WINDOW_IN_SECONDS,
                    threshold: inv::ACTIVITY_BURST_COUNT_THRESHOLD as i64,
                }),
                ..Default::default()
            }),
        });
    }
    result
}

/// All invariants' `Check` in Go module order (timeout, failure, retry,
/// timeoutrisk, antipatterns), each capped at ten issues.
pub fn check_all(events: &[pb::HistoryEvent]) -> Result<Vec<InvariantCheckResult>, String> {
    let mut result = Vec::new();
    result.extend(cap_number_of_issues(timeout_check(events)?));
    result.extend(cap_number_of_issues(failure_check(events)));
    result.extend(cap_number_of_issues(retry_check(events)));
    result.extend(cap_number_of_issues(timeout_risk_check(events)));
    result.extend(cap_number_of_issues(antipatterns_check(events)));
    Ok(result)
}

// --------------------------------------------------------------- activities

async fn identify_issues_activity(
    dc: DiagnosticsContext,
    actx: ActivityContext,
    raw: Vec<u8>,
) -> ActivityOutput {
    let params: IdentifyIssuesParams =
        converter::decode(&raw).map_err(|e| ActivityFailure::generic(e.to_string()))?;
    let execution = params.execution.map(|exec| pb::WorkflowExecution {
        workflow_id: exec.workflow_id,
        run_id: exec.run_id,
    });
    let mut client = dc.client.clone();
    let tags = [("cadence_role", "frontend_client")];
    let timeout = Duration::from_secs(60);
    let activity_limit = actx
        .remaining_time()
        .map_or(timeout, |left| left.min(timeout));
    let history_deadline = std::time::Instant::now() + activity_limit;
    let fetch = async {
        let mut events = Vec::new();
        let mut token = Vec::new();
        loop {
            crate::metrics::inc_counter(
                dc.metrics.as_ref(),
                HISTORY_SCOPE,
                CADENCE_CLIENT_REQUESTS,
                &tags,
            );
            let start = std::time::Instant::now();
            let response = actx
                .frontend_call(client.get_workflow_history_page(
                    params.domain.clone(),
                    execution.clone(),
                    token,
                    history_deadline.saturating_duration_since(std::time::Instant::now()),
                ))
                .await;
            record_client_result(
                &dc.metrics,
                HISTORY_SCOPE,
                &tags,
                start.elapsed(),
                response.is_err(),
            );
            let resp = response.map_err(|e| format!("failed to get history: {}", e.message()))?;
            if let Some(h) = resp.history {
                events.extend(h.events);
            }
            if resp.next_page_token.is_empty() {
                break;
            }
            token = resp.next_page_token;
        }
        Ok::<_, String>(events)
    };
    let events = tokio::time::timeout(activity_limit, fetch)
        .await
        .map_err(|_| ActivityFailure::generic("failed to get history: context deadline exceeded"))?
        .map_err(ActivityFailure::generic)?;
    let result = check_all(&events).map_err(ActivityFailure::generic)?;
    converter::encode(&result)
        .map(Some)
        .map_err(|e| ActivityFailure::generic(e.to_string()))
}

async fn root_cause_issues_activity(
    dc: DiagnosticsContext,
    actx: ActivityContext,
    raw: Vec<u8>,
) -> ActivityOutput {
    let params: RootCauseIssuesParams =
        converter::decode(&raw).map_err(|e| ActivityFailure::generic(e.to_string()))?;
    let issues = params.issues.unwrap_or_default();
    let mut result = timeout_root_cause(&dc.client, &params.domain, &issues, &actx)
        .await
        .map_err(ActivityFailure::generic)?;
    result.extend(failure_root_cause(&issues));
    // retry, timeoutrisk and antipatterns have no root causes.
    converter::encode(&result)
        .map(Some)
        .map_err(|e| ActivityFailure::generic(e.to_string()))
}

#[cfg(feature = "kafka")]
fn rfc3339_to_millis(s: &str) -> i64 {
    chrono::DateTime::parse_from_rfc3339(s)
        .map(|t| t.timestamp_millis())
        .unwrap_or(0)
}

fn record_latency_histogram(
    metrics: &Sink,
    scope: &str,
    name: &'static str,
    latency: Duration,
    tags: &[(&str, &str)],
) {
    let mut histogram_tags = tags.to_vec();
    histogram_tags.extend([
        ("histogram_start", "1ms"),
        ("histogram_end", "17m28.576s"),
        ("histogram_scale", "1"),
    ]);
    crate::metrics::record_histogram_tagged(
        metrics.as_ref(),
        scope,
        name,
        latency,
        HistogramSpec::GoLow1ms100s,
        &histogram_tags,
    );
}

fn record_client_result(
    metrics: &Sink,
    scope: &str,
    tags: &[(&str, &str)],
    latency: Duration,
    failed: bool,
) {
    crate::metrics::record_timer_tagged_only(
        metrics.as_ref(),
        scope,
        CADENCE_CLIENT_LATENCY,
        latency,
        tags,
    );
    record_latency_histogram(metrics, scope, CADENCE_CLIENT_LATENCY_NS, latency, tags);
    if failed {
        crate::metrics::inc_counter(metrics.as_ref(), scope, CADENCE_CLIENT_ERRORS, tags);
    }
}

#[cfg(feature = "kafka")]
async fn emit_usage_logs_activity(
    dc: DiagnosticsContext,
    actx: ActivityContext,
    raw: Vec<u8>,
) -> ActivityOutput {
    let info: UsageDataInput =
        converter::decode(&raw).map_err(|e| ActivityFailure::generic(e.to_string()))?;
    let Some(kafka) = dc.kafka else {
        eprintln!(
            "messaging client is not provided, skipping emitting wf-diagnostics usage logs domain={}",
            info.domain
        );
        return Ok(None);
    };
    let startup_timeout = actx
        .remaining_time()
        .unwrap_or(activity_options().start_to_close);
    let (producer, topic) = match new_producer(kafka, startup_timeout).await {
        Ok(p) => p,
        Err(_) => {
            eprintln!(
                "producer creation failed, skipping emitting wf-diagnostics usage logs domain={}",
                info.domain
            );
            return Ok(None);
        }
    };
    let data = WfDiagnosticsUsageData {
        domain: info.domain,
        workflow_id: info.workflow_id,
        run_id: info.run_id,
        identity: info.identity,
        issue_type: info.issue_type,
        diagnostics_workflow_id: info.diagnostics_workflow_id,
        diagnostics_run_id: info.diagnostics_run_id,
        environment: info.environment,
        diagnostics_start_time_ms: rfc3339_to_millis(&info.diagnostics_start_time),
        diagnostics_end_time_ms: rfc3339_to_millis(&info.diagnostics_end_time),
        satisfaction_feedback: info.satisfaction_feedback,
    };
    let payload = usage_payload(&data);
    let record = rdkafka::producer::FutureRecord::to(&topic)
        .key(&data.diagnostics_workflow_id)
        .payload(&payload);
    let tags = [("topic", topic.as_str())];
    crate::metrics::inc_counter(
        dc.metrics.as_ref(),
        PUBLISH_SCOPE,
        CADENCE_CLIENT_REQUESTS,
        &tags,
    );
    let start = std::time::Instant::now();
    let result = producer
        .send(
            record,
            rdkafka::util::Timeout::After(Duration::from_secs(10)),
        )
        .await;
    record_client_result(
        &dc.metrics,
        PUBLISH_SCOPE,
        &tags,
        start.elapsed(),
        result.is_err(),
    );
    result.map_err(|(e, _)| ActivityFailure::generic(e.to_string()))?;
    Ok(None)
}

/// Sarama's synchronous producer refreshes broker metadata before it is usable.
#[cfg(feature = "kafka")]
async fn new_producer(
    kafka: KafkaConfig,
    timeout: Duration,
) -> Result<(rdkafka::producer::FutureProducer, String), String> {
    let (topic, brokers) = kafka.producer_target(WF_DIAGNOSTICS_APP_NAME)?;
    let mut cc = rdkafka::config::ClientConfig::new();
    cc.set("bootstrap.servers", brokers.join(","));
    crate::messaging::kafka::apply_auth(&mut cc, &kafka.tls, &kafka.sasl)?;
    let producer: rdkafka::producer::FutureProducer = cc
        .create()
        .map_err(|e: rdkafka::error::KafkaError| e.to_string())?;
    tokio::task::spawn_blocking(move || {
        producer
            .client()
            .fetch_metadata(None, timeout)
            .map_err(|error| error.to_string())?;
        Ok((producer, topic))
    })
    .await
    .map_err(|error| error.to_string())?
}

#[cfg(not(feature = "kafka"))]
async fn emit_usage_logs_activity(
    dc: DiagnosticsContext,
    _actx: ActivityContext,
    raw: Vec<u8>,
) -> ActivityOutput {
    let info: UsageDataInput =
        converter::decode(&raw).map_err(|e| ActivityFailure::generic(e.to_string()))?;
    if dc.kafka.is_some() {
        return Err(ActivityFailure::generic(
            crate::messaging::kafka::KAFKA_UNAVAILABLE.to_owned(),
        ));
    }
    eprintln!(
        "messaging client is not provided, skipping emitting wf-diagnostics usage logs domain={}",
        info.domain
    );
    Ok(None)
}

// ---------------------------------------------------------------- workflows

fn activity_options() -> ActivityOptions {
    ActivityOptions {
        schedule_to_close: Duration::from_secs(10),
        schedule_to_start: Duration::from_secs(5),
        start_to_close: Duration::from_secs(5),
        ..Default::default()
    }
}

fn decode_metadata<M: serde::de::DeserializeOwned>(b: &[u8]) -> Result<M, String> {
    serde_json::from_slice(b).map_err(|e| e.to_string())
}

fn decode_workflow_result<T: serde::de::DeserializeOwned>(
    data: Option<Vec<u8>>,
) -> Result<Option<T>, serde_json::Error> {
    match data {
        Some(data) => converter::decode(&data),
        None => Ok(None),
    }
}

fn encode_report<T: Serialize>(report: &T) -> Result<Vec<u8>, serde_json::Error> {
    let report = cadence_api::enums::to_go_json_value(report)?;
    converter::encode(&report)
}

fn issues_of<M: serde::de::DeserializeOwned>(
    issues: &[InvariantCheckResult],
    types: &[&str],
) -> Result<Vec<IssueResult<M>>, String> {
    issues
        .iter()
        .filter(|i| types.contains(&i.invariant_type.as_str()))
        .map(|i| {
            Ok(IssueResult {
                issue_id: i.issue_id,
                invariant_type: i.invariant_type.clone(),
                reason: i.reason.clone(),
                metadata: decode_metadata(&i.metadata)?,
            })
        })
        .collect()
}

fn timeout_root_causes(
    rcs: &[InvariantRootCauseResult],
) -> Result<Vec<RootCauseEntry<TimeoutRootcauseMetadata>>, String> {
    let pollers = [
        root_cause::POLLERS_STATUS,
        root_cause::MISSING_POLLERS,
        root_cause::SCHEDULE_TO_CLOSE_TIMEOUT_POLLERS_STATUS,
    ];
    let heartbeat = [
        root_cause::NO_HEARTBEAT_TIMEOUT_NO_RETRY_POLICY,
        root_cause::HEARTBEATING_NOT_ENABLED_WITH_RETRY_POLICY,
        root_cause::HEARTBEATING_ENABLED_WITHOUT_RETRY_POLICY,
        root_cause::HEARTBEATING_ENABLED_MISSING_HEARTBEAT,
    ];
    let mut out = Vec::new();
    for rc in rcs {
        let metadata = if pollers.contains(&rc.root_cause.as_str()) {
            TimeoutRootcauseMetadata {
                pollers_metadata: Some(decode_metadata(&rc.metadata)?),
                heart_beating_metadata: None,
            }
        } else if heartbeat.contains(&rc.root_cause.as_str()) {
            TimeoutRootcauseMetadata {
                pollers_metadata: None,
                heart_beating_metadata: Some(decode_metadata(&rc.metadata)?),
            }
        } else {
            continue;
        };
        out.push(RootCauseEntry {
            issue_id: rc.issue_id,
            root_cause_type: rc.root_cause.clone(),
            metadata: Some(metadata),
        });
    }
    Ok(out)
}

fn failure_root_causes(
    rcs: &[InvariantRootCauseResult],
) -> Result<Vec<RootCauseEntry<FailureRootcauseMetadata>>, String> {
    let mut out = Vec::new();
    for rc in rcs {
        let r = rc.root_cause.as_str();
        if r == root_cause::SERVICE_SIDE_ISSUE
            || r == root_cause::SERVICE_SIDE_PANIC
            || r == root_cause::SERVICE_SIDE_CUSTOM_ERROR
            || r == root_cause::HISTORY_SIZE_EXCEEDS_LIMIT
        {
            out.push(RootCauseEntry {
                issue_id: rc.issue_id,
                root_cause_type: rc.root_cause.clone(),
                metadata: None,
            });
        } else if r == root_cause::BLOB_SIZE_LIMIT {
            let m: FailureRootcauseMetadata = decode_metadata(&rc.metadata)?;
            out.push(RootCauseEntry {
                issue_id: rc.issue_id,
                root_cause_type: rc.root_cause.clone(),
                metadata: Some(FailureRootcauseMetadata {
                    blob_size_metadata: m.blob_size_metadata,
                }),
            });
        }
    }
    Ok(out)
}

/// The part of `DiagnosticsWorkflow` after both activities returned.
pub fn build_result(
    check: &[InvariantCheckResult],
    rcs: &[InvariantRootCauseResult],
) -> Result<DiagnosticsWorkflowResult, String> {
    let wrap = |p: &str, e: String| format!("{p}: {e}");
    let mut r = DiagnosticsWorkflowResult::default();
    let timeout_issues = issues_of(
        check,
        &[
            inv::TIMEOUT_TYPE_EXECUTION,
            inv::TIMEOUT_TYPE_ACTIVITY,
            inv::TIMEOUT_TYPE_CHILD_WORKFLOW,
            inv::TIMEOUT_TYPE_DECISION,
        ],
    )
    .map_err(|e| wrap("RetrieveTimeoutIssues", e))?;
    if !timeout_issues.is_empty() {
        r.timeouts = Some(SectionWithRootCause {
            issues: timeout_issues,
            root_cause: timeout_root_causes(rcs)
                .map_err(|e| wrap("RetrieveTimeoutRootCause", e))?,
            runbook: LINK_TO_TIMEOUTS_RUNBOOK.to_owned(),
        });
    }
    let failure_issues = issues_of(
        check,
        &[
            inv::ACTIVITY_FAILED,
            inv::WORKFLOW_FAILED,
            inv::DECISION_CAUSED_FAILURE,
        ],
    )
    .map_err(|e| wrap("RetrieveFailureIssues", e))?;
    if !failure_issues.is_empty() {
        r.failures = Some(SectionWithRootCause {
            issues: failure_issues,
            root_cause: failure_root_causes(rcs)
                .map_err(|e| wrap("RetrieveFailureRootCause", e))?,
            runbook: LINK_TO_FAILURES_RUNBOOK.to_owned(),
        });
    }
    let retry_issues = issues_of(
        check,
        &[
            inv::WORKFLOW_RETRY_ISSUE,
            inv::ACTIVITY_RETRY_ISSUE,
            inv::ACTIVITY_HEARTBEAT_ISSUE,
        ],
    )
    .map_err(|e| wrap("RetrieveRetryIssues", e))?;
    if !retry_issues.is_empty() {
        r.retries = Some(Section {
            issues: retry_issues,
            runbook: LINK_TO_RETRIES_RUNBOOK.to_owned(),
        });
    }
    let risk_issues = issues_of(
        check,
        &[
            inv::ACTIVITY_START_TO_CLOSE_AT_WORKFLOW_TIMEOUT_CAP,
            inv::ACTIVITY_MISSING_HEARTBEAT_TIMEOUT,
        ],
    )
    .map_err(|e| wrap("RetrieveTimeoutRiskIssues", e))?;
    if !risk_issues.is_empty() {
        r.timeout_risks = Some(Section {
            issues: risk_issues,
            runbook: LINK_TO_TIMEOUT_RISKS_RUNBOOK.to_owned(),
        });
    }
    let anti_issues = issues_of(
        check,
        &[ACTIVITY_SCHEDULE_BURST, CONTINUE_AS_NEW_IN_CRON_WORKFLOW],
    )
    .map_err(|e| wrap("RetrieveAntipatternsIssues", e))?;
    if !anti_issues.is_empty() {
        r.antipatterns = Some(Section {
            issues: anti_issues,
            runbook: LINK_TO_ANTIPATTERNS_RUNBOOK.to_owned(),
        });
    }
    Ok(r)
}

/// Go `DiagnosticsWorkflow`.
pub async fn diagnostics_workflow(
    metrics: Sink,
    ctx: WorkflowContext,
    raw: Vec<u8>,
) -> WorkflowResult {
    let params: DiagnosticsWorkflowInput =
        converter::decode(&raw).map_err(|e| WorkflowError::generic(e.to_string()))?;
    let domain = if params.domain.is_empty() {
        "_unknown_"
    } else {
        params.domain.as_str()
    };
    let tags = [("domain", domain)];
    crate::metrics::inc_counter(
        metrics.as_ref(),
        DIAGNOSTICS_WORKFLOW_SCOPE,
        DIAGNOSTICS_WORKFLOW_STARTED_COUNT,
        &tags,
    );
    let diag_start = ctx.now_nanos();
    let sw = std::time::Instant::now();
    let result = async {
        let opts = activity_options();
        let check = ctx
            .execute_activity(
                IDENTIFY_ISSUES_ACTIVITY,
                &opts,
                &IdentifyIssuesParams {
                    execution: Some(WorkflowExecution {
                        workflow_id: params.workflow_id.clone(),
                        run_id: params.run_id.clone(),
                    }),
                    domain: params.domain.clone(),
                },
            )
            .await
            .map_err(|e| format!("IdentifyIssues: {}", e.go_message()))?;
        let root_cause_input = RootCauseIssuesParams {
            domain: params.domain.clone(),
            issues: decode_workflow_result(check).map_err(|e| format!("IdentifyIssues: {e}"))?,
        };
        let rcs = ctx
            .execute_activity(ROOT_CAUSE_ISSUES_ACTIVITY, &opts, &root_cause_input)
            .await
            .map_err(|e| format!("RootCauseIssues: {}", e.go_message()))?;
        let rcs: Vec<InvariantRootCauseResult> = decode_workflow_result(rcs)
            .map_err(|e| format!("RootCauseIssues: {e}"))?
            .unwrap_or_default();
        let r = build_result(root_cause_input.issues.as_deref().unwrap_or_default(), &rcs)?;
        crate::metrics::inc_counter(
            metrics.as_ref(),
            DIAGNOSTICS_WORKFLOW_SCOPE,
            DIAGNOSTICS_WORKFLOW_SUCCESS,
            &tags,
        );
        Ok::<_, String>(r)
    }
    .await;
    // Go deferred stopwatch + histogram.
    let wall_latency = sw.elapsed();
    let elapsed = u64::try_from(ctx.now_nanos() - diag_start).unwrap_or(0);
    for tags in [tags, [("domain", "all")]] {
        crate::metrics::record_timer_tagged_only(
            metrics.as_ref(),
            DIAGNOSTICS_WORKFLOW_SCOPE,
            DIAGNOSTICS_WORKFLOW_EXECUTION_LATENCY,
            wall_latency,
            &tags,
        );
        record_latency_histogram(
            &metrics,
            DIAGNOSTICS_WORKFLOW_SCOPE,
            DIAGNOSTICS_WORKFLOW_EXECUTION_LATENCY_HISTOGRAM,
            Duration::from_nanos(elapsed),
            &tags,
        );
    }
    let r = result.map_err(WorkflowError::generic)?;
    encode_report(&r)
        .map(Some)
        .map_err(|e| WorkflowError::generic(e.to_string()))
}

/// Go `DiagnosticsStarterWorkflow`.
pub async fn diagnostics_starter_workflow(
    cluster: String,
    ctx: WorkflowContext,
    raw: Vec<u8>,
) -> WorkflowResult {
    let params: DiagnosticsStarterWorkflowInput =
        converter::decode(&raw).map_err(|e| WorkflowError::generic(e.to_string()))?;
    let state = Rc::new(RefCell::new(DiagnosticsStarterWorkflowResult {
        diagnostics_result: Some(DiagnosticsWorkflowResult::default()),
        diagnostics_completed: false,
    }));
    let q = state.clone();
    ctx.set_query_handler(QUERY_REPORT, move |_| {
        encode_report(&*q.borrow()).map_err(|e| e.to_string())
    });

    let info = ctx.info();
    let opts = ChildWorkflowOptions {
        execution_start_to_close: Duration::from_secs(
            u64::try_from(info.execution_start_to_close_seconds).unwrap_or(0),
        ),
        task_start_to_close: Duration::from_secs(
            u64::try_from(info.task_start_to_close_seconds).unwrap_or(0),
        ),
        ..Default::default()
    };
    let child = ctx.execute_child_workflow(
        WORKFLOW_TYPE,
        &opts,
        &DiagnosticsWorkflowInput {
            domain: params.domain.clone(),
            workflow_id: params.workflow_id.clone(),
            run_id: params.run_id.clone(),
        },
    );
    let child_run_id = child.started().await.map_err(|e| {
        WorkflowError::generic(format!(
            "Workflow Diagnostics start failed: {}",
            e.go_message()
        ))
    })?;
    let child_wf_id = child.workflow_id().to_owned();
    let child_start = ctx.now_nanos();
    let result = child.await.map_err(|e| {
        WorkflowError::generic(format!("Workflow Diagnostics failed: {}", e.go_message()))
    })?;
    let result: DiagnosticsWorkflowResult = decode_workflow_result(result)
        .map_err(|e| WorkflowError::generic(format!("Workflow Diagnostics failed: {e}")))?
        .unwrap_or_default();
    let sections = result.sections();
    {
        let mut s = state.borrow_mut();
        s.diagnostics_result = Some(result);
        s.diagnostics_completed = true;
    }
    let child_end = ctx.now_nanos();

    let usage = UsageDataInput {
        domain: params.domain.clone(),
        workflow_id: params.workflow_id.clone(),
        run_id: params.run_id.clone(),
        identity: params.identity.clone(),
        issue_type: get_issue_type(sections),
        diagnostics_workflow_id: child_wf_id,
        diagnostics_run_id: child_run_id,
        environment: cluster,
        diagnostics_start_time: format_rfc3339_nanos(child_start),
        diagnostics_end_time: format_rfc3339_nanos(child_end),
        satisfaction_feedback: false,
    };
    if let Err(e) = ctx
        .execute_activity(EMIT_USAGE_LOGS_ACTIVITY, &activity_options(), &usage)
        .await
    {
        if !ctx.is_replaying() {
            eprintln!(
                "wf-diagnostics usage logs emission failed workflow_id={} run_id={}: {e}",
                info.workflow_id, info.run_id
            );
        }
    }
    let result = encode_report(&*state.borrow());
    result
        .map(Some)
        .map_err(|e| WorkflowError::generic(e.to_string()))
}

/// Go `diagnostics.New(...).Start()` registrations.
pub fn register_sdk(
    workflows: &mut crate::sdk::registry::Registry,
    activities: &mut crate::sdk::activity::ActivityRegistry,
    dc: DiagnosticsContext,
) {
    let m = dc.metrics.clone();
    workflows.register_workflow(WORKFLOW_TYPE, move |c, i| {
        diagnostics_workflow(m.clone(), c, i)
    });
    let cluster = dc.cluster.clone();
    workflows.register_workflow(STARTER_WORKFLOW_TYPE, move |c, i| {
        diagnostics_starter_workflow(cluster.clone(), c, i)
    });
    macro_rules! act {
        ($name:expr, $f:path) => {{
            let dc = dc.clone();
            activities.register($name, move |c, i| $f(dc.clone(), c, i));
        }};
    }
    act!(IDENTIFY_ISSUES_ACTIVITY, identify_issues_activity);
    act!(ROOT_CAUSE_ISSUES_ACTIVITY, root_cause_issues_activity);
    act!(EMIT_USAGE_LOGS_ACTIVITY, emit_usage_logs_activity);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "kafka")]
    #[tokio::test]
    async fn optional_usage_producer_requires_broker_metadata() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let config = serde_yaml::from_str(&format!(
            "applications: {{workflow-diagnostics: {{topic: usage}}}}\n\
             topics: {{usage: {{cluster: test}}}}\n\
             clusters: {{test: {{brokers: ['{}']}}}}",
            listener.local_addr().unwrap()
        ))
        .unwrap();
        // A listening socket can accept TCP without answering Kafka requests.
        assert!(new_producer(config, Duration::from_millis(100))
            .await
            .is_err());
    }

    fn ev(id: i64, secs: i64, a: A) -> pb::HistoryEvent {
        pb::HistoryEvent {
            event_id: id,
            event_time: Some(prost_types::Timestamp {
                seconds: secs,
                nanos: 0,
            }),
            attributes: Some(a),
            ..Default::default()
        }
    }

    fn d(s: i64) -> Option<prost_types::Duration> {
        Some(prost_types::Duration {
            seconds: s,
            nanos: 0,
        })
    }

    fn started(exec_timeout: i64) -> A {
        A::WorkflowExecutionStartedEventAttributes(pb::WorkflowExecutionStartedEventAttributes {
            task_list: Some(pb::TaskList {
                name: "tl".into(),
                kind: 1,
                ..Default::default()
            }),
            execution_start_to_close_timeout: d(exec_timeout),
            ..Default::default()
        })
    }

    #[test]
    fn execution_timeout_issue_matches_go_shape() {
        let events = vec![
            ev(1, 100, started(600)),
            pb::HistoryEvent {
                task_id: 23,
                ..ev(
                    2,
                    101,
                    A::DecisionTaskScheduledEventAttributes(
                        pb::DecisionTaskScheduledEventAttributes {
                            start_to_close_timeout: d(0),
                            ..Default::default()
                        },
                    ),
                )
            },
            ev(
                3,
                700,
                A::WorkflowExecutionTimedOutEventAttributes(
                    pb::WorkflowExecutionTimedOutEventAttributes { timeout_type: 1 },
                ),
            ),
        ];
        let r = timeout_check(&events).unwrap();
        assert_eq!(r.len(), 1);
        assert_eq!(r[0].invariant_type, inv::TIMEOUT_TYPE_EXECUTION);
        assert_eq!(r[0].reason, "START_TO_CLOSE");
        let m: serde_json::Value = serde_json::from_slice(&r[0].metadata).unwrap();
        assert_eq!(m["EventID"], 3);
        assert_eq!(m["ConfiguredTimeout"], 600_i64 * NANOS_PER_SEC);
        assert_eq!(
            m["ExecutionTimeout"]["ExecutionTime"],
            600_i64 * NANOS_PER_SEC
        );
        assert_eq!(
            m["ExecutionTimeout"]["Tasklist"],
            serde_json::json!({"name": "tl", "kind": "NORMAL"})
        );
        assert_eq!(
            m["ExecutionTimeout"]["LastOngoingEvent"],
            serde_json::json!({
                "eventId": 2,
                "timestamp": 101 * NANOS_PER_SEC,
                "eventType": "DecisionTaskScheduled",
                "taskId": 23,
                "decisionTaskScheduledEventAttributes": {"startToCloseTimeoutSeconds": 0},
            })
        );
        assert!(m.get("ActivityTimeout").is_none());

        let mut old = m.clone();
        let old_event = &mut old["ExecutionTimeout"]["LastOngoingEvent"];
        old_event["version"] = 0.into();
        old_event["decisionTaskScheduledEventAttributes"]["attempt"] = 0.into();
        let persisted: TimeoutIssuesMetadata = serde_json::from_value(old).unwrap();
        let current: TimeoutIssuesMetadata = serde_json::from_value(m.clone()).unwrap();
        assert_eq!(persisted, current);
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&marshal(&persisted)).unwrap(),
            m
        );

        let event = persisted
            .execution_timeout
            .unwrap()
            .last_ongoing_event
            .unwrap();
        let archive_event = cadence_api::enums::to_go_json_value(&event).unwrap();
        assert_eq!(
            archive_event["decisionTaskScheduledEventAttributes"]["attempt"],
            0
        );
    }

    #[test]
    fn activity_timeout_and_heartbeat_root_cause() {
        let events = vec![
            ev(1, 0, started(0)),
            ev(
                2,
                10,
                A::ActivityTaskScheduledEventAttributes(pb::ActivityTaskScheduledEventAttributes {
                    activity_id: "a".into(),
                    start_to_close_timeout: d(30),
                    task_list: Some(pb::TaskList {
                        name: "atl".into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
            ),
            ev(
                3,
                12,
                A::ActivityTaskStartedEventAttributes(Default::default()),
            ),
            ev(
                4,
                42,
                A::ActivityTaskTimedOutEventAttributes(pb::ActivityTaskTimedOutEventAttributes {
                    scheduled_event_id: 2,
                    started_event_id: 3,
                    timeout_type: 1,
                    ..Default::default()
                }),
            ),
        ];
        let r = timeout_check(&events).unwrap();
        assert_eq!(r.len(), 1);
        let m: TimeoutIssuesMetadata = serde_json::from_slice(&r[0].metadata).unwrap();
        let a = m.activity_timeout.unwrap();
        assert_eq!(a.time_elapsed, 30 * NANOS_PER_SEC);
        assert_eq!(a.timeout_type, Some(TimeoutType::StartToClose));
        let rc = check_heartbeat_status(&r[0]).unwrap();
        assert_eq!(rc.len(), 1);
        assert_eq!(
            rc[0].root_cause,
            root_cause::NO_HEARTBEAT_TIMEOUT_NO_RETRY_POLICY
        );
        // Retry invariant: heartbeat 0 < StartToClose 30, no retry policies.
        assert!(retry_check(&events).is_empty());

        let report = build_result(&r, &rc).unwrap();
        let wire: serde_json::Value = converter::decode(&encode_report(&report).unwrap()).unwrap();
        assert_eq!(
            wire["Timeouts"]["Issues"][0]["Metadata"]["ActivityTimeout"]["TimeoutType"],
            "START_TO_CLOSE"
        );
    }

    #[test]
    fn continued_runs_report_the_closing_failure_or_timeout() {
        for (decision_id, reason, timeouts, failures) in [
            (EMPTY_EVENT_ID, Some("execution timeout"), 1, 0),
            (2, Some("cadenceInternal:Panic"), 0, 1),
            (EMPTY_EVENT_ID, None, 0, 0),
            (2, None, 0, 0),
        ] {
            let events = vec![
                ev(1, 0, started(60)),
                ev(
                    2,
                    1,
                    A::DecisionTaskCompletedEventAttributes(
                        pb::DecisionTaskCompletedEventAttributes {
                            identity: "worker@host".into(),
                            ..Default::default()
                        },
                    ),
                ),
                ev(
                    3,
                    60,
                    A::WorkflowExecutionContinuedAsNewEventAttributes(
                        pb::WorkflowExecutionContinuedAsNewEventAttributes {
                            decision_task_completed_event_id: decision_id,
                            failure: reason.map(|reason| pb::Failure {
                                reason: reason.into(),
                                ..Default::default()
                            }),
                            ..Default::default()
                        },
                    ),
                ),
            ];
            let timeout_issues = timeout_check(&events).unwrap();
            let failure_issues = failure_check(&events);
            assert_eq!(timeout_issues.len(), timeouts);
            assert_eq!(failure_issues.len(), failures);
            if let Some(issue) = timeout_issues.first() {
                assert_eq!(issue.reason, "START_TO_CLOSE");
            }
            if let Some(issue) = failure_issues.first() {
                let metadata: FailureIssuesMetadata =
                    serde_json::from_slice(&issue.metadata).unwrap();
                assert_eq!(metadata.event_id, 3);
                assert_eq!(metadata.identity, "worker@host");
            }
        }
    }

    #[test]
    fn failure_issue_reads_identity_and_root_cause() {
        let events = vec![
            ev(1, 0, started(0)),
            ev(
                4,
                1,
                A::DecisionTaskCompletedEventAttributes(pb::DecisionTaskCompletedEventAttributes {
                    identity: "worker@host".into(),
                    ..Default::default()
                }),
            ),
            ev(
                5,
                2,
                A::WorkflowExecutionFailedEventAttributes(
                    pb::WorkflowExecutionFailedEventAttributes {
                        failure: Some(pb::Failure {
                            reason: "cadenceInternal:Panic".into(),
                            ..Default::default()
                        }),
                        decision_task_completed_event_id: 4,
                    },
                ),
            ),
        ];
        let issues = failure_check(&events);
        assert_eq!(issues.len(), 1);
        let m: FailureIssuesMetadata = serde_json::from_slice(&issues[0].metadata).unwrap();
        assert_eq!(m.identity, "worker@host");
        let rcs = failure_root_cause(&issues);
        assert_eq!(rcs[0].root_cause, root_cause::SERVICE_SIDE_PANIC);
        let res = build_result(&issues, &rcs).unwrap();
        let f = res.failures.as_ref().unwrap();
        assert_eq!(f.root_cause[0].metadata, None);
        assert_eq!(get_issue_type(res.sections()), "-Failure");
        let json = serde_json::to_value(&res).unwrap();
        assert!(json["Timeouts"].is_null());
        assert_eq!(json["Failures"]["Runbook"], LINK_TO_FAILURES_RUNBOOK);
    }

    #[test]
    fn check_result_metadata_is_base64() {
        let r = InvariantCheckResult {
            issue_id: 0,
            invariant_type: "t".into(),
            reason: "r".into(),
            metadata: b"{}".to_vec(),
        };
        let s = serde_json::to_string(&r).unwrap();
        assert_eq!(
            s,
            r#"{"IssueID":0,"InvariantType":"t","Reason":"r","Metadata":"e30="}"#
        );
        let back: InvariantCheckResult = serde_json::from_str(&s).unwrap();
        assert_eq!(back, r);
    }

    #[test]
    fn cron_continue_as_new_antipattern() {
        let A::WorkflowExecutionStartedEventAttributes(mut s) = started(0) else {
            unreachable!()
        };
        s.cron_schedule = "* * * * *".into();
        let events = vec![
            ev(1, 0, A::WorkflowExecutionStartedEventAttributes(s)),
            ev(
                5,
                1,
                A::WorkflowExecutionContinuedAsNewEventAttributes(
                    pb::WorkflowExecutionContinuedAsNewEventAttributes {
                        initiator: 1,
                        ..Default::default()
                    },
                ),
            ),
        ];
        let r = antipatterns_check(&events);
        assert_eq!(r.len(), 1);
        assert_eq!(r[0].invariant_type, CONTINUE_AS_NEW_IN_CRON_WORKFLOW);
        let m: AntipatternIssuesMetadata = serde_json::from_slice(&r[0].metadata).unwrap();
        assert_eq!(m.event_id, 5);
        assert_eq!(
            m.continue_as_new_in_cron_workflow.unwrap().cron_schedule,
            "* * * * *"
        );
    }
}
