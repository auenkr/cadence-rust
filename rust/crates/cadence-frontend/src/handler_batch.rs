//! Port of Go `service/frontend/api/handler_batch.go` (BatchAPI).
//!
//! Start/Describe/List/Stop/Update are thin layers over the `cadence-batcher`
//! system workflow: they translate a batch ID into the deterministic workflow
//! ID `cadence-sys-batch-operation:<domain>:<batchID>` in the
//! `cadence-batcher` domain and call the inner (unwrapped) workflow handlers,
//! exactly like Go's `wh.StartWorkflowExecution` etc. Access control, rate
//! limiting and metering wrap the public operation only.
#![allow(clippy::result_large_err)]

use cadence_api::batch::{
    BatchOperation, BatchOperationLimits, BatchOperationListEntry, BatchOperationProgress,
    DescribeBatchOperationRequest, DescribeBatchOperationResponse, ListBatchOperationsRequest,
    ListBatchOperationsResponse, StartBatchOperationRequest, StartBatchOperationResponse,
    StopBatchOperationRequest, StopBatchOperationResponse, UpdateBatchOperationRequest,
    UpdateBatchOperationResponse, OPERATION_TYPE_CANCEL, OPERATION_TYPE_REFRESH,
    OPERATION_TYPE_REPLICATE, OPERATION_TYPE_SIGNAL, OPERATION_TYPE_TERMINATE, STATE_COMPLETED,
    STATE_FAILED, STATE_INVALID, STATE_RUNNING, STATE_STOPPED,
};
use cadence_api::enums::WorkflowExecutionCloseStatus;
use cadence_api::errors::{BadRequestError, CadenceError, InternalServiceError};
use cadence_api::service_types::{
    DescribeWorkflowExecutionRequest, DescribeWorkflowExecutionResponse,
    ListWorkflowExecutionsRequest, ListWorkflowExecutionsResponse,
};
use cadence_api::types::{
    Memo, RetryPolicy, SearchAttributes, SignalWorkflowExecutionRequest,
    StartWorkflowExecutionRequest, TaskList, TerminateWorkflowExecutionRequest, WorkflowExecution,
    WorkflowType,
};
use cadence_api::validation::{err_domain_not_set, err_request_not_set};
use cadence_worker::batcher::{
    BatchParams, HeartBeatDetails, TASK_LIST, TUNE_SIGNAL, V2_WORKFLOW_TYPE,
};
use serde_json::Value;
use std::collections::HashMap;

use crate::handler_workflow::WorkflowFuture;

pub const OPERATIONS: [&str; 5] = [
    "StartBatchOperation",
    "DescribeBatchOperation",
    "ListBatchOperations",
    "StopBatchOperation",
    "UpdateBatchOperation",
];

/// Go `constants.BatcherLocalDomainName`.
pub const BATCHER_DOMAIN: &str = "cadence-batcher";
/// Go `batchOperationWorkflowIDPrefix`.
pub const WORKFLOW_ID_PREFIX: &str = "cadence-sys-batch-operation:";
/// Go `batchOperationDecisionTimeout` (seconds).
pub const DECISION_TIMEOUT_SECONDS: i32 = 10;
/// Go `int32(batcher.InfiniteDuration.Seconds())` (20 years).
pub const INFINITE_SECONDS: i32 = 20 * 365 * 24 * 60 * 60;

/// True for the five BatchAPI operations.
#[must_use]
pub fn is_batch_operation(operation: &str) -> bool {
    OPERATIONS.contains(&operation)
}

/// Environment the handler needs from the surrounding `Handler`: the domain
/// cache lookup (`GetDomainCache().GetDomainID`) and the inner workflow
/// handler (no auth, redirection, rate limit or metering).
pub trait BatchEnv: Send + Sync {
    fn check_domain(&self, domain: &str) -> Result<(), CadenceError>;
    fn dispatch<'a>(&'a self, operation: &'static str, request: Value) -> WorkflowFuture<'a>;
}

fn bad_request(error: BadRequestError) -> CadenceError {
    CadenceError::BadRequest(error)
}

fn bad(message: &str) -> CadenceError {
    CadenceError::BadRequest(BadRequestError::new(message))
}

fn internal(message: String) -> CadenceError {
    CadenceError::Internal(InternalServiceError::new(message))
}

fn err_batch_id_not_set() -> CadenceError {
    bad("BatchID is not set on request.")
}

fn err_query_not_set() -> CadenceError {
    bad("WorkflowQuery is not set on request.")
}

/// Go `batchOperationWorkflowID`.
#[must_use]
pub fn batch_operation_workflow_id(domain: &str, batch_id: &str) -> String {
    format!("{WORKFLOW_ID_PREFIX}{domain}:{batch_id}")
}

/// Go `batchOperationRetryPolicy` (mirrors the CLI's copy of the activity retry policy).
#[must_use]
pub fn batch_operation_retry_policy() -> RetryPolicy {
    RetryPolicy {
        initial_interval_in_seconds: i32::try_from(
            cadence_worker::batcher::ACTIVITY_RETRY_INITIAL_INTERVAL_SECONDS,
        )
        .unwrap_or(10),
        backoff_coefficient: cadence_worker::batcher::ACTIVITY_RETRY_BACKOFF_COEFFICIENT_MILLI
            as f64
            / 1000.0,
        maximum_interval_in_seconds: i32::try_from(
            cadence_worker::batcher::ACTIVITY_RETRY_MAXIMUM_INTERVAL_SECONDS,
        )
        .unwrap_or(300),
        maximum_attempts: 0,
        non_retriable_error_reasons: vec![
            cadence_worker::batcher::NON_RETRIABLE_ERROR_REASON.to_owned()
        ],
        expiration_interval_in_seconds: INFINITE_SECONDS,
        jitter_coefficient: 0.0,
    }
}

/// Go `json.Marshal(string)`: HTML-significant characters and U+2028/2029 are escaped.
fn go_json_string(value: &str) -> Result<Vec<u8>, serde_json::Error> {
    let encoded = serde_json::to_string(value)?;
    let mut out = String::with_capacity(encoded.len());
    for ch in encoded.chars() {
        match ch {
            '<' => out.push_str("\\u003c"),
            '>' => out.push_str("\\u003e"),
            '&' => out.push_str("\\u0026"),
            '\u{2028}' => out.push_str("\\u2028"),
            '\u{2029}' => out.push_str("\\u2029"),
            other => out.push(other),
        }
    }
    Ok(out.into_bytes())
}

/// Go `batchOperationMemo`: `{"Reason": json(reason)}`.
pub fn batch_operation_memo(reason: &str) -> Result<Memo, serde_json::Error> {
    Ok(Memo {
        fields: Some(HashMap::from([(
            "Reason".to_owned(),
            go_json_string(reason)?,
        )])),
    })
}

/// Go `batchOperationSearchAttributes`: `CustomDomain` and `Operator`.
pub fn batch_operation_search_attributes(
    domain: &str,
    operator: &str,
) -> Result<SearchAttributes, serde_json::Error> {
    Ok(SearchAttributes {
        indexed_fields: Some(HashMap::from([
            ("CustomDomain".to_owned(), go_json_string(domain)?),
            ("Operator".to_owned(), go_json_string(operator)?),
        ])),
    })
}

/// Go `batcher.BatchTypeFromOperation`.
#[must_use]
pub fn batch_type_from_operation(operation: &BatchOperation) -> &'static str {
    match operation.operation_type {
        Some(OPERATION_TYPE_TERMINATE) => "terminate",
        Some(OPERATION_TYPE_CANCEL) => "cancel",
        Some(OPERATION_TYPE_SIGNAL) => "signal",
        Some(OPERATION_TYPE_REPLICATE) => "replicate",
        Some(OPERATION_TYPE_REFRESH) => "refresh",
        _ => "",
    }
}

/// Go `toBatchParams`: the JSON input of the batch workflow, normalized so
/// consumers that only read the legacy fields can still tell the operation.
#[must_use]
pub fn to_batch_params(request: &StartBatchOperationRequest) -> BatchParams {
    let mut params = BatchParams {
        domain_name: request.domain.clone(),
        query: request.query.clone(),
        reason: request.reason.clone(),
        operation: request.operation.clone(),
        ..BatchParams::default()
    };
    if let Some(limits) = &request.limits {
        params.rps = limits.rps;
        params.concurrency = limits.concurrency;
        params.page_size = limits.page_size;
    }
    params.normalize_operation();
    params
}

/// Go `validateStartBatchOperationRequest`.
pub fn validate_start_request(
    request: Option<&StartBatchOperationRequest>,
) -> Result<(), CadenceError> {
    let request = request.ok_or_else(|| bad_request(err_request_not_set()))?;
    if request.domain.is_empty() {
        return Err(bad_request(err_domain_not_set()));
    }
    if request.batch_id.is_empty() {
        return Err(err_batch_id_not_set());
    }
    if request.query.is_empty() {
        return Err(err_query_not_set());
    }
    let Some(operation) = request.operation.as_ref() else {
        return Err(bad("Operation is not set on request."));
    };
    if batch_type_from_operation(operation).is_empty() {
        return Err(bad(
            "Operation.OperationType is not set or invalid on request.",
        ));
    }
    // Go `batcher.ValidateParams`: the same required-field checks the workflow
    // makes on its first decision (defaults never change validity).
    cadence_worker::batcher::validate_and_default(to_batch_params(request))
        .map_err(|message| CadenceError::BadRequest(BadRequestError::new(message)))?;
    Ok(())
}

/// Go `validateDescribeBatchOperationRequest`.
pub fn validate_describe_request(
    request: Option<&DescribeBatchOperationRequest>,
) -> Result<(), CadenceError> {
    let request = request.ok_or_else(|| bad_request(err_request_not_set()))?;
    if request.domain.is_empty() {
        return Err(bad_request(err_domain_not_set()));
    }
    if request.batch_id.is_empty() {
        return Err(err_batch_id_not_set());
    }
    Ok(())
}

/// Go `validateListBatchOperationsRequest`.
pub fn validate_list_request(
    request: Option<&ListBatchOperationsRequest>,
) -> Result<(), CadenceError> {
    let request = request.ok_or_else(|| bad_request(err_request_not_set()))?;
    if request.domain.is_empty() {
        return Err(bad_request(err_domain_not_set()));
    }
    match request.state {
        STATE_INVALID | STATE_RUNNING | STATE_COMPLETED | STATE_FAILED | STATE_STOPPED => Ok(()),
        _ => Err(bad(
            "State filter must be unset or a valid BatchOperationState.",
        )),
    }
}

/// Go `validateStopBatchOperationRequest`.
pub fn validate_stop_request(
    request: Option<&StopBatchOperationRequest>,
) -> Result<(), CadenceError> {
    let request = request.ok_or_else(|| bad_request(err_request_not_set()))?;
    if request.domain.is_empty() {
        return Err(bad_request(err_domain_not_set()));
    }
    if request.batch_id.is_empty() {
        return Err(err_batch_id_not_set());
    }
    Ok(())
}

/// Go `validateUpdateBatchOperationRequest`.
pub fn validate_update_request(
    request: Option<&UpdateBatchOperationRequest>,
) -> Result<(), CadenceError> {
    let request = request.ok_or_else(|| bad_request(err_request_not_set()))?;
    if request.domain.is_empty() {
        return Err(bad_request(err_domain_not_set()));
    }
    if request.batch_id.is_empty() {
        return Err(err_batch_id_not_set());
    }
    if request.rps < 0 {
        return Err(bad("RPS must not be negative."));
    }
    if request.concurrency < 0 {
        return Err(bad("Concurrency must not be negative."));
    }
    if request.rps == 0 && request.concurrency == 0 {
        return Err(bad(
            "At least one of RPS or Concurrency must be set to update a batch operation.",
        ));
    }
    Ok(())
}

/// Go `batchOperationStateFromCloseStatus`.
#[must_use]
pub fn state_from_close_status(close_status: Option<WorkflowExecutionCloseStatus>) -> i32 {
    match close_status {
        None => STATE_RUNNING,
        Some(
            WorkflowExecutionCloseStatus::Completed | WorkflowExecutionCloseStatus::ContinuedAsNew,
        ) => STATE_COMPLETED,
        Some(WorkflowExecutionCloseStatus::Failed | WorkflowExecutionCloseStatus::TimedOut) => {
            STATE_FAILED
        }
        Some(WorkflowExecutionCloseStatus::Canceled | WorkflowExecutionCloseStatus::Terminated) => {
            STATE_STOPPED
        }
        #[allow(unreachable_patterns)]
        Some(_) => STATE_INVALID,
    }
}

/// Go `batchOperationStateQueryClause`.
#[must_use]
pub fn state_query_clause(state: i32) -> String {
    let status = |s: WorkflowExecutionCloseStatus| s as i32;
    match state {
        STATE_RUNNING => " and CloseTime = missing".to_owned(),
        STATE_COMPLETED => format!(
            " and CloseStatus = {}",
            status(WorkflowExecutionCloseStatus::Completed)
        ),
        STATE_FAILED => format!(
            " and (CloseStatus = {} or CloseStatus = {})",
            status(WorkflowExecutionCloseStatus::Failed),
            status(WorkflowExecutionCloseStatus::TimedOut)
        ),
        STATE_STOPPED => format!(
            " and (CloseStatus = {} or CloseStatus = {})",
            status(WorkflowExecutionCloseStatus::Canceled),
            status(WorkflowExecutionCloseStatus::Terminated)
        ),
        _ => String::new(),
    }
}

/// Go `heartBeatDetailsFromPendingActivities`: the first pending activity's
/// heartbeat details, or `None` when absent or undecodable.
fn heartbeat_details(response: &DescribeWorkflowExecutionResponse) -> Option<HeartBeatDetails> {
    let first = response.pending_activities.first()?;
    serde_json::from_slice(&first.heartbeat_details).ok()
}

/// JSON string stored by Go in a memo / search attribute field; undecodable
/// or missing values read as empty (Go ignores the unmarshal error).
fn json_string_field(fields: Option<&HashMap<String, Vec<u8>>>, key: &str) -> String {
    fields
        .and_then(|fields| fields.get(key))
        .and_then(|bytes| serde_json::from_slice::<String>(bytes).ok())
        .unwrap_or_default()
}

fn parse<T: serde::de::DeserializeOwned>(request: Value) -> Result<Option<T>, CadenceError> {
    if request.is_null() {
        return Ok(None);
    }
    serde_json::from_value(request)
        .map(Some)
        .map_err(|error| CadenceError::BadRequest(BadRequestError::new(error.to_string())))
}

fn parse_response<T: serde::de::DeserializeOwned>(response: Value) -> Result<T, CadenceError> {
    serde_json::from_value(response).map_err(|error| internal(error.to_string()))
}

fn to_value<T: serde::Serialize>(value: &T) -> Result<Value, CadenceError> {
    serde_json::to_value(value).map_err(|error| internal(error.to_string()))
}

/// Entry point used by `Handler` for the five BatchAPI operations.
pub fn run<'a>(env: &'a dyn BatchEnv, operation: &'a str, request: Value) -> WorkflowFuture<'a> {
    Box::pin(async move {
        match operation {
            "StartBatchOperation" => start(env, parse(request)?).await,
            "DescribeBatchOperation" => describe(env, parse(request)?).await,
            "ListBatchOperations" => list(env, parse(request)?).await,
            "StopBatchOperation" => stop(env, parse(request)?).await,
            "UpdateBatchOperation" => update(env, parse(request)?).await,
            other => Err(bad(&format!("unknown batch operation: {other}"))),
        }
    })
}

async fn start(
    env: &dyn BatchEnv,
    request: Option<StartBatchOperationRequest>,
) -> Result<Value, CadenceError> {
    validate_start_request(request.as_ref())?;
    let request = request.unwrap_or_default();
    env.check_domain(&request.domain)?;

    let params = to_batch_params(&request);
    let input = serde_json::to_vec(&params)
        .map_err(|error| internal(format!("failed to serialize batch workflow input: {error}")))?;
    let memo = batch_operation_memo(&request.reason)
        .map_err(|error| internal(format!("failed to encode batch job memo: {error}")))?;
    let search_attributes = batch_operation_search_attributes(&request.domain, &request.identity)
        .map_err(|error| {
        internal(format!(
            "failed to encode batch job search attributes: {error}"
        ))
    })?;

    let start = StartWorkflowExecutionRequest {
        domain: BATCHER_DOMAIN.to_owned(),
        workflow_id: batch_operation_workflow_id(&request.domain, &request.batch_id),
        workflow_type: Some(WorkflowType {
            name: V2_WORKFLOW_TYPE.to_owned(),
        }),
        task_list: Some(TaskList {
            name: TASK_LIST.to_owned(),
            ..TaskList::default()
        }),
        input,
        execution_start_to_close_timeout_seconds: Some(INFINITE_SECONDS),
        task_start_to_close_timeout_seconds: Some(DECISION_TIMEOUT_SECONDS),
        request_id: uuid::Uuid::new_v4().to_string(),
        memo: Some(memo),
        search_attributes: Some(search_attributes),
        retry_policy: Some(batch_operation_retry_policy()),
        ..StartWorkflowExecutionRequest::default()
    };
    match env
        .dispatch("StartWorkflowExecution", to_value(&start)?)
        .await
    {
        // Idempotent retry: an existing workflow with the same ID is success.
        Ok(_) | Err(CadenceError::WorkflowAlreadyStarted(_)) => {
            to_value(&StartBatchOperationResponse {
                batch_id: request.batch_id,
            })
        }
        Err(error) => Err(error),
    }
}

async fn describe(
    env: &dyn BatchEnv,
    request: Option<DescribeBatchOperationRequest>,
) -> Result<Value, CadenceError> {
    validate_describe_request(request.as_ref())?;
    let request = request.unwrap_or_default();
    env.check_domain(&request.domain)?;

    let describe = DescribeWorkflowExecutionRequest {
        domain: BATCHER_DOMAIN.to_owned(),
        execution: Some(WorkflowExecution {
            workflow_id: batch_operation_workflow_id(&request.domain, &request.batch_id),
            run_id: String::new(),
        }),
        query_consistency_level: None,
    };
    let response: DescribeWorkflowExecutionResponse = parse_response(
        env.dispatch("DescribeWorkflowExecution", to_value(&describe)?)
            .await?,
    )?;
    let info = response.workflow_execution_info.clone().unwrap_or_default();
    let reason = json_string_field(
        info.memo.as_ref().and_then(|memo| memo.fields.as_ref()),
        "Reason",
    );
    let started_by = json_string_field(
        info.search_attributes
            .as_ref()
            .and_then(|attrs| attrs.indexed_fields.as_ref()),
        "Operator",
    );
    let details = heartbeat_details(&response);
    to_value(&DescribeBatchOperationResponse {
        operation: None,
        query: String::new(),
        reason,
        state: state_from_close_status(info.close_status),
        progress: details.as_ref().map(|d| BatchOperationProgress {
            total_estimate: d.total_estimate,
            success_count: i64::from(d.success_count),
            error_count: i64::from(d.error_count),
        }),
        limits: details.as_ref().map(|d| BatchOperationLimits {
            rps: d.rps,
            concurrency: d.concurrency,
            page_size: 0,
        }),
        started_by,
        start_time: info.start_time,
        close_time: info.close_time,
    })
}

async fn list(
    env: &dyn BatchEnv,
    request: Option<ListBatchOperationsRequest>,
) -> Result<Value, CadenceError> {
    validate_list_request(request.as_ref())?;
    let request = request.unwrap_or_default();
    env.check_domain(&request.domain)?;

    let query = format!(
        "CustomDomain = '{}'{}",
        request.domain,
        state_query_clause(request.state)
    );
    let list = ListWorkflowExecutionsRequest {
        domain: BATCHER_DOMAIN.to_owned(),
        page_size: request.page_size,
        next_page_token: request.next_page_token.clone(),
        query,
    };
    let response: ListWorkflowExecutionsResponse = parse_response(
        env.dispatch("ListWorkflowExecutions", to_value(&list)?)
            .await?,
    )?;

    let prefix = format!("{WORKFLOW_ID_PREFIX}{}:", request.domain);
    let mut entries = Vec::with_capacity(response.executions.len());
    for info in &response.executions {
        let workflow_id = info
            .execution
            .as_ref()
            .map(|execution| execution.workflow_id.as_str())
            .unwrap_or_default();
        // Legacy CLI batches do not resolve in Describe/Stop/Update.
        let Some(batch_id) = workflow_id.strip_prefix(&prefix) else {
            continue;
        };
        // The continuation run has the same BatchID and a more current state.
        if info.close_status == Some(WorkflowExecutionCloseStatus::ContinuedAsNew) {
            continue;
        }
        entries.push(BatchOperationListEntry {
            batch_id: batch_id.to_owned(),
            state: state_from_close_status(info.close_status),
            started_by: json_string_field(
                info.search_attributes
                    .as_ref()
                    .and_then(|attrs| attrs.indexed_fields.as_ref()),
                "Operator",
            ),
            start_time: info.start_time,
            close_time: info.close_time,
        });
    }
    to_value(&ListBatchOperationsResponse {
        batch_operations: entries,
        next_page_token: response.next_page_token,
    })
}

async fn stop(
    env: &dyn BatchEnv,
    request: Option<StopBatchOperationRequest>,
) -> Result<Value, CadenceError> {
    validate_stop_request(request.as_ref())?;
    let request = request.unwrap_or_default();
    env.check_domain(&request.domain)?;

    let terminate = TerminateWorkflowExecutionRequest {
        domain: BATCHER_DOMAIN.to_owned(),
        workflow_execution: Some(WorkflowExecution {
            workflow_id: batch_operation_workflow_id(&request.domain, &request.batch_id),
            run_id: String::new(),
        }),
        reason: request.reason,
        identity: request.identity,
        ..TerminateWorkflowExecutionRequest::default()
    };
    match env
        .dispatch("TerminateWorkflowExecution", to_value(&terminate)?)
        .await
    {
        // Already closed: the desired state is reached.
        Ok(_) | Err(CadenceError::WorkflowAlreadyCompleted(_)) => {
            to_value(&StopBatchOperationResponse {})
        }
        Err(error) => Err(error),
    }
}

async fn update(
    env: &dyn BatchEnv,
    request: Option<UpdateBatchOperationRequest>,
) -> Result<Value, CadenceError> {
    validate_update_request(request.as_ref())?;
    let request = request.unwrap_or_default();
    env.check_domain(&request.domain)?;

    // Go `batcher.TuneSignal` has no JSON tags.
    let input = serde_json::to_vec(&serde_json::json!({
        "RPS": request.rps,
        "Concurrency": request.concurrency,
    }))
    .map_err(|error| internal(format!("failed to encode batch tune signal: {error}")))?;
    let signal = SignalWorkflowExecutionRequest {
        domain: BATCHER_DOMAIN.to_owned(),
        workflow_execution: Some(WorkflowExecution {
            workflow_id: batch_operation_workflow_id(&request.domain, &request.batch_id),
            run_id: String::new(),
        }),
        signal_name: TUNE_SIGNAL.to_owned(),
        input,
        identity: request.identity,
        ..SignalWorkflowExecutionRequest::default()
    };
    env.dispatch("SignalWorkflowExecution", to_value(&signal)?)
        .await?;
    to_value(&UpdateBatchOperationResponse {})
}

#[cfg(test)]
mod tests {
    use super::*;
    use cadence_api::errors::{
        WorkflowExecutionAlreadyCompletedError, WorkflowExecutionAlreadyStartedError,
    };
    use std::sync::Mutex;

    struct FakeEnv {
        calls: Mutex<Vec<(&'static str, Value)>>,
        replies: Mutex<Vec<Result<Value, CadenceError>>>,
        domain_error: bool,
    }

    impl FakeEnv {
        fn new(replies: Vec<Result<Value, CadenceError>>) -> Self {
            Self {
                calls: Mutex::new(Vec::new()),
                replies: Mutex::new(replies),
                domain_error: false,
            }
        }
    }

    impl BatchEnv for FakeEnv {
        fn check_domain(&self, domain: &str) -> Result<(), CadenceError> {
            if self.domain_error {
                return Err(CadenceError::EntityNotExists(
                    cadence_api::errors::EntityNotExistsError::new(format!(
                        "Domain {domain} does not exist."
                    )),
                ));
            }
            Ok(())
        }

        fn dispatch<'a>(&'a self, operation: &'static str, request: Value) -> WorkflowFuture<'a> {
            self.calls.lock().unwrap().push((operation, request));
            let reply = self.replies.lock().unwrap().remove(0);
            Box::pin(async move { reply })
        }
    }

    fn terminate_start() -> StartBatchOperationRequest {
        StartBatchOperationRequest {
            domain: "d".into(),
            batch_id: "b1".into(),
            query: "WorkflowType = 'x'".into(),
            operation: Some(BatchOperation {
                operation_type: Some(OPERATION_TYPE_TERMINATE),
                ..BatchOperation::default()
            }),
            reason: "why".into(),
            identity: "me".into(),
            limits: Some(BatchOperationLimits {
                rps: 7,
                concurrency: 3,
                page_size: 100,
            }),
        }
    }

    fn message(error: CadenceError) -> String {
        match error {
            CadenceError::BadRequest(e) => e.message,
            other => format!("{other:?}"),
        }
    }

    #[test]
    fn workflow_id_and_constants_match_go() {
        assert_eq!(
            batch_operation_workflow_id("dom", "b"),
            "cadence-sys-batch-operation:dom:b"
        );
        assert_eq!(INFINITE_SECONDS, 630_720_000);
        assert_eq!(BATCHER_DOMAIN, "cadence-batcher");
        let policy = batch_operation_retry_policy();
        assert_eq!(policy.initial_interval_in_seconds, 10);
        assert_eq!(policy.maximum_interval_in_seconds, 300);
        assert!((policy.backoff_coefficient - 1.7).abs() < 1e-9);
        assert_eq!(policy.expiration_interval_in_seconds, INFINITE_SECONDS);
        assert_eq!(
            policy.non_retriable_error_reasons,
            vec!["non-retriable-error"]
        );
    }

    #[test]
    fn memo_and_search_attributes_are_json_strings() {
        let memo = batch_operation_memo("a<b").unwrap();
        assert_eq!(memo.fields.unwrap()["Reason"], b"\"a\\u003cb\"".to_vec());
        let attrs = batch_operation_search_attributes("d", "op").unwrap();
        let fields = attrs.indexed_fields.unwrap();
        assert_eq!(fields["CustomDomain"], b"\"d\"".to_vec());
        assert_eq!(fields["Operator"], b"\"op\"".to_vec());
    }

    #[test]
    fn start_validation_order_matches_go() {
        assert_eq!(
            message(validate_start_request(None).unwrap_err()),
            "Request is nil."
        );
        let mut r = terminate_start();
        r.domain.clear();
        assert_eq!(
            message(validate_start_request(Some(&r)).unwrap_err()),
            "Domain not set on request."
        );
        let mut r = terminate_start();
        r.batch_id.clear();
        assert_eq!(
            message(validate_start_request(Some(&r)).unwrap_err()),
            "BatchID is not set on request."
        );
        let mut r = terminate_start();
        r.query.clear();
        assert_eq!(
            message(validate_start_request(Some(&r)).unwrap_err()),
            "WorkflowQuery is not set on request."
        );
        let mut r = terminate_start();
        r.operation = None;
        assert_eq!(
            message(validate_start_request(Some(&r)).unwrap_err()),
            "Operation is not set on request."
        );
        let mut r = terminate_start();
        r.operation = Some(BatchOperation::default());
        assert_eq!(
            message(validate_start_request(Some(&r)).unwrap_err()),
            "Operation.OperationType is not set or invalid on request."
        );
        let mut r = terminate_start();
        r.reason.clear();
        assert_eq!(
            message(validate_start_request(Some(&r)).unwrap_err()),
            "must provide required parameters: BatchType/Reason/DomainName/Query"
        );
        let mut r = terminate_start();
        r.operation = Some(BatchOperation {
            operation_type: Some(OPERATION_TYPE_SIGNAL),
            signal_batch_operation: Some(cadence_api::batch::SignalBatchOperation::default()),
            ..BatchOperation::default()
        });
        assert_eq!(
            message(validate_start_request(Some(&r)).unwrap_err()),
            "must provide signal name"
        );
        let mut r = terminate_start();
        r.operation = Some(BatchOperation {
            operation_type: Some(OPERATION_TYPE_REPLICATE),
            replicate_batch_operation: Some(cadence_api::batch::ReplicateBatchOperation {
                source_cluster: "a".into(),
                target_cluster: String::new(),
            }),
            ..BatchOperation::default()
        });
        assert_eq!(
            message(validate_start_request(Some(&r)).unwrap_err()),
            "must provide target cluster"
        );
        assert!(validate_start_request(Some(&terminate_start())).is_ok());
    }

    #[test]
    fn params_normalize_operation_and_limits_without_defaults() {
        let params = to_batch_params(&terminate_start());
        assert_eq!(params.batch_type, "terminate");
        assert_eq!(params.rps, 7);
        assert_eq!(params.concurrency, 3);
        assert_eq!(params.page_size, 100);
        // Defaults are applied by the workflow, not the Frontend.
        assert_eq!(params.attempts_on_retryable_error, 0);
        assert!(params.terminate_params.terminate_children.is_none());
    }

    #[test]
    fn describe_list_stop_update_validation() {
        assert_eq!(
            message(validate_describe_request(None).unwrap_err()),
            "Request is nil."
        );
        let d = DescribeBatchOperationRequest {
            domain: "d".into(),
            batch_id: String::new(),
        };
        assert_eq!(
            message(validate_describe_request(Some(&d)).unwrap_err()),
            "BatchID is not set on request."
        );
        let l = ListBatchOperationsRequest {
            domain: "d".into(),
            state: 9,
            ..Default::default()
        };
        assert_eq!(
            message(validate_list_request(Some(&l)).unwrap_err()),
            "State filter must be unset or a valid BatchOperationState."
        );
        let s = StopBatchOperationRequest {
            domain: "d".into(),
            ..Default::default()
        };
        assert_eq!(
            message(validate_stop_request(Some(&s)).unwrap_err()),
            "BatchID is not set on request."
        );
        let mut u = UpdateBatchOperationRequest {
            domain: "d".into(),
            batch_id: "b".into(),
            rps: -1,
            ..Default::default()
        };
        assert_eq!(
            message(validate_update_request(Some(&u)).unwrap_err()),
            "RPS must not be negative."
        );
        u.rps = 0;
        u.concurrency = -2;
        assert_eq!(
            message(validate_update_request(Some(&u)).unwrap_err()),
            "Concurrency must not be negative."
        );
        u.concurrency = 0;
        assert_eq!(
            message(validate_update_request(Some(&u)).unwrap_err()),
            "At least one of RPS or Concurrency must be set to update a batch operation."
        );
        u.rps = 5;
        assert!(validate_update_request(Some(&u)).is_ok());
    }

    #[test]
    fn state_mapping_and_query_clauses_match_go() {
        use WorkflowExecutionCloseStatus as C;
        assert_eq!(state_from_close_status(None), STATE_RUNNING);
        assert_eq!(state_from_close_status(Some(C::Completed)), STATE_COMPLETED);
        assert_eq!(
            state_from_close_status(Some(C::ContinuedAsNew)),
            STATE_COMPLETED
        );
        assert_eq!(state_from_close_status(Some(C::Failed)), STATE_FAILED);
        assert_eq!(state_from_close_status(Some(C::TimedOut)), STATE_FAILED);
        assert_eq!(state_from_close_status(Some(C::Canceled)), STATE_STOPPED);
        assert_eq!(state_from_close_status(Some(C::Terminated)), STATE_STOPPED);
        assert_eq!(state_query_clause(STATE_INVALID), "");
        assert_eq!(
            state_query_clause(STATE_RUNNING),
            " and CloseTime = missing"
        );
        assert_eq!(state_query_clause(STATE_COMPLETED), " and CloseStatus = 0");
        assert_eq!(
            state_query_clause(STATE_FAILED),
            " and (CloseStatus = 1 or CloseStatus = 5)"
        );
        assert_eq!(
            state_query_clause(STATE_STOPPED),
            " and (CloseStatus = 2 or CloseStatus = 3)"
        );
    }

    #[tokio::test]
    async fn start_builds_batcher_workflow_request_and_is_idempotent() {
        let env = FakeEnv::new(vec![Ok(serde_json::json!({"runId": "r"}))]);
        let reply = run(
            &env,
            "StartBatchOperation",
            to_value(&terminate_start()).unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(reply, serde_json::json!({"batchID": "b1"}));
        {
            let calls = env.calls.lock().unwrap();
            assert_eq!(calls[0].0, "StartWorkflowExecution");
            let sent: StartWorkflowExecutionRequest =
                serde_json::from_value(calls[0].1.clone()).unwrap();
            assert_eq!(sent.domain, "cadence-batcher");
            assert_eq!(sent.workflow_id, "cadence-sys-batch-operation:d:b1");
            assert_eq!(
                sent.workflow_type.unwrap().name,
                "cadence-sys-batch-workflow-v2"
            );
            assert_eq!(sent.task_list.unwrap().name, "cadence-sys-batcher-tasklist");
            assert_eq!(
                sent.execution_start_to_close_timeout_seconds,
                Some(INFINITE_SECONDS)
            );
            assert_eq!(sent.task_start_to_close_timeout_seconds, Some(10));
            assert!(!sent.request_id.is_empty());
            assert!(sent.workflow_id_reuse_policy.is_none());
            let input: Value = serde_json::from_slice(&sent.input).unwrap();
            assert_eq!(input["BatchType"], "terminate");
            assert_eq!(input["DomainName"], "d");
            assert_eq!(input["RPS"], 7);
        }

        let env = FakeEnv::new(vec![Err(CadenceError::WorkflowAlreadyStarted(
            WorkflowExecutionAlreadyStartedError::default(),
        ))]);
        let reply = run(
            &env,
            "StartBatchOperation",
            to_value(&terminate_start()).unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(reply, serde_json::json!({"batchID": "b1"}));
    }

    #[tokio::test]
    async fn start_checks_domain_after_validation_and_before_dispatch() {
        let mut env = FakeEnv::new(vec![]);
        env.domain_error = true;
        let error = run(
            &env,
            "StartBatchOperation",
            to_value(&terminate_start()).unwrap(),
        )
        .await
        .unwrap_err();
        assert!(matches!(error, CadenceError::EntityNotExists(_)));
        assert!(env.calls.lock().unwrap().is_empty());
        // Validation precedes the domain lookup.
        let error = run(&env, "StartBatchOperation", Value::Null)
            .await
            .unwrap_err();
        assert_eq!(message(error), "Request is nil.");
    }

    #[tokio::test]
    async fn describe_maps_info_and_heartbeat_details() {
        let hbd = serde_json::to_vec(&HeartBeatDetails {
            total_estimate: 10,
            success_count: 4,
            error_count: 1,
            rps: 50,
            concurrency: 5,
            ..HeartBeatDetails::default()
        })
        .unwrap();
        let response = DescribeWorkflowExecutionResponse {
            workflow_execution_info: Some(cadence_api::service_types::WorkflowExecutionInfo {
                memo: Some(batch_operation_memo("because").unwrap()),
                search_attributes: Some(batch_operation_search_attributes("d", "alice").unwrap()),
                start_time: Some(5),
                ..Default::default()
            }),
            pending_activities: vec![cadence_api::tasks::PendingActivityInfo {
                heartbeat_details: hbd,
                ..Default::default()
            }],
            ..Default::default()
        };
        let env = FakeEnv::new(vec![Ok(serde_json::to_value(&response).unwrap())]);
        let reply = run(
            &env,
            "DescribeBatchOperation",
            serde_json::json!({"domain": "d", "batchID": "b1"}),
        )
        .await
        .unwrap();
        let reply: DescribeBatchOperationResponse = serde_json::from_value(reply).unwrap();
        assert_eq!(reply.reason, "because");
        assert_eq!(reply.started_by, "alice");
        assert_eq!(reply.state, STATE_RUNNING);
        assert_eq!(reply.start_time, Some(5));
        assert_eq!(reply.close_time, None);
        assert_eq!(
            reply.progress,
            Some(BatchOperationProgress {
                total_estimate: 10,
                success_count: 4,
                error_count: 1
            })
        );
        assert_eq!(
            reply.limits,
            Some(BatchOperationLimits {
                rps: 50,
                concurrency: 5,
                page_size: 0
            })
        );
        let calls = env.calls.lock().unwrap();
        assert_eq!(calls[0].0, "DescribeWorkflowExecution");
        assert_eq!(calls[0].1["domain"], "cadence-batcher");
        assert_eq!(
            calls[0].1["execution"]["workflowId"],
            "cadence-sys-batch-operation:d:b1"
        );
    }

    #[tokio::test]
    async fn describe_without_pending_activity_has_no_progress() {
        let env = FakeEnv::new(vec![Ok(serde_json::json!({
            "workflowExecutionInfo": {"closeStatus": 3, "closeTime": 9}
        }))]);
        let reply = run(
            &env,
            "DescribeBatchOperation",
            serde_json::json!({"domain": "d", "batchID": "b1"}),
        )
        .await
        .unwrap();
        let reply: DescribeBatchOperationResponse = serde_json::from_value(reply).unwrap();
        assert_eq!(reply.state, STATE_STOPPED);
        assert_eq!(reply.close_time, Some(9));
        assert!(reply.progress.is_none());
        assert!(reply.limits.is_none());
    }

    #[tokio::test]
    async fn list_filters_foreign_and_continued_entries() {
        let attrs =
            serde_json::to_value(batch_operation_search_attributes("d", "bob").unwrap()).unwrap();
        let env = FakeEnv::new(vec![Ok(serde_json::json!({
            "executions": [
                {"execution": {"workflowId": "cadence-sys-batch-operation:d:one"},
                 "searchAttributes": attrs, "startTime": 1},
                {"execution": {"workflowId": "legacy-cli-batch"}},
                {"execution": {"workflowId": "cadence-sys-batch-operation:other:two"}},
                {"execution": {"workflowId": "cadence-sys-batch-operation:d:three"},
                 "closeStatus": 4},
                {"execution": {"workflowId": "cadence-sys-batch-operation:d:four"},
                 "closeStatus": 0, "closeTime": 3}
            ],
            "nextPageToken": "AQID"
        }))]);
        let reply = run(
            &env,
            "ListBatchOperations",
            serde_json::json!({"domain": "d", "state": 2, "pageSize": 20}),
        )
        .await
        .unwrap();
        let reply: ListBatchOperationsResponse = serde_json::from_value(reply).unwrap();
        assert_eq!(reply.next_page_token, vec![1, 2, 3]);
        assert_eq!(reply.batch_operations.len(), 2);
        assert_eq!(reply.batch_operations[0].batch_id, "one");
        assert_eq!(reply.batch_operations[0].state, STATE_RUNNING);
        assert_eq!(reply.batch_operations[0].started_by, "bob");
        assert_eq!(reply.batch_operations[1].batch_id, "four");
        assert_eq!(reply.batch_operations[1].state, STATE_COMPLETED);
        let calls = env.calls.lock().unwrap();
        assert_eq!(calls[0].0, "ListWorkflowExecutions");
        assert_eq!(calls[0].1["domain"], "cadence-batcher");
        assert_eq!(calls[0].1["pageSize"], 20);
        assert_eq!(
            calls[0].1["query"],
            "CustomDomain = 'd' and CloseStatus = 0"
        );
    }

    #[tokio::test]
    async fn stop_terminates_and_treats_closed_batch_as_success() {
        let env = FakeEnv::new(vec![Ok(serde_json::json!({}))]);
        let reply = run(
            &env,
            "StopBatchOperation",
            serde_json::json!({"domain": "d", "batchID": "b1", "reason": "r", "identity": "i"}),
        )
        .await
        .unwrap();
        assert_eq!(reply, serde_json::json!({}));
        {
            let calls = env.calls.lock().unwrap();
            assert_eq!(calls[0].0, "TerminateWorkflowExecution");
            assert_eq!(calls[0].1["domain"], "cadence-batcher");
            assert_eq!(calls[0].1["reason"], "r");
            assert_eq!(calls[0].1["identity"], "i");
            assert_eq!(
                calls[0].1["workflowExecution"]["workflowId"],
                "cadence-sys-batch-operation:d:b1"
            );
        }
        let env = FakeEnv::new(vec![Err(CadenceError::WorkflowAlreadyCompleted(
            WorkflowExecutionAlreadyCompletedError::new("done"),
        ))]);
        let reply = run(
            &env,
            "StopBatchOperation",
            serde_json::json!({"domain": "d", "batchID": "b1"}),
        )
        .await
        .unwrap();
        assert_eq!(reply, serde_json::json!({}));
        let env = FakeEnv::new(vec![Err(CadenceError::EntityNotExists(
            cadence_api::errors::EntityNotExistsError::new("missing"),
        ))]);
        let error = run(
            &env,
            "StopBatchOperation",
            serde_json::json!({"domain": "d", "batchID": "b1"}),
        )
        .await
        .unwrap_err();
        assert!(matches!(error, CadenceError::EntityNotExists(_)));
    }

    #[tokio::test]
    async fn update_sends_go_tune_signal() {
        let env = FakeEnv::new(vec![Ok(serde_json::json!({}))]);
        let reply = run(
            &env,
            "UpdateBatchOperation",
            serde_json::json!({"domain": "d", "batchID": "b1", "rps": 9, "identity": "i"}),
        )
        .await
        .unwrap();
        assert_eq!(reply, serde_json::json!({}));
        let calls = env.calls.lock().unwrap();
        assert_eq!(calls[0].0, "SignalWorkflowExecution");
        let sent: SignalWorkflowExecutionRequest =
            serde_json::from_value(calls[0].1.clone()).unwrap();
        assert_eq!(sent.domain, "cadence-batcher");
        assert_eq!(sent.signal_name, "cadence-sys-batch-tune-signal");
        assert_eq!(sent.identity, "i");
        let tune: Value = serde_json::from_slice(&sent.input).unwrap();
        assert_eq!(tune, serde_json::json!({"RPS": 9, "Concurrency": 0}));
    }
}
