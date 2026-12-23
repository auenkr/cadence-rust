//! Workflow API dispatch boundary and operation catalogue.
//!
//! Go's WorkflowHandler owns request validation, wrapper invocation and calls
//! into History, Matching, visibility and domain services. The `WorkflowBackend`
//! seam represents those outbound calls; its production implementation is
//! supplied by the frontend client/persistence integration.

#![allow(clippy::result_large_err)]

use cadence_api::errors::{BadRequestError, CadenceError};
use cadence_api::{service_types, tasks};
use cadence_common::dynamic_rate_limiter::{DynamicRateLimiter, RpsFn};
use serde_json::Value;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::Arc;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum WorkflowOperation {
    Health,
    DiagnoseWorkflowExecution,
    PollForActivityTask,
    PollForDecisionTask,
    RecordActivityTaskHeartbeat,
    RecordActivityTaskHeartbeatByID,
    RespondActivityTaskCompleted,
    RespondActivityTaskCompletedByID,
    RespondActivityTaskFailed,
    RespondActivityTaskFailedByID,
    RespondActivityTaskCanceled,
    RespondActivityTaskCanceledByID,
    RespondDecisionTaskCompleted,
    RespondDecisionTaskFailed,
    RespondQueryTaskCompleted,
    StartWorkflowExecution,
    StartWorkflowExecutionAsync,
    GetWorkflowExecutionHistory,
    SignalWorkflowExecution,
    SignalWithStartWorkflowExecution,
    SignalWithStartWorkflowExecutionAsync,
    TerminateWorkflowExecution,
    ResetWorkflowExecution,
    RequestCancelWorkflowExecution,
    RestartWorkflowExecution,
    ExportWorkflowExecution,
    StartBatchOperation,
    DescribeBatchOperation,
    ListBatchOperations,
    StopBatchOperation,
    UpdateBatchOperation,
    GetSearchAttributes,
    QueryWorkflow,
    DescribeWorkflowExecution,
    CountWorkflowExecutions,
    ScanWorkflowExecutions,
    ListOpenWorkflowExecutions,
    ListClosedWorkflowExecutions,
    ListArchivedWorkflowExecutions,
    ListWorkflowExecutions,
    DescribeTaskList,
    ListTaskListPartitions,
    GetTaskListsByDomain,
    ResetStickyTaskList,
    RefreshWorkflowTasks,
    GetClusterInfo,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum HealthStatus {
    Ok = 1,
    WarmingUp = 2,
    ShuttingDown = 3,
}

impl HealthStatus {
    const fn message(self) -> &'static str {
        match self {
            Self::Ok => "OK",
            Self::WarmingUp => "WarmingUp",
            Self::ShuttingDown => "ShuttingDown",
        }
    }

    fn from_byte(value: u8) -> Self {
        match value {
            1 => Self::Ok,
            3 => Self::ShuttingDown,
            _ => Self::WarmingUp,
        }
    }
}

impl WorkflowOperation {
    pub const ALL: &'static [Self] = &[
        Self::Health,
        Self::DiagnoseWorkflowExecution,
        Self::PollForActivityTask,
        Self::PollForDecisionTask,
        Self::RecordActivityTaskHeartbeat,
        Self::RecordActivityTaskHeartbeatByID,
        Self::RespondActivityTaskCompleted,
        Self::RespondActivityTaskCompletedByID,
        Self::RespondActivityTaskFailed,
        Self::RespondActivityTaskFailedByID,
        Self::RespondActivityTaskCanceled,
        Self::RespondActivityTaskCanceledByID,
        Self::RespondDecisionTaskCompleted,
        Self::RespondDecisionTaskFailed,
        Self::RespondQueryTaskCompleted,
        Self::StartWorkflowExecution,
        Self::StartWorkflowExecutionAsync,
        Self::GetWorkflowExecutionHistory,
        Self::SignalWorkflowExecution,
        Self::SignalWithStartWorkflowExecution,
        Self::SignalWithStartWorkflowExecutionAsync,
        Self::TerminateWorkflowExecution,
        Self::ResetWorkflowExecution,
        Self::RequestCancelWorkflowExecution,
        Self::RestartWorkflowExecution,
        Self::ExportWorkflowExecution,
        Self::StartBatchOperation,
        Self::DescribeBatchOperation,
        Self::ListBatchOperations,
        Self::StopBatchOperation,
        Self::UpdateBatchOperation,
        Self::GetSearchAttributes,
        Self::QueryWorkflow,
        Self::DescribeWorkflowExecution,
        Self::CountWorkflowExecutions,
        Self::ScanWorkflowExecutions,
        Self::ListOpenWorkflowExecutions,
        Self::ListClosedWorkflowExecutions,
        Self::ListArchivedWorkflowExecutions,
        Self::ListWorkflowExecutions,
        Self::DescribeTaskList,
        Self::ListTaskListPartitions,
        Self::GetTaskListsByDomain,
        Self::ResetStickyTaskList,
        Self::RefreshWorkflowTasks,
        Self::GetClusterInfo,
    ];

    pub const fn name(self) -> &'static str {
        match self {
            Self::Health => "Health",
            Self::DiagnoseWorkflowExecution => "DiagnoseWorkflowExecution",
            Self::PollForActivityTask => "PollForActivityTask",
            Self::PollForDecisionTask => "PollForDecisionTask",
            Self::RecordActivityTaskHeartbeat => "RecordActivityTaskHeartbeat",
            Self::RecordActivityTaskHeartbeatByID => "RecordActivityTaskHeartbeatByID",
            Self::RespondActivityTaskCompleted => "RespondActivityTaskCompleted",
            Self::RespondActivityTaskCompletedByID => "RespondActivityTaskCompletedByID",
            Self::RespondActivityTaskFailed => "RespondActivityTaskFailed",
            Self::RespondActivityTaskFailedByID => "RespondActivityTaskFailedByID",
            Self::RespondActivityTaskCanceled => "RespondActivityTaskCanceled",
            Self::RespondActivityTaskCanceledByID => "RespondActivityTaskCanceledByID",
            Self::RespondDecisionTaskCompleted => "RespondDecisionTaskCompleted",
            Self::RespondDecisionTaskFailed => "RespondDecisionTaskFailed",
            Self::RespondQueryTaskCompleted => "RespondQueryTaskCompleted",
            Self::StartWorkflowExecution => "StartWorkflowExecution",
            Self::StartWorkflowExecutionAsync => "StartWorkflowExecutionAsync",
            Self::GetWorkflowExecutionHistory => "GetWorkflowExecutionHistory",
            Self::SignalWorkflowExecution => "SignalWorkflowExecution",
            Self::SignalWithStartWorkflowExecution => "SignalWithStartWorkflowExecution",
            Self::SignalWithStartWorkflowExecutionAsync => "SignalWithStartWorkflowExecutionAsync",
            Self::TerminateWorkflowExecution => "TerminateWorkflowExecution",
            Self::ResetWorkflowExecution => "ResetWorkflowExecution",
            Self::RequestCancelWorkflowExecution => "RequestCancelWorkflowExecution",
            Self::RestartWorkflowExecution => "RestartWorkflowExecution",
            Self::ExportWorkflowExecution => "ExportWorkflowExecution",
            Self::StartBatchOperation => "StartBatchOperation",
            Self::DescribeBatchOperation => "DescribeBatchOperation",
            Self::ListBatchOperations => "ListBatchOperations",
            Self::StopBatchOperation => "StopBatchOperation",
            Self::UpdateBatchOperation => "UpdateBatchOperation",
            Self::GetSearchAttributes => "GetSearchAttributes",
            Self::QueryWorkflow => "QueryWorkflow",
            Self::DescribeWorkflowExecution => "DescribeWorkflowExecution",
            Self::CountWorkflowExecutions => "CountWorkflowExecutions",
            Self::ScanWorkflowExecutions => "ScanWorkflowExecutions",
            Self::ListOpenWorkflowExecutions => "ListOpenWorkflowExecutions",
            Self::ListClosedWorkflowExecutions => "ListClosedWorkflowExecutions",
            Self::ListArchivedWorkflowExecutions => "ListArchivedWorkflowExecutions",
            Self::ListWorkflowExecutions => "ListWorkflowExecutions",
            Self::DescribeTaskList => "DescribeTaskList",
            Self::ListTaskListPartitions => "ListTaskListPartitions",
            Self::GetTaskListsByDomain => "GetTaskListsByDomain",
            Self::ResetStickyTaskList => "ResetStickyTaskList",
            Self::RefreshWorkflowTasks => "RefreshWorkflowTasks",
            Self::GetClusterInfo => "GetClusterInfo",
        }
    }

    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL
            .iter()
            .copied()
            .find(|operation| operation.name() == name)
    }
}

/// The client layer must implement Go's existing service boundaries, including
/// mapping History/Matching errors without changing their Cadence error types.
pub trait WorkflowBackend: Send + Sync {
    fn invoke<'a>(
        &'a self,
        operation: WorkflowOperation,
        request: Value,
    ) -> Pin<Box<dyn Future<Output = Result<Value, CadenceError>> + Send + 'a>>;

    /// Forward a call to a selected Frontend cluster. Backends that do not
    /// support cross-cluster calls retain local behavior; production clients
    /// should attach Go's autoforwarding cluster header here.
    fn invoke_on_cluster<'a>(
        &'a self,
        operation: WorkflowOperation,
        request: Value,
        _target_cluster: Option<String>,
    ) -> Pin<Box<dyn Future<Output = Result<Value, CadenceError>> + Send + 'a>> {
        self.invoke(operation, request)
    }

    /// Forward the unmodified public request to a remote Frontend cluster.
    /// Returns `None` when `target_cluster` is local (or unsupported), so the
    /// caller continues with the internal History/Matching request shape.
    fn invoke_remote_public<'a>(
        &'a self,
        _operation: WorkflowOperation,
        _request: &Value,
        _target_cluster: Option<&str>,
    ) -> Option<WorkflowFuture<'a>> {
        None
    }
}

/// Synchronous name-to-UUID lookup supplied by Frontend's domain cache. Go's
/// cache is local and synchronous from the handler's point of view; keeping
/// this seam separate lets the RPC and persistence adapters share it.
pub trait WorkflowDomainLookup: Send + Sync {
    fn domain_id(&self, domain: &str) -> Result<String, CadenceError>;

    /// Resolve the name used by Go's domain-filtered dynamic configuration
    /// from an activity task token's domain UUID. Lightweight test adapters
    /// may omit reverse lookup; production persistence adapters provide it.
    fn domain_name(&self, _domain_id: &str) -> Result<Option<String>, CadenceError> {
        Ok(None)
    }
}

/// Domain lookup adapter for the persistence boundary installed by the
/// Frontend runtime. This keeps public handlers on the shared domain manager
/// cache while preserving its typed EntityNotExists error.
pub struct PersistenceWorkflowDomainLookup {
    manager: Arc<dyn cadence_persistence::FrontendDomainManager>,
}

impl PersistenceWorkflowDomainLookup {
    pub fn new(manager: Arc<dyn cadence_persistence::FrontendDomainManager>) -> Self {
        Self { manager }
    }
}

impl WorkflowDomainLookup for PersistenceWorkflowDomainLookup {
    fn domain_id(&self, domain: &str) -> Result<String, CadenceError> {
        self.manager.domain_id(domain).map_err(Into::into)
    }

    fn domain_name(&self, domain_id: &str) -> Result<Option<String>, CadenceError> {
        let described =
            self.manager
                .describe(&cadence_api::service_types::DescribeDomainRequest {
                    uuid: Some(domain_id.to_owned()),
                    ..Default::default()
                })?;
        Ok(described.domain_info.map(|info| info.name))
    }
}

/// Bridges the BatchAPI handler to this `Handler`'s domain cache and inner
/// (unwrapped) workflow dispatch, like Go's `wh.GetDomainCache()` / `wh.Xxx`.
struct BatchHandlerEnv<'h, B> {
    handler: &'h Handler<B>,
    caller: &'h CallerMetadata,
}

impl<B: WorkflowBackend> crate::handler_batch::BatchEnv for BatchHandlerEnv<'_, B> {
    fn check_domain(&self, domain: &str) -> Result<(), CadenceError> {
        if let Some(domains) = &self.handler.domain_lookup {
            domains.domain_id(domain)?;
        }
        Ok(())
    }

    fn dispatch<'a>(&'a self, operation: &'static str, request: Value) -> WorkflowFuture<'a> {
        Box::pin(async move {
            self.handler
                .dispatch_inner_with_metadata(operation, request, self.caller)
                .await
        })
    }
}

pub type WorkflowFuture<'a> =
    Pin<Box<dyn Future<Output = Result<Value, CadenceError>> + Send + 'a>>;

/// Go archival visibility provider. The adapter owns archival enablement,
/// domain URI selection, archiver lookup and the backend Query call; the
/// handler supplies the exact persisted request dimensions.
pub trait ArchivedVisibilityReader: Send + Sync {
    fn list_archived<'a>(&'a self, request: Value) -> WorkflowFuture<'a>;
}

/// History archival adapter. `None` means the request should continue through
/// the live History path; `Some` is the archive response. The adapter owns the
/// archival-read gate and history-retention query used by Go's `historyArchived`.
pub trait ArchivedHistoryReader: Send + Sync {
    fn get_if_archived<'a>(
        &'a self,
        domain_id: String,
        request: Value,
    ) -> Pin<Box<dyn Future<Output = Result<Option<Value>, CadenceError>> + Send + 'a>>;
}

pub type WorkflowNext<'a> = Box<dyn FnMut(Option<String>) -> WorkflowFuture<'a> + Send + 'a>;

/// Outer cluster-redirection decorator. It can invoke `next` on the selected
/// cluster and retry once on the active cluster after DomainNotActive, while
/// keeping each attempt inside metering/rate/version handling.
pub trait RequestRedirector: Send + Sync {
    fn invoke<'a>(
        &'a self,
        operation: WorkflowOperation,
        request: &'a Value,
        next: WorkflowNext<'a>,
    ) -> WorkflowFuture<'a>;

    /// Like `invoke`, with the caller's inbound headers (lower-cased names) so
    /// the redirector can read Go's `cadence-client-feature-flags`
    /// autoforwarding flag (strong consistency).
    fn invoke_with_headers<'a>(
        &'a self,
        operation: WorkflowOperation,
        request: &'a Value,
        headers: &'a std::collections::HashMap<String, String>,
        next: WorkflowNext<'a>,
    ) -> WorkflowFuture<'a> {
        let _ = headers;
        self.invoke(operation, request, next)
    }
}

/// Temporary compatibility constructor retained for the independent domain,
/// schedule and admin skeletons. Workflow API operations use `WorkflowBackend`
/// and do not call this stub path.
pub fn unimplemented_operation(operation: &str) -> cadence_api::errors::InternalServiceError {
    cadence_api::errors::InternalServiceError::new(format!(
        "Frontend operation {operation} is not implemented"
    ))
}

pub struct Handler<B> {
    backend: B,
    validator: crate::request_validator::RequestValidator,
    history_max_page_size: i32,
    throttled_log: Option<DynamicRateLimiter>,
    history_page_size_policy: Option<Arc<dyn HistoryPageSizePolicy>>,
    raw_history_policy: Option<Arc<dyn RawHistoryPolicy>>,
    metrics: Arc<dyn crate::wrappers::metered::Metrics + Send + Sync>,
    access_control: Option<Arc<dyn RequestAuthorization>>,
    redirector: Option<Arc<dyn RequestRedirector>>,
    version_check: Option<VersionCheck>,
    rate_limit: Option<Arc<dyn RequestRateLimit>>,
    visibility_query_validator: Option<Arc<dyn VisibilityQueryValidator>>,
    visibility_filter_policy: Option<Arc<dyn VisibilityFilterPolicy>>,
    decision_result_limit_policy: Option<Arc<dyn DecisionResultLimitPolicy>>,
    signal_name_metrics_policy: Option<Arc<dyn SignalNameMetricsPolicy>>,
    workflow_query_policy: Option<Arc<dyn WorkflowQueryPolicy>>,
    isolation_group_state: Option<Arc<dyn IsolationGroupState>>,
    poll_isolation_waiter: Option<Arc<dyn PollIsolationGroupWaiter>>,
    poll_admission: Option<Arc<dyn PollAdmissionPolicy>>,
    async_publisher: Option<Arc<dyn AsyncWorkflowPublisher>>,
    outstanding_poll_canceller: Option<Arc<dyn OutstandingPollCanceller>>,
    blob_size_policy: Option<Arc<dyn WorkflowBlobSizePolicy>>,
    domain_lookup: Option<Arc<dyn WorkflowDomainLookup>>,
    archived_visibility_reader: Option<Arc<dyn ArchivedVisibilityReader>>,
    archived_history_reader: Option<Arc<dyn ArchivedHistoryReader>>,
    search_attributes: Option<Arc<dyn SearchAttributeProvider>>,
    shutting_down: Arc<AtomicBool>,
    health_status: Arc<AtomicU8>,
}

/// Caller metadata carried by the transport into the same wrapper layers that
/// Go reads from its request context. The plain `dispatch` entry point uses
/// empty metadata for internal callers; transports should call
/// `dispatch_with_metadata` with the received identity and version headers.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct CallerMetadata {
    pub actor: String,
    pub client_impl: String,
    pub feature_version: String,
    /// Isolation group carried by Cadence's request context.
    pub isolation_group: String,
    /// Partition config of Cadence's request context (Go
    /// `isolationgroup.ConfigFromContext`), sent to History on start.
    pub partition_config: Option<HashMap<String, String>>,
    /// Inbound request deadline. Go rejects long polls without one and polls
    /// whose remaining budget is shorter than two seconds.
    pub deadline: Option<std::time::Instant>,
    /// Original transport headers copied into Go's async queue message.
    pub original_headers: HashMap<String, String>,
    /// Go `InboundMetricsMiddleware` tags: RPC caller name and transport.
    pub transport_caller: String,
    pub transport: String,
}

impl CallerMetadata {
    pub(crate) fn from_sdk_headers(headers: &HashMap<String, String>) -> Self {
        Self {
            client_impl: headers
                .get("cadence-client-name")
                .cloned()
                .unwrap_or_default(),
            feature_version: headers
                .get("cadence-client-feature-version")
                .cloned()
                .unwrap_or_default(),
            ..Self::default()
        }
    }
}

/// Go `metrics.CallerTag` / `metrics.TransportTag` added by the inbound
/// metrics middleware to every request scope.
pub(crate) fn transport_tags(caller: &CallerMetadata) -> Vec<crate::wrappers::metered::MetricTag> {
    let mut tags = Vec::new();
    if !caller.transport_caller.is_empty() {
        tags.push(crate::wrappers::metered::MetricTag {
            key: "caller",
            value: caller.transport_caller.clone(),
        });
    }
    if !caller.transport.is_empty() {
        tags.push(crate::wrappers::metered::MetricTag {
            key: "transport",
            value: caller.transport.clone(),
        });
    }
    tags
}

/// Go checks task-list isolation health for selected workflow operations.
/// The implementation owns both the dynamic enable flag and the state lookup.
pub trait IsolationGroupState: Send + Sync {
    fn is_drained(&self, domain: &str, isolation_group: &str) -> Result<bool, String>;
}

/// Poll-specific bad-binary preflight performed by Go before its isolation
/// group wait and before entering Matching. Bad deployments return Go's
/// `BadRequestError` instead of an empty poll result.
pub trait PollAdmissionPolicy: Send + Sync {
    fn admit<'a>(
        &'a self,
        domain: &'a str,
        isolation_group: &'a str,
        binary_checksum: &'a str,
        decision_poll: bool,
    ) -> Pin<Box<dyn Future<Output = Result<(), CadenceError>> + Send + 'a>>;
}

/// Wait for a drained poll isolation group to become healthy, as Go's
/// `waitUntilIsolationGroupHealthy` does. The deadline leaves Go's five
/// percent tailroom for the subsequent Matching long poll. `false` means the
/// child wait deadline elapsed and the public response must be empty.
pub trait PollIsolationGroupWaiter: Send + Sync {
    fn wait_until_healthy<'a>(
        &'a self,
        domain: &'a str,
        isolation_group: &'a str,
        deadline: Option<std::time::Instant>,
    ) -> Pin<Box<dyn Future<Output = Result<bool, CadenceError>> + Send + 'a>>;
}

/// Runtime queue integration for the two Go asynchronous workflow methods.
/// It selects the producer by domain and publishes the already encoded
/// ThriftRW envelope and original request headers.
pub trait AsyncWorkflowPublisher: Send + Sync {
    fn publish<'a>(
        &'a self,
        message: crate::handler_workflow_async::AsyncWorkflowMessage,
    ) -> WorkflowFuture<'a>;
}

/// Matching's explicit zombie-poller cancellation after a Frontend long-poll
/// is dropped. RPC cancellation alone does not notify the Matching service.
pub trait OutstandingPollCanceller: Send + Sync {
    fn cancel_poll<'a>(
        &'a self,
        request: Value,
        target_cluster: Option<String>,
    ) -> WorkflowFuture<'a>;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BlobSizeOutcome {
    WithinWarningLimit,
    Warning,
    Exceeded,
}

/// Go `CheckEventBlobSizeLimit` measurement. The observer records the timer,
/// exponential histogram, structured warning/error tags and exceed counter.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WorkflowBlobSizeMeasurement {
    pub operation: &'static str,
    pub domain: String,
    pub domain_id: String,
    pub workflow_id: String,
    pub run_id: String,
    pub actual_size: usize,
    pub warning_limit: usize,
    pub error_limit: usize,
    pub configured_warning_above_error: bool,
    pub outcome: BlobSizeOutcome,
}

/// Live per-domain event-blob limits and metrics/logging observer.
pub trait WorkflowBlobSizePolicy: Send + Sync {
    fn error_limit(&self, domain: &str) -> usize;

    fn warning_limit(&self, domain: &str) -> usize {
        self.error_limit(domain)
    }

    fn observe(&self, _measurement: WorkflowBlobSizeMeasurement) {}
}

#[derive(serde::Serialize)]
struct DiagnosticsStarterWorkflowInput<'a> {
    #[serde(rename = "Domain")]
    domain: &'a str,
    #[serde(rename = "Identity")]
    identity: &'a str,
    #[serde(rename = "WorkflowID")]
    workflow_id: &'a str,
    #[serde(rename = "RunID")]
    run_id: &'a str,
}

pub trait RequestAuthorization: Send + Sync {
    fn authorize(&self, operation: &str, request: &Value, actor: &str) -> Result<(), CadenceError>;

    /// Header-aware entry point (token authorizers read
    /// `cadence-authorization`). Defaults to the header-less form.
    fn authorize_with_headers(
        &self,
        operation: &str,
        request: &Value,
        actor: &str,
        _headers: &HashMap<String, String>,
    ) -> Result<(), CadenceError> {
        self.authorize(operation, request, actor)
    }
}

pub type RateLimitFuture<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), CadenceError>> + Send + 'a>>;

pub trait RequestRateLimit: Send + Sync {
    fn allow(&self, operation: &str, request: &Value) -> Result<(), CadenceError>;
    /// Like `allow`, with the inbound transport headers (lower-cased) so the
    /// caller-type bypass can read `cadence-caller-type`, and the caller's
    /// deadline so worker-poll waits are bounded by it (Go `waitForPolicy`).
    fn allow_with_headers<'a>(
        &'a self,
        operation: &'a str,
        request: &'a Value,
        _headers: &'a HashMap<String, String>,
        _deadline: Option<std::time::Instant>,
    ) -> RateLimitFuture<'a> {
        Box::pin(async move { self.allow(operation, request) })
    }
}

/// Go's visibility query validator is independent of request validation: it
/// needs the configured visibility dialect and registered search attributes.
pub trait VisibilityQueryValidator: Send + Sync {
    fn validate_query(&self, query: &str) -> Result<String, CadenceError>;
}

/// Go `frontend.emitSignalNameMetricsTag` (metered `withSignalName`).
pub trait SignalNameMetricsPolicy: Send + Sync {
    fn emit_signal_name_tag(&self, domain: &str) -> bool;
}

/// Go `frontend.decisionResultCountLimit` (`common.CheckDecisionResultLimit`):
/// a limit > 0 rejects RespondDecisionTaskCompleted with more decisions.
pub trait DecisionResultLimitPolicy: Send + Sync {
    fn decision_result_count_limit(&self, domain: &str) -> i64;
}

/// Go's `DisableListVisibilityByFilter` dynamic property is evaluated for
/// every open/closed visibility request that selects a workflow, type, or
/// status filter. The policy is injected because it depends on live config.
pub trait VisibilityFilterPolicy: Send + Sync {
    fn filters_disabled(&self, domain: &str) -> bool;
}

/// Go resolves `HistoryMaxPageSize` from dynamic config for each request's
/// domain. The static builder value remains a fallback for tests and bootstrap
/// callers that have not installed the live Frontend config provider.
pub trait HistoryPageSizePolicy: Send + Sync {
    fn maximum_page_size(&self, domain: &str) -> i32;
}

/// Go `frontend.sendRawWorkflowHistory` (domain filtered, default false).
pub trait RawHistoryPolicy: Send + Sync {
    fn send_raw_history(&self, domain: &str) -> bool;
}

/// Dynamic per-domain `DisallowQuery` check performed by Go before it checks
/// the Query payload itself.
pub trait WorkflowQueryPolicy: Send + Sync {
    fn query_disallowed(&self, domain: &str) -> bool;
}

/// Live `frontend.validSearchAttributes` property used by Go's local
/// GetSearchAttributes handler and visibility validators.
pub trait SearchAttributeProvider: Send + Sync {
    fn valid_search_attributes(&self) -> HashMap<String, cadence_api::enums::IndexedValueType>;

    /// `frontend.searchAttributes*Limit` for the domain.
    fn search_attribute_limits(&self, _domain: &str) -> crate::search_attr_validator::Limits {
        crate::search_attr_validator::Limits::default()
    }

    /// `frontend.enableQueryAttributeValidation`.
    fn validation_enabled(&self) -> bool {
        true
    }
}

#[derive(Clone)]
struct VersionCheck {
    /// Go evaluates `frontend.enableClientVersionCheck` on every call.
    enabled: Arc<dyn Fn() -> bool + Send + Sync>,
    checker: Arc<dyn crate::wrappers::versioncheck::VersionChecker + Send + Sync>,
}

#[derive(Default)]
struct NoopWorkflowMetrics;

impl crate::wrappers::metered::Metrics for NoopWorkflowMetrics {
    fn increment(&self, _: crate::wrappers::metered::Counter) {}
}

impl<B: WorkflowBackend> Handler<B> {
    pub fn new(backend: B) -> Self {
        Self {
            backend,
            validator: crate::request_validator::RequestValidator::default(),
            history_max_page_size: 1000,
            history_page_size_policy: None,
            throttled_log: None,
            raw_history_policy: None,
            metrics: Arc::new(NoopWorkflowMetrics),
            access_control: None,
            redirector: None,
            version_check: None,
            rate_limit: None,
            visibility_query_validator: None,
            visibility_filter_policy: None,
            decision_result_limit_policy: None,
            signal_name_metrics_policy: None,
            workflow_query_policy: None,
            isolation_group_state: None,
            poll_isolation_waiter: None,
            poll_admission: None,
            async_publisher: None,
            outstanding_poll_canceller: None,
            blob_size_policy: None,
            domain_lookup: None,
            archived_visibility_reader: None,
            archived_history_reader: None,
            search_attributes: None,
            shutting_down: Arc::new(AtomicBool::new(false)),
            health_status: Arc::new(AtomicU8::new(HealthStatus::WarmingUp as u8)),
        }
    }

    pub fn with_validator(
        backend: B,
        validator: crate::request_validator::RequestValidator,
    ) -> Self {
        Self {
            backend,
            validator,
            history_max_page_size: 1000,
            history_page_size_policy: None,
            throttled_log: None,
            raw_history_policy: None,
            metrics: Arc::new(NoopWorkflowMetrics),
            access_control: None,
            redirector: None,
            version_check: None,
            rate_limit: None,
            visibility_query_validator: None,
            visibility_filter_policy: None,
            decision_result_limit_policy: None,
            signal_name_metrics_policy: None,
            workflow_query_policy: None,
            isolation_group_state: None,
            poll_isolation_waiter: None,
            poll_admission: None,
            async_publisher: None,
            outstanding_poll_canceller: None,
            blob_size_policy: None,
            domain_lookup: None,
            archived_visibility_reader: None,
            archived_history_reader: None,
            search_attributes: None,
            shutting_down: Arc::new(AtomicBool::new(false)),
            health_status: Arc::new(AtomicU8::new(HealthStatus::WarmingUp as u8)),
        }
    }

    /// Construct a handler with the Frontend metered-wrapper sink. The
    /// middleware is outside validation and backend dispatch, matching Go's
    /// generated wrapper order: validation/backend errors are normalized and
    /// counted at the API boundary.
    pub fn with_metrics(
        backend: B,
        validator: crate::request_validator::RequestValidator,
        metrics: Arc<dyn crate::wrappers::metered::Metrics + Send + Sync>,
    ) -> Self {
        Self {
            backend,
            validator,
            history_max_page_size: 1000,
            history_page_size_policy: None,
            throttled_log: None,
            raw_history_policy: None,
            metrics,
            access_control: None,
            redirector: None,
            version_check: None,
            rate_limit: None,
            visibility_query_validator: None,
            visibility_filter_policy: None,
            decision_result_limit_policy: None,
            signal_name_metrics_policy: None,
            workflow_query_policy: None,
            isolation_group_state: None,
            poll_isolation_waiter: None,
            poll_admission: None,
            async_publisher: None,
            outstanding_poll_canceller: None,
            blob_size_policy: None,
            domain_lookup: None,
            archived_visibility_reader: None,
            archived_history_reader: None,
            search_attributes: None,
            shutting_down: Arc::new(AtomicBool::new(false)),
            health_status: Arc::new(AtomicU8::new(HealthStatus::WarmingUp as u8)),
        }
    }

    /// Install the Go access-control decorator. This check intentionally runs
    /// outside metering, matching `accesscontrolled.NewAPIHandler` being the
    /// outermost Go handler decorator.
    /// Emit Go-metered Frontend metrics into a shared exporter sink.
    pub fn with_metrics_sink(
        mut self,
        sink: Arc<dyn cadence_service_core::matching_metrics::MetricSink>,
    ) -> Self {
        self.metrics = Arc::new(crate::wrappers::metrics_sink::SinkMetrics::new(sink));
        self
    }

    pub fn with_access_control(mut self, authorizer: Arc<dyn RequestAuthorization>) -> Self {
        self.access_control = Some(authorizer);
        self
    }

    /// Install Go's cluster redirection decorator outside metering. The
    /// redirector may retry the same operation after a DomainNotActive error;
    /// each selected attempt remains metered independently.
    pub fn with_cluster_redirection(mut self, redirector: Arc<dyn RequestRedirector>) -> Self {
        self.redirector = Some(redirector);
        self
    }

    /// Install the Go version-check decorator. It runs after rate-limit
    /// request preflight and before the API handler, inside metering.
    pub fn with_version_check(
        mut self,
        enabled: Arc<dyn Fn() -> bool + Send + Sync>,
        checker: Arc<dyn crate::wrappers::versioncheck::VersionChecker + Send + Sync>,
    ) -> Self {
        self.version_check = Some(VersionCheck { enabled, checker });
        self
    }

    /// Install the quota policy used by the generated rate-limited wrapper.
    /// The request-shape checks still run first, as they do in Go.
    pub fn with_rate_limit(mut self, rate_limit: Arc<dyn RequestRateLimit>) -> Self {
        self.rate_limit = Some(rate_limit);
        self
    }

    /// Attach the generated Go quota implementation and its domain/token
    /// dimension resolver as one middleware component.
    pub fn with_rate_limit_policies(
        self,
        rate_limit: crate::wrappers::ratelimited::HandlerRateLimit,
    ) -> Self {
        self.with_rate_limit(Arc::new(rate_limit))
    }

    /// Set the domain-filtered Go `frontend.historyMaxPageSize` value used
    /// when GetWorkflowExecutionHistory omits a positive page size.
    pub fn with_history_max_page_size(mut self, maximum: i32) -> Self {
        self.history_max_page_size = maximum;
        self
    }

    pub fn with_raw_history_policy(mut self, policy: Arc<dyn RawHistoryPolicy>) -> Self {
        self.raw_history_policy = Some(policy);
        self
    }

    pub(crate) fn with_throttled_log(mut self, rate: RpsFn) -> Self {
        self.throttled_log = Some(DynamicRateLimiter::new(rate));
        self
    }

    fn allow_throttled_log(&self) -> bool {
        self.throttled_log.as_ref().is_some_and(|log| log.allow())
    }

    pub fn with_history_page_size_policy(mut self, policy: Arc<dyn HistoryPageSizePolicy>) -> Self {
        self.history_page_size_policy = Some(policy);
        self
    }

    pub fn with_visibility_query_validator(
        mut self,
        validator: Arc<dyn VisibilityQueryValidator>,
    ) -> Self {
        self.visibility_query_validator = Some(validator);
        self
    }

    pub fn with_visibility_filter_policy(
        mut self,
        policy: Arc<dyn VisibilityFilterPolicy>,
    ) -> Self {
        self.visibility_filter_policy = Some(policy);
        self
    }

    pub fn with_decision_result_limit_policy(
        mut self,
        policy: Arc<dyn DecisionResultLimitPolicy>,
    ) -> Self {
        self.decision_result_limit_policy = Some(policy);
        self
    }

    pub fn with_signal_name_metrics_policy(
        mut self,
        policy: Arc<dyn SignalNameMetricsPolicy>,
    ) -> Self {
        self.signal_name_metrics_policy = Some(policy);
        self
    }

    pub fn with_workflow_query_policy(mut self, policy: Arc<dyn WorkflowQueryPolicy>) -> Self {
        self.workflow_query_policy = Some(policy);
        self
    }

    pub fn with_isolation_group_state(mut self, state: Arc<dyn IsolationGroupState>) -> Self {
        self.isolation_group_state = Some(state);
        self
    }

    pub fn with_poll_admission(mut self, policy: Arc<dyn PollAdmissionPolicy>) -> Self {
        self.poll_admission = Some(policy);
        self
    }

    pub fn with_poll_isolation_waiter(mut self, waiter: Arc<dyn PollIsolationGroupWaiter>) -> Self {
        self.poll_isolation_waiter = Some(waiter);
        self
    }

    pub fn has_async_publisher(&self) -> bool {
        self.async_publisher.is_some()
    }

    pub fn with_async_publisher(mut self, publisher: Arc<dyn AsyncWorkflowPublisher>) -> Self {
        self.async_publisher = Some(publisher);
        self
    }

    pub fn with_outstanding_poll_canceller(
        mut self,
        canceller: Arc<dyn OutstandingPollCanceller>,
    ) -> Self {
        self.outstanding_poll_canceller = Some(canceller);
        self
    }

    pub fn with_blob_size_policy(mut self, policy: Arc<dyn WorkflowBlobSizePolicy>) -> Self {
        self.blob_size_policy = Some(policy);
        self
    }

    /// Install the domain-cache lookup used to build Go's internal History,
    /// Matching and visibility requests. Public requests continue to carry
    /// domain names; only the outbound service request receives the UUID.
    pub fn with_domain_lookup(mut self, lookup: Arc<dyn WorkflowDomainLookup>) -> Self {
        self.domain_lookup = Some(lookup);
        self
    }

    pub fn with_archived_visibility_reader(
        mut self,
        reader: Arc<dyn ArchivedVisibilityReader>,
    ) -> Self {
        self.archived_visibility_reader = Some(reader);
        self
    }

    pub fn with_archived_history_reader(mut self, reader: Arc<dyn ArchivedHistoryReader>) -> Self {
        self.archived_history_reader = Some(reader);
        self
    }

    pub fn with_search_attribute_provider(
        mut self,
        provider: Arc<dyn SearchAttributeProvider>,
    ) -> Self {
        self.search_attributes = Some(provider);
        self
    }

    /// Match `WorkflowHandler.Stop`: subsequent workflow operations return
    /// the shared Frontend shutting-down error. Health remains available so
    /// peers can observe service state during the drain window.
    pub fn stop(&self) {
        self.shutting_down.store(true, Ordering::Release);
    }

    /// Start the API health warmup timer. Like Go, the timer only promotes a
    /// handler that is still in its initial warming state.
    pub fn start(&self, warmup_duration: std::time::Duration) {
        let health_status = Arc::clone(&self.health_status);
        tokio::spawn(async move {
            tokio::time::sleep(warmup_duration).await;
            let _ = health_status.compare_exchange(
                HealthStatus::WarmingUp as u8,
                HealthStatus::Ok as u8,
                Ordering::AcqRel,
                Ordering::Acquire,
            );
        });
    }

    pub fn update_health_status(&self, status: HealthStatus) {
        self.health_status.store(status as u8, Ordering::Release);
    }

    /// Go's inner `WorkflowHandler` entry for nested calls: no access control,
    /// cluster redirection, rate limiting, version check or metering.
    pub async fn dispatch_inner_with_metadata<'a>(
        &'a self,
        operation: &str,
        request: Value,
        caller: &'a CallerMetadata,
    ) -> Result<Value, CadenceError> {
        let operation = WorkflowOperation::from_name(operation).ok_or_else(|| {
            CadenceError::BadRequest(BadRequestError::new(format!(
                "unknown workflow operation: {operation}"
            )))
        })?;
        self.dispatch_operation_with(operation, request, caller, None, true)
            .await
    }

    pub async fn dispatch(&self, operation: &str, request: Value) -> Result<Value, CadenceError> {
        self.dispatch_with_metadata(operation, request, &CallerMetadata::default())
            .await
    }

    pub async fn dispatch_with_metadata<'a>(
        &'a self,
        operation: &str,
        request: Value,
        caller: &'a CallerMetadata,
    ) -> Result<Value, CadenceError> {
        let operation = WorkflowOperation::from_name(operation).ok_or_else(|| {
            CadenceError::BadRequest(BadRequestError::new(format!(
                "unknown workflow operation: {operation}"
            )))
        })?;
        if let Some(access_control) = &self.access_control {
            access_control.authorize_with_headers(
                operation.name(),
                &request,
                &caller.actor,
                &caller.original_headers,
            )?;
        }
        if let Some(redirector) = &self.redirector {
            // The redirector reads the request by reference; only the
            // dispatch continuation needs an owned copy.
            let next = |target_cluster| {
                self.dispatch_metered(operation, request.clone(), caller, target_cluster)
            };
            return redirector
                .invoke_with_headers(
                    operation,
                    &request,
                    &caller.original_headers,
                    Box::new(next),
                )
                .await;
        }
        self.dispatch_metered(operation, request, caller, None)
            .await
    }

    fn dispatch_metered<'a>(
        &'a self,
        operation: WorkflowOperation,
        request: Value,
        caller: &'a CallerMetadata,
        target_cluster: Option<String>,
    ) -> WorkflowFuture<'a> {
        Box::pin(async move {
            let start = std::time::Instant::now();
            let mut tags = crate::wrappers::metered::request_tags(operation.name(), &request);
            self.augment_metric_tags(operation, &request, &mut tags);
            tags.extend(transport_tags(caller));
            self.metrics
                .increment_requests_tagged(operation.name(), &tags);
            let result = self
                .dispatch_operation(operation, request, caller, target_cluster)
                .await;
            let elapsed = start.elapsed();
            self.metrics
                .record_operation(operation.name(), elapsed, &tags);
            self.metrics
                .record_latency_histogram_tagged(operation.name(), elapsed, &tags);
            match result {
                Ok(response) => Ok(response),
                Err(error) => {
                    let (error, counter) = crate::wrappers::metered::normalize_error(error);
                    self.metrics
                        .increment_error(operation.name(), &tags, counter);
                    Err(error)
                }
            }
        })
    }

    /// Go resolves the metrics `domain` of token-based Respond*/heartbeat calls
    /// from the task token, and adds `signalName` when
    /// `frontend.emitSignalNameMetricsTag` is on for the domain.
    /// Metered-wrapper emission for APIs served outside `dispatch_metered`
    /// (schedule APIs): requests, latency, histogram and the typed error
    /// counter derived from the gRPC status code.
    pub fn observe_local(
        &self,
        operation: &str,
        request: &Value,
        elapsed: std::time::Duration,
        error: Option<i32>,
    ) {
        use crate::wrappers::metered::Counter;
        let tags = crate::wrappers::metered::request_tags(operation, request);
        self.metrics.increment_requests_tagged(operation, &tags);
        self.metrics.record_operation(operation, elapsed, &tags);
        self.metrics
            .record_latency_histogram_tagged(operation, elapsed, &tags);
        if let Some(code) = error {
            // tonic::Code: 3 InvalidArgument, 5 NotFound, 6 AlreadyExists,
            // 8 ResourceExhausted, 4 DeadlineExceeded, 14 Unavailable.
            let counter = match code {
                3 => Counter::BadRequest,
                5 => Counter::EntityNotExists,
                6 => Counter::ExecutionAlreadyStarted,
                8 => Counter::ServiceBusy,
                4 => Counter::ContextTimeout,
                14 => Counter::ServiceUnavailable,
                _ => Counter::Failures,
            };
            self.metrics.increment_error(operation, &tags, counter);
        }
    }

    fn augment_metric_tags(
        &self,
        operation: WorkflowOperation,
        request: &Value,
        tags: &mut Vec<crate::wrappers::metered::MetricTag>,
    ) {
        use WorkflowOperation as Op;
        if matches!(
            operation,
            Op::RecordActivityTaskHeartbeat
                | Op::RespondActivityTaskCompleted
                | Op::RespondActivityTaskFailed
                | Op::RespondActivityTaskCanceled
                | Op::RespondDecisionTaskCompleted
                | Op::RespondDecisionTaskFailed
        ) {
            if let (Some(domains), Ok(token)) =
                (&self.domain_lookup, decode_workflow_task_token(request))
            {
                if let Ok(Some(name)) = domains.domain_name(&token.domain_id) {
                    if let Some(tag) = tags.iter_mut().find(|t| t.key == "wf-domain-name") {
                        tag.value = name;
                    }
                }
            }
        }
        if operation == Op::SignalWorkflowExecution {
            let domain = request
                .get("domain")
                .and_then(Value::as_str)
                .unwrap_or_default();
            if self
                .signal_name_metrics_policy
                .as_ref()
                .is_some_and(|p| p.emit_signal_name_tag(domain))
            {
                tags.push(crate::wrappers::metered::MetricTag {
                    key: "signalName",
                    value: request
                        .get("signalName")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_owned(),
                });
            }
        }
    }

    async fn dispatch_operation(
        &self,
        operation: WorkflowOperation,
        request: Value,
        caller: &CallerMetadata,
        target_cluster: Option<String>,
    ) -> Result<Value, CadenceError> {
        self.dispatch_operation_with(operation, request, caller, target_cluster, false)
            .await
    }

    async fn dispatch_operation_with(
        &self,
        operation: WorkflowOperation,
        request: Value,
        caller: &CallerMetadata,
        target_cluster: Option<String>,
        inner: bool,
    ) -> Result<Value, CadenceError> {
        if !inner {
            validate_ratelimit_wrapper_request(operation, &request)?;
        }
        if let Some(rate_limit) = self.rate_limit.as_ref().filter(|_| !inner) {
            rate_limit
                .allow_with_headers(
                    operation.name(),
                    &request,
                    &caller.original_headers,
                    caller.deadline,
                )
                .await?;
        }
        if let Some(version_check) = self.version_check.as_ref().filter(|_| !inner) {
            crate::wrappers::versioncheck::check(
                operation.name(),
                (version_check.enabled)(),
                &caller.client_impl,
                &caller.feature_version,
                version_check.checker.as_ref(),
            )?;
        }
        if !matches!(
            operation,
            WorkflowOperation::Health | WorkflowOperation::GetClusterInfo
        ) && self.shutting_down.load(Ordering::Acquire)
        {
            return Err(CadenceError::Internal(
                cadence_api::errors::InternalServiceError::new("Shutting down"),
            ));
        }
        if operation == WorkflowOperation::Health {
            let status = HealthStatus::from_byte(self.health_status.load(Ordering::Acquire));
            return Ok(serde_json::json!({
                "ok": status == HealthStatus::Ok,
                "msg": status.message()
            }));
        }
        // Go's GetClusterInfo is a local constant response and remains
        // available while the handler drains; it does not call History.
        if operation == WorkflowOperation::GetClusterInfo {
            return Ok(serde_json::json!({
                "supportedClientVersions": {
                    "goSdk": "1.7.0",
                    "javaSdk": "1.5.0"
                }
            }));
        }
        if operation == WorkflowOperation::GetSearchAttributes {
            if let Some(provider) = &self.search_attributes {
                let response = tasks::GetSearchAttributesResponse {
                    keys: Some(provider.valid_search_attributes()),
                };
                return serde_json::to_value(response)
                    .map_err(|error| CadenceError::Unknown(error.to_string()));
            }
        }
        if crate::handler_batch::is_batch_operation(operation.name()) {
            // Go `handler_batch.go`: validation and the inner workflow calls
            // live in the handler; wrappers above already ran for public calls.
            let env = BatchHandlerEnv {
                handler: self,
                caller,
            };
            return crate::handler_batch::run(&env, operation.name(), request).await;
        }
        if matches!(
            operation,
            WorkflowOperation::PollForActivityTask | WorkflowOperation::PollForDecisionTask
        ) {
            self.validate_long_poll_deadline(operation, &request, caller.deadline)?;
        }
        let request = self.validate_request(operation, request)?;
        if operation == WorkflowOperation::GetWorkflowExecutionHistory
            && !request
                .get("skipArchival")
                .and_then(Value::as_bool)
                .unwrap_or(false)
        {
            if let Some(reader) = &self.archived_history_reader {
                let domain = request
                    .get("domain")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let domain_id = self
                    .domain_lookup
                    .as_ref()
                    .map(|domains| domains.domain_id(domain))
                    .transpose()?
                    .unwrap_or_default();
                if let Some(response) = reader.get_if_archived(domain_id, request.clone()).await? {
                    return Ok(response);
                }
                let typed: cadence_api::service_types::GetWorkflowExecutionHistoryRequest =
                    serde_json::from_value(request.clone()).map_err(|error| {
                        CadenceError::BadRequest(BadRequestError::new(error.to_string()))
                    })?;
                check_live_history_token(&typed)?;
            }
        }
        if operation == WorkflowOperation::ListArchivedWorkflowExecutions {
            if let Some(reader) = &self.archived_visibility_reader {
                let domain = request
                    .get("domain")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let domain_uuid = self
                    .domain_lookup
                    .as_ref()
                    .map(|domains| domains.domain_id(domain))
                    .transpose()?
                    .unwrap_or_default();
                let archive_request = serde_json::json!({
                    "domainUUID": domain_uuid,
                    "pageSize": request.get("pageSize").cloned().unwrap_or(Value::Null),
                    "nextPageToken": request.get("nextPageToken").cloned().unwrap_or(Value::Null),
                    "query": request.get("query").cloned().unwrap_or(Value::Null),
                });
                let mut response = reader.list_archived(archive_request).await?;
                normalize_archived_execution_times(&mut response);
                return Ok(response);
            }
        }
        if matches!(
            operation,
            WorkflowOperation::QueryWorkflow
                | WorkflowOperation::SignalWorkflowExecution
                | WorkflowOperation::StartWorkflowExecution
                | WorkflowOperation::SignalWithStartWorkflowExecution
        ) {
            if let (Some(policy), Some(domain)) = (
                &self.blob_size_policy,
                request
                    .get("domain")
                    .or_else(|| {
                        request
                            .get("request")
                            .and_then(|nested| nested.get("domain"))
                    })
                    .and_then(Value::as_str),
            ) {
                let domain_id = if let Some(domains) = &self.domain_lookup {
                    // Go resolves the domain before checking the input size.
                    domains.domain_id(domain)?
                } else {
                    String::new()
                };
                let error_limit = policy.error_limit(domain);
                let configured_warning_limit = policy.warning_limit(domain);
                let warning_limit = configured_warning_limit.min(error_limit);
                let (workflow_id, run_id) = workflow_payload_execution(&request);
                for size in workflow_payload_sizes(operation, &request)? {
                    let outcome = if size > error_limit {
                        BlobSizeOutcome::Exceeded
                    } else if size > warning_limit {
                        BlobSizeOutcome::Warning
                    } else {
                        BlobSizeOutcome::WithinWarningLimit
                    };
                    policy.observe(WorkflowBlobSizeMeasurement {
                        operation: operation.name(),
                        domain: domain.to_owned(),
                        domain_id: domain_id.clone(),
                        workflow_id: workflow_id.clone(),
                        run_id: run_id.clone(),
                        actual_size: size,
                        warning_limit,
                        error_limit,
                        configured_warning_above_error: configured_warning_limit > error_limit,
                        outcome,
                    });
                    if outcome == BlobSizeOutcome::Exceeded {
                        return Err(CadenceError::BadRequest(BadRequestError::new(
                            "Blob data size exceeds limit.",
                        )));
                    }
                }
            }
        }
        if matches!(
            operation,
            WorkflowOperation::StartWorkflowExecution
                | WorkflowOperation::StartWorkflowExecutionAsync
                | WorkflowOperation::SignalWorkflowExecution
                | WorkflowOperation::SignalWithStartWorkflowExecution
                | WorkflowOperation::SignalWithStartWorkflowExecutionAsync
                | WorkflowOperation::RestartWorkflowExecution
        ) {
            if let (Some(state), Some(domain)) = (
                &self.isolation_group_state,
                request
                    .get("domain")
                    .or_else(|| {
                        request
                            .get("request")
                            .and_then(|nested| nested.get("domain"))
                    })
                    .and_then(Value::as_str),
            ) {
                // Go logs lookup errors and treats the group as healthy.
                if state
                    .is_drained(domain, &caller.isolation_group)
                    .unwrap_or(false)
                {
                    return Err(CadenceError::BadRequest(BadRequestError::new(format!(
                        "Domain {domain} is drained from isolation group {}.",
                        caller.isolation_group
                    ))));
                }
            }
        }
        if operation == WorkflowOperation::DiagnoseWorkflowExecution {
            return self
                .diagnose_workflow_execution(request, caller, target_cluster)
                .await;
        }
        if operation == WorkflowOperation::SignalWithStartWorkflowExecutionAsync
            && request
                .get("request")
                .and_then(|nested| nested.get("requestId"))
                .and_then(Value::as_str)
                .unwrap_or_default()
                .is_empty()
        {
            let mut tags = crate::wrappers::metered::request_tags(operation.name(), &request);
            tags.extend(transport_tags(caller));
            self.metrics
                .increment_async_request_missing_request_id(&tags);
        }
        if matches!(
            operation,
            WorkflowOperation::StartWorkflowExecutionAsync
                | WorkflowOperation::SignalWithStartWorkflowExecutionAsync
        ) {
            if let Some(publisher) = &self.async_publisher {
                let message = crate::handler_workflow_async::encode_async_workflow_request(
                    operation.name(),
                    &request,
                    &caller.original_headers,
                )
                .map_err(|error| {
                    CadenceError::Internal(cadence_api::errors::InternalServiceError::new(format!(
                        "failed to encode {}Request: {error}",
                        operation.name()
                    )))
                })?;
                publisher.publish(message).await?;
                return Ok(serde_json::json!({}));
            }
        }
        // Go: isRawHistoryEnabled = SendRawWorkflowHistory(domain) && client supports it.
        let mut request = request;
        if operation == WorkflowOperation::GetWorkflowExecutionHistory {
            let domain = request
                .get("domain")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            if self
                .raw_history_policy
                .as_ref()
                .is_some_and(|policy| policy.send_raw_history(&domain))
                && crate::wrappers::versioncheck::supports_raw_history_query(
                    &caller.client_impl,
                    &caller.feature_version,
                )
            {
                if let Some(object) = request.as_object_mut() {
                    object.insert("__rawHistory".to_owned(), Value::Bool(true));
                }
            }
        }
        let poll_domain = if matches!(
            operation,
            WorkflowOperation::PollForActivityTask | WorkflowOperation::PollForDecisionTask
        ) {
            request
                .get("domain")
                .and_then(Value::as_str)
                .map(str::to_owned)
        } else {
            None
        };
        if let (Some(policy), Some(domain)) = (&self.poll_admission, poll_domain.as_deref()) {
            if let Some(domains) = &self.domain_lookup {
                domains.domain_id(domain)?;
            }
            let binary_checksum = request
                .get("binaryChecksum")
                .and_then(Value::as_str)
                .unwrap_or_default();
            policy
                .admit(
                    domain,
                    &caller.isolation_group,
                    binary_checksum,
                    operation == WorkflowOperation::PollForDecisionTask,
                )
                .await?;
        }
        if let (Some(waiter), Some(domain)) = (&self.poll_isolation_waiter, poll_domain.as_deref())
        {
            // Go logs state lookup failures and assumes the isolation group
            // is healthy so a cache outage cannot reject worker polls.
            let healthy = waiter
                .wait_until_healthy(
                    domain,
                    &caller.isolation_group,
                    isolation_group_wait_deadline(caller.deadline),
                )
                .await
                .unwrap_or(true);
            if !healthy {
                return Ok(serde_json::json!({}));
            }
        }
        if poll_domain.is_some()
            && self
                .validate_long_poll_deadline(operation, &request, caller.deadline)
                .is_err()
        {
            // Go returns an empty poll result if its isolation wait exhausted
            // the long-poll budget.
            return Ok(serde_json::json!({}));
        }
        if let Some(remote) =
            self.backend
                .invoke_remote_public(operation, &request, target_cluster.as_deref())
        {
            return remote.await;
        }
        let public_request = request.clone();
        let request = self.prepare_backend_request(operation, request, caller)?;
        if operation == WorkflowOperation::RestartWorkflowExecution {
            return self
                .restart_workflow_execution(request, target_cluster, caller)
                .await;
        }
        self.check_respond_identity(operation, &public_request)?;
        let (backend_operation, request, heartbeat_overflow) =
            self.prepare_activity_blob_request(operation, &public_request, request)?;
        let poll_guard = if matches!(
            operation,
            WorkflowOperation::PollForActivityTask | WorkflowOperation::PollForDecisionTask
        ) {
            self.outstanding_poll_canceller.as_ref().map(|canceller| {
                OutstandingPollGuard::new(
                    Arc::clone(canceller),
                    poll_cancellation_request(operation, &request),
                    target_cluster.clone(),
                )
            })
        } else {
            None
        };
        let result = self
            .backend
            .invoke_on_cluster(backend_operation, request, target_cluster)
            .await;
        if let Some(guard) = poll_guard {
            guard.disarm();
        }
        if heartbeat_overflow {
            result?;
            return Ok(serde_json::json!({"cancelRequested": true}));
        }
        let response = result?;
        match operation {
            WorkflowOperation::PollForActivityTask => Ok(shape_activity_poll_response(response)),
            WorkflowOperation::PollForDecisionTask => Ok(shape_decision_poll_response(response)),
            _ => Ok(response),
        }
    }

    /// Go checks `limit.identityLength` on every Respond*/heartbeat call
    /// (`common.IsValidIDLength` -> `validate.ErrIdentityTooLong`) after the
    /// domain is resolved from the task token (or the ByID request).
    fn check_respond_identity(
        &self,
        operation: WorkflowOperation,
        public_request: &Value,
    ) -> Result<(), CadenceError> {
        use WorkflowOperation as Op;
        let by_id = matches!(
            operation,
            Op::RecordActivityTaskHeartbeatByID
                | Op::RespondActivityTaskCompletedByID
                | Op::RespondActivityTaskFailedByID
                | Op::RespondActivityTaskCanceledByID
        );
        let by_token = matches!(
            operation,
            Op::RecordActivityTaskHeartbeat
                | Op::RespondActivityTaskCompleted
                | Op::RespondActivityTaskFailed
                | Op::RespondActivityTaskCanceled
                | Op::RespondDecisionTaskCompleted
                | Op::RespondDecisionTaskFailed
        );
        if !by_id && !by_token {
            return Ok(());
        }
        let identity = public_request
            .get("identity")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let domain = if by_id {
            public_request
                .get("domain")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned()
        } else {
            let Some(domains) = &self.domain_lookup else {
                return Ok(());
            };
            let token = decode_workflow_task_token(public_request)?;
            match domains.domain_name(&token.domain_id)? {
                Some(name) => name,
                None => return Ok(()),
            }
        };
        self.validator.check_identity(&domain, identity)?;
        if operation == Op::RespondDecisionTaskCompleted {
            if let Some(policy) = &self.decision_result_limit_policy {
                let count = public_request
                    .get("decisions")
                    .and_then(Value::as_array)
                    .map_or(0, Vec::len) as i64;
                let limit = policy.decision_result_count_limit(&domain);
                if limit > 0 && count > limit {
                    return Err(CadenceError::BadRequest(BadRequestError::new(
                        "Decision result count exceeds limit.",
                    )));
                }
            }
        }
        Ok(())
    }

    fn prepare_activity_blob_request(
        &self,
        operation: WorkflowOperation,
        public_request: &Value,
        mut backend_request: Value,
    ) -> Result<(WorkflowOperation, Value, bool), CadenceError> {
        let Some(payload_field) = activity_blob_payload_field(operation) else {
            return Ok((operation, backend_request, false));
        };
        let (Some(policy), Some(domains)) = (&self.blob_size_policy, &self.domain_lookup) else {
            return Ok((operation, backend_request, false));
        };
        let token_request = backend_request
            .get(activity_backend_request_field(operation))
            .unwrap_or(&backend_request);
        let token = decode_workflow_task_token(&serde_json::json!({
            "taskToken": token_request.get("taskToken").cloned().unwrap_or(Value::Null)
        }))?;
        let Some(domain) = domains.domain_name(&token.domain_id)? else {
            return Ok((operation, backend_request, false));
        };
        let bytes = request_bytes(public_request, payload_field)?;
        let error_limit = policy.error_limit(&domain);
        let configured_warning_limit = policy.warning_limit(&domain);
        let warning_limit = configured_warning_limit.min(error_limit);
        let outcome = if bytes.len() > error_limit {
            BlobSizeOutcome::Exceeded
        } else if bytes.len() > warning_limit {
            BlobSizeOutcome::Warning
        } else {
            BlobSizeOutcome::WithinWarningLimit
        };
        policy.observe(WorkflowBlobSizeMeasurement {
            operation: operation.name(),
            domain,
            domain_id: token.domain_id.clone(),
            workflow_id: token.workflow_id.clone(),
            run_id: token.run_id.clone(),
            actual_size: bytes.len(),
            warning_limit,
            error_limit,
            configured_warning_above_error: configured_warning_limit > error_limit,
            outcome,
        });
        if outcome != BlobSizeOutcome::Exceeded {
            return Ok((operation, backend_request, false));
        }

        let truncated = cadence_api::b64::encode_bytes(&bytes[..bytes.len().min(error_limit)]);
        let identity = public_request
            .get("identity")
            .cloned()
            .unwrap_or(Value::Null);
        let token_value = token_request
            .get("taskToken")
            .cloned()
            .unwrap_or(Value::Null);
        if matches!(
            operation,
            WorkflowOperation::RespondActivityTaskCompleted
                | WorkflowOperation::RespondActivityTaskCompletedByID
                | WorkflowOperation::RecordActivityTaskHeartbeat
                | WorkflowOperation::RecordActivityTaskHeartbeatByID
                | WorkflowOperation::RespondActivityTaskCanceled
                | WorkflowOperation::RespondActivityTaskCanceledByID
        ) {
            let reason = match operation {
                WorkflowOperation::RecordActivityTaskHeartbeat
                | WorkflowOperation::RecordActivityTaskHeartbeatByID => "HEARTBEAT_EXCEEDS_LIMIT",
                WorkflowOperation::RespondActivityTaskCompleted
                | WorkflowOperation::RespondActivityTaskCompletedByID => {
                    "COMPLETE_RESULT_EXCEEDS_LIMIT"
                }
                _ => "CANCEL_DETAILS_EXCEEDS_LIMIT",
            };
            backend_request = serde_json::json!({
                "domainUUID": token.domain_id.clone(),
                "failedRequest": {
                    "taskToken": token_value,
                    "reason": reason,
                    "details": truncated,
                    "identity": identity,
                },
            });
            let heartbeat_overflow = matches!(
                operation,
                WorkflowOperation::RecordActivityTaskHeartbeat
                    | WorkflowOperation::RecordActivityTaskHeartbeatByID
            );
            return Ok((
                WorkflowOperation::RespondActivityTaskFailed,
                backend_request,
                heartbeat_overflow,
            ));
        }

        let failed_request = backend_request
            .get_mut("failedRequest")
            .and_then(Value::as_object_mut);
        if let Some(failed_request) = failed_request {
            failed_request.insert(
                "reason".into(),
                Value::String("FAILURE_DETAILS_EXCEEDS_LIMIT".into()),
            );
            failed_request.insert("details".into(), Value::String(truncated));
        }
        Ok((operation, backend_request, false))
    }

    async fn restart_workflow_execution(
        &self,
        request: Value,
        target_cluster: Option<String>,
        _caller: &CallerMetadata,
    ) -> Result<Value, CadenceError> {
        let domain = request
            .get("domain")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let execution = request
            .get("workflowExecution")
            .cloned()
            .unwrap_or(Value::Null);
        let Some(domains) = &self.domain_lookup else {
            return self
                .backend
                .invoke_on_cluster(
                    WorkflowOperation::RestartWorkflowExecution,
                    request,
                    target_cluster,
                )
                .await;
        };
        let domain_id = domains.domain_id(domain)?;

        let history = self
            .backend
            .invoke_on_cluster(
                WorkflowOperation::GetWorkflowExecutionHistory,
                serde_json::json!({
                    "domain": domain,
                    "execution": execution,
                    "skipArchival": true
                }),
                target_cluster.clone(),
            )
            .await
            .map_err(|_| {
                CadenceError::BadRequest(BadRequestError::new(
                    "Requested workflow history not found, may have passed retention period.",
                ))
            })?;

        let started = history
            .get("history")
            .and_then(|value| value.get("events"))
            .and_then(Value::as_array)
            .and_then(|events| events.first())
            .and_then(|event| event.get("workflowExecutionStartedEventAttributes"))
            .filter(|attributes| !attributes.is_null())
            .ok_or_else(|| {
                CadenceError::BadRequest(BadRequestError::new(
                    "Requested workflow history not found, may have passed retention period.",
                ))
            })?;
        let workflow_id = execution
            .get("workflowId")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let mut start_request = serde_json::json!({
            "requestId": uuid::Uuid::new_v4().to_string(),
            "domain": domain,
            "workflowId": workflow_id,
            "workflowType": {
                "name": started.get("workflowType").and_then(|v| v.get("name")).cloned().unwrap_or(Value::Null)
            },
            "taskList": {
                "name": started.get("taskList").and_then(|v| v.get("name")).cloned().unwrap_or(Value::Null),
                "kind": started.get("taskList").and_then(|v| v.get("kind")).cloned().unwrap_or(Value::from(0))
            },
            "input": started.get("input").cloned().unwrap_or(Value::Null),
            "executionStartToCloseTimeoutSeconds": started.get("executionStartToCloseTimeoutSeconds").cloned().unwrap_or(Value::Null),
            "taskStartToCloseTimeoutSeconds": started.get("taskStartToCloseTimeoutSeconds").cloned().unwrap_or(Value::Null),
            "identity": request.get("identity").cloned().unwrap_or(Value::Null),
            "workflowIdReusePolicy": 3,
            "delayStartSeconds": 0
        });
        for field in [
            "cronSchedule",
            "retryPolicy",
            "jitterStartSeconds",
            "header",
            "memo",
            "searchAttributes",
            "cronOverlapPolicy",
            "activeClusterSelectionPolicy",
        ] {
            if let Some(value) = started.get(field) {
                start_request[field] = value.clone();
            }
        }

        let response = self
            .backend
            .invoke_on_cluster(
                WorkflowOperation::StartWorkflowExecution,
                serde_json::json!({
                    "domainUUID": domain_id,
                    "startRequest": start_request
                }),
                target_cluster,
            )
            .await?;
        Ok(serde_json::json!({
            "runID": response.get("runID").cloned().unwrap_or(Value::Null)
        }))
    }

    async fn diagnose_workflow_execution(
        &self,
        request: Value,
        caller: &CallerMetadata,
        target_cluster: Option<String>,
    ) -> Result<Value, CadenceError> {
        let domain = request
            .get("domain")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let execution = request
            .get("workflowExecution")
            .cloned()
            .unwrap_or(Value::Null);
        let workflow_id = execution
            .get("workflowId")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let run_id = execution
            .get("runId")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let diagnostic_domain = "cadence-system";
        let diagnostic_workflow_id = format!("{domain}-{run_id}");
        let identity = request
            .get("identity")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let input = serde_json::to_vec(&DiagnosticsStarterWorkflowInput {
            domain,
            identity,
            workflow_id,
            run_id,
        })
        .map_err(|error| CadenceError::Unknown(error.to_string()))?;
        let start_request = serde_json::json!({
            "requestId": uuid::Uuid::new_v4().to_string(),
            "domain": diagnostic_domain,
            "workflowId": diagnostic_workflow_id,
            "workflowType": {"name": "diagnostics-starter-workflow"},
            "taskList": {"name": "diagnostics-wf-tasklist"},
            "input": cadence_api::b64::encode_bytes(&input),
            "executionStartToCloseTimeoutSeconds": 86400,
            "taskStartToCloseTimeoutSeconds": 300,
            "identity": identity,
            "workflowIdReusePolicy": 1
        });
        let start_request =
            self.validate_request(WorkflowOperation::StartWorkflowExecution, start_request)?;
        if let Some(state) = &self.isolation_group_state {
            if state
                .is_drained(diagnostic_domain, &caller.isolation_group)
                .unwrap_or(false)
            {
                return Err(CadenceError::BadRequest(BadRequestError::new(format!(
                    "Domain {diagnostic_domain} is drained from isolation group {}.",
                    caller.isolation_group
                ))));
            }
        }
        let start_request = self.prepare_backend_request(
            WorkflowOperation::StartWorkflowExecution,
            start_request,
            caller,
        )?;
        let run_id = match self
            .backend
            .invoke_on_cluster(
                WorkflowOperation::StartWorkflowExecution,
                start_request,
                target_cluster,
            )
            .await
        {
            Ok(response) => response.get("runID").cloned().unwrap_or(Value::Null),
            Err(CadenceError::WorkflowAlreadyStarted(error)) => Value::String(error.run_id),
            Err(error) => return Err(error),
        };
        Ok(serde_json::json!({
            "domain": diagnostic_domain,
            "diagnosticWorkflowExecution": {
                "workflowId": diagnostic_workflow_id,
                "runId": run_id
            }
        }))
    }

    fn prepare_backend_request(
        &self,
        operation: WorkflowOperation,
        request: Value,
        caller: &CallerMetadata,
    ) -> Result<Value, CadenceError> {
        if matches!(
            operation,
            WorkflowOperation::RecordActivityTaskHeartbeat
                | WorkflowOperation::RespondActivityTaskCompleted
                | WorkflowOperation::RespondActivityTaskFailed
                | WorkflowOperation::RespondActivityTaskCanceled
                | WorkflowOperation::RespondDecisionTaskCompleted
                | WorkflowOperation::RespondDecisionTaskFailed
                | WorkflowOperation::RespondQueryTaskCompleted
        ) {
            let mut prepared = prepare_task_token_request(operation, request)?;
            if operation == WorkflowOperation::RespondQueryTaskCompleted {
                set_query_worker_version_info(&mut prepared, caller);
            }
            return Ok(prepared);
        }
        let Some(domains) = &self.domain_lookup else {
            // The bootstrap and test backends can still exercise validation
            // before the production domain-cache adapter is installed.
            return Ok(request);
        };
        let domain = request
            .get("domain")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        let domain_id = || domains.domain_id(&domain);
        if matches!(
            operation,
            WorkflowOperation::PollForActivityTask | WorkflowOperation::PollForDecisionTask
        ) {
            // Go creates a fresh poller identity for every frontend long-poll
            // and sends Matching the public request inside its internal
            // envelope. Matching uses this ID to cancel a zombie poll when
            // the caller disconnects.
            return Ok(serde_json::json!({
                "domainUUID": domain_id()?,
                "pollerID": uuid::Uuid::new_v4().to_string(),
                "pollRequest": request,
                "isolationGroup": caller.isolation_group,
            }));
        }
        if matches!(
            operation,
            WorkflowOperation::RecordActivityTaskHeartbeatByID
                | WorkflowOperation::RespondActivityTaskCompletedByID
                | WorkflowOperation::RespondActivityTaskFailedByID
                | WorkflowOperation::RespondActivityTaskCanceledByID
        ) {
            return prepare_by_id_task_request(operation, request, domain_id()?);
        }
        let prepared = match operation {
            WorkflowOperation::DescribeTaskList => serde_json::json!({
                "domainUUID": domain_id()?,
                "descRequest": request,
            }),
            WorkflowOperation::ListTaskListPartitions => serde_json::json!({
                "domain": request.get("domain").cloned().unwrap_or(Value::Null),
                "taskList": request.get("taskList").cloned().unwrap_or(Value::Null),
            }),
            WorkflowOperation::GetTaskListsByDomain => serde_json::json!({
                "domain": request.get("domain").cloned().unwrap_or(Value::Null),
            }),
            WorkflowOperation::ResetStickyTaskList => serde_json::json!({
                "domainUUID": domain_id()?,
                "execution": request.get("execution").cloned().unwrap_or(Value::Null),
            }),
            // These are the History service request envelopes constructed by
            // Go's WorkflowHandler. The domain name remains in the public
            // request, while the internal History call receives its UUID.
            WorkflowOperation::StartWorkflowExecution => {
                let mut envelope = serde_json::json!({
                    "domainUUID": domain_id()?,
                    "startRequest": request,
                });
                insert_partition_config(&mut envelope, caller);
                envelope
            }
            WorkflowOperation::SignalWithStartWorkflowExecution => {
                let mut envelope = serde_json::json!({
                    "domainUUID": domain_id()?,
                    "signalWithStartRequest": request,
                });
                insert_partition_config(&mut envelope, caller);
                envelope
            }
            WorkflowOperation::SignalWorkflowExecution => serde_json::json!({
                "domainUUID": domain_id()?,
                "signalRequest": request,
            }),
            WorkflowOperation::TerminateWorkflowExecution => serde_json::json!({
                "domainUUID": domain_id()?,
                "terminateRequest": request,
            }),
            WorkflowOperation::ResetWorkflowExecution => serde_json::json!({
                "domainUUID": domain_id()?,
                "resetRequest": request,
            }),
            WorkflowOperation::RequestCancelWorkflowExecution => serde_json::json!({
                "domainUUID": domain_id()?,
                "cancelRequest": request,
            }),
            WorkflowOperation::QueryWorkflow => serde_json::json!({
                "domainUUID": domain_id()?,
                "request": request,
            }),
            WorkflowOperation::DescribeWorkflowExecution => serde_json::json!({
                "domainUUID": domain_id()?,
                "request": request,
            }),
            WorkflowOperation::CountWorkflowExecutions => serde_json::json!({
                "domainUUID": domain_id()?,
                "domain": domain.clone(),
                "query": request.get("query").cloned().unwrap_or(Value::Null),
            }),
            WorkflowOperation::ScanWorkflowExecutions
            | WorkflowOperation::ListWorkflowExecutions => serde_json::json!({
                "domainUUID": domain_id()?,
                "domain": domain.clone(),
                "pageSize": request.get("pageSize").cloned().unwrap_or(Value::Null),
                "nextPageToken": request.get("nextPageToken").cloned().unwrap_or(Value::Null),
                "query": request.get("query").cloned().unwrap_or(Value::Null),
            }),
            WorkflowOperation::ListOpenWorkflowExecutions
            | WorkflowOperation::ListClosedWorkflowExecutions => {
                let time_filter = request
                    .get("StartTimeFilter")
                    .or_else(|| request.get("startTimeFilter"));
                let mut internal = serde_json::json!({
                    "domainUUID": domain_id()?,
                    "domain": domain.clone(),
                    "pageSize": request.get("maximumPageSize").cloned().unwrap_or(Value::Null),
                    "nextPageToken": request.get("nextPageToken").cloned().unwrap_or(Value::Null),
                    "earliestTime": time_filter.and_then(|v| v.get("earliestTime")).cloned().unwrap_or(Value::Null),
                    "latestTime": time_filter.and_then(|v| v.get("latestTime")).cloned().unwrap_or(Value::Null),
                });
                if let Some(filter) = request.get("executionFilter") {
                    internal["workflowId"] =
                        filter.get("workflowId").cloned().unwrap_or(Value::Null);
                } else if let Some(filter) = request.get("typeFilter") {
                    internal["workflowTypeName"] =
                        filter.get("name").cloned().unwrap_or(Value::Null);
                }
                if operation == WorkflowOperation::ListClosedWorkflowExecutions {
                    if let Some(status) = request.get("statusFilter") {
                        internal["status"] = status.clone();
                    }
                }
                internal
            }
            WorkflowOperation::RefreshWorkflowTasks => serde_json::json!({
                // Preserve the legacy Go field spelling in its internal
                // History request (DomainUIID is intentionally not UUID).
                "domainUIID": domain_id()?,
                "request": request,
            }),
            _ => request,
        };
        Ok(prepared)
    }

    fn validate_long_poll_deadline(
        &self,
        operation: WorkflowOperation,
        request: &Value,
        deadline: Option<std::time::Instant>,
    ) -> Result<(), CadenceError> {
        let result = validate_long_poll_deadline(deadline);
        if let Some(domain) = request
            .get("domain")
            .and_then(Value::as_str)
            .filter(|domain| !domain.is_empty())
        {
            let task_list = request
                .pointer("/taskList/name")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let handler = operation.name();
            if let Some(deadline) = deadline {
                let timeout = deadline.saturating_duration_since(std::time::Instant::now());
                if result.is_err() && self.allow_throttled_log() {
                    tracing::error!(
                        domain,
                        task_list,
                        handler,
                        ?timeout,
                        "Context timeout is too short for long poll API."
                    );
                } else if result.is_ok()
                    && timeout < std::time::Duration::from_secs(20)
                    && self.allow_throttled_log()
                {
                    tracing::debug!(
                        domain,
                        task_list,
                        handler,
                        ?timeout,
                        "Context timeout is lower than critical value for long poll API."
                    );
                }
            } else if self.allow_throttled_log() {
                tracing::error!(
                    domain,
                    task_list,
                    handler,
                    "Context timeout not set for long poll API."
                );
            }
        }
        result
    }

    fn validate_request(
        &self,
        operation: WorkflowOperation,
        mut value: Value,
    ) -> Result<Value, CadenceError> {
        if matches!(
            operation,
            WorkflowOperation::StartWorkflowExecution
                | WorkflowOperation::StartWorkflowExecutionAsync
                | WorkflowOperation::SignalWithStartWorkflowExecution
                | WorkflowOperation::SignalWithStartWorkflowExecutionAsync
        ) {
            let request_value = if matches!(
                operation,
                WorkflowOperation::StartWorkflowExecutionAsync
                    | WorkflowOperation::SignalWithStartWorkflowExecutionAsync
            ) {
                value.get("request").cloned().unwrap_or(Value::Null)
            } else {
                value.clone()
            };
            if request_value.is_null() {
                return Err(cadence_api::validation::err_request_not_set().into());
            }
            let request: cadence_api::types::StartWorkflowExecutionRequest =
                serde_json::from_value(request_value.clone()).map_err(|error| {
                    CadenceError::BadRequest(BadRequestError::new(error.to_string()))
                })?;
            let limits = self.validator.id_limits(&request.domain);
            for (id, kind, max) in [
                (request.domain.as_str(), "DomainName", limits.ids.domain_max),
                (
                    request.workflow_id.as_str(),
                    "WorkflowID",
                    limits.ids.workflow_id_max,
                ),
                (
                    request.request_id.as_str(),
                    "RequestID",
                    limits.ids.request_id_max,
                ),
            ] {
                // Warn-limit logging side effect only; the error limit is
                // enforced by the validation below in Go's order.
                let _ = self
                    .validator
                    .is_valid_id_length(id, max, &request.domain, kind);
            }
            cadence_api::validation::validate_start_workflow_execution_request(
                Some(&request),
                &limits,
            )?;
            if let Some(provider) = &self.search_attributes {
                crate::search_attr_validator::validate(
                    request.search_attributes.as_ref(),
                    provider.search_attribute_limits(&request.domain),
                    provider.validation_enabled(),
                    &provider.valid_search_attributes(),
                )
                .map_err(|m| CadenceError::BadRequest(BadRequestError::new(m)))?;
            }
            if matches!(
                operation,
                WorkflowOperation::SignalWithStartWorkflowExecution
                    | WorkflowOperation::SignalWithStartWorkflowExecutionAsync
            ) {
                let signal_name = request_value
                    .get("signalName")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                if signal_name.is_empty() {
                    return Err(cadence_api::validation::err_signal_name_not_set().into());
                }
                if !self.validator.is_valid_id_length(
                    signal_name,
                    limits.ids.signal_name_max,
                    &request.domain,
                    "SignalName",
                ) {
                    return Err(CadenceError::BadRequest(BadRequestError::new(
                        "SignalName length exceeds limit.",
                    )));
                }
            }
            return Ok(value);
        }
        if operation == WorkflowOperation::GetWorkflowExecutionHistory {
            if value.is_null() {
                return Err(cadence_api::validation::err_request_not_set().into());
            }
            let mut request: cadence_api::service_types::GetWorkflowExecutionHistoryRequest =
                serde_json::from_value(value.clone()).map_err(|error| {
                    CadenceError::BadRequest(BadRequestError::new(error.to_string()))
                })?;
            if request.domain.is_empty() {
                return Err(CadenceError::BadRequest(BadRequestError::new(
                    "Domain not set on request.",
                )));
            }
            cadence_api::validation::check_execution(request.execution.as_ref())?;
            // Go selects archived history before decoding the live token; the
            // live-token check is deferred until the archive reader declines.
            if self.archived_history_reader.is_none() || request.skip_archival {
                check_live_history_token(&request)?;
            }
            if request.maximum_page_size <= 0 {
                let domain = request.domain.clone();
                request.maximum_page_size = self
                    .history_page_size_policy
                    .as_ref()
                    .map_or(self.history_max_page_size, |policy| {
                        policy.maximum_page_size(&domain)
                    });
            }
            if request.maximum_page_size > 1000 && self.allow_throttled_log() {
                let domain_id = self
                    .domain_lookup
                    .as_ref()
                    .and_then(|lookup| lookup.domain_id(&request.domain).ok())
                    .unwrap_or_default();
                let execution = request.execution.as_ref();
                tracing::warn!(
                    domain_id,
                    workflow_id = execution.map_or("", |execution| execution.workflow_id.as_str()),
                    run_id = execution.map_or("", |execution| execution.run_id.as_str()),
                    page_size = request.maximum_page_size,
                    "GetHistory page size is larger than threshold"
                );
            }
            request.maximum_page_size = request.maximum_page_size.min(1000);
            set_i32_field(&mut value, "maximumPageSize", request.maximum_page_size);
            return Ok(value);
        }
        if matches!(
            operation,
            WorkflowOperation::QueryWorkflow
                | WorkflowOperation::DiagnoseWorkflowExecution
                | WorkflowOperation::DescribeWorkflowExecution
                | WorkflowOperation::TerminateWorkflowExecution
                | WorkflowOperation::ResetWorkflowExecution
                | WorkflowOperation::RequestCancelWorkflowExecution
                | WorkflowOperation::RestartWorkflowExecution
                | WorkflowOperation::SignalWorkflowExecution
        ) {
            validate_domain(&value)?;
            let field = if matches!(
                operation,
                WorkflowOperation::QueryWorkflow | WorkflowOperation::DescribeWorkflowExecution
            ) {
                "execution"
            } else {
                "workflowExecution"
            };
            if operation == WorkflowOperation::DiagnoseWorkflowExecution {
                let execution = value.get(field);
                let workflow_id = execution
                    .and_then(|execution| execution.get("workflowId"))
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let run_id = execution
                    .and_then(|execution| execution.get("runId"))
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                if workflow_id.is_empty() || run_id.is_empty() {
                    return Err(CadenceError::BadRequest(BadRequestError::new(
                        "Execution is not set on request.",
                    )));
                }
            } else {
                validate_execution_field(&value, field)?;
            }
            if operation == WorkflowOperation::QueryWorkflow {
                if self.workflow_query_policy.as_ref().is_some_and(|policy| {
                    policy.query_disallowed(
                        value
                            .get("domain")
                            .and_then(Value::as_str)
                            .unwrap_or_default(),
                    )
                }) {
                    return Err(CadenceError::BadRequest(BadRequestError::new(
                        "Domain is not allowed to query, please contact cadence team to re-enable queries.",
                    )));
                }
                let query = value.get("query").filter(|query| !query.is_null());
                let Some(query) = query else {
                    return Err(CadenceError::BadRequest(BadRequestError::new(
                        "WorkflowQuery is not set on request.",
                    )));
                };
                if query
                    .get("queryType")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .is_empty()
                {
                    return Err(CadenceError::BadRequest(BadRequestError::new(
                        "QueryType is not set on request.",
                    )));
                }
            }
            if operation == WorkflowOperation::SignalWorkflowExecution {
                let text = |key: &str| value.get(key).and_then(Value::as_str).unwrap_or_default();
                self.validator.check_signal_lengths(
                    text("domain"),
                    text("signalName"),
                    text("requestId"),
                )?;
            }
        }
        if matches!(
            operation,
            WorkflowOperation::RecordActivityTaskHeartbeatByID
                | WorkflowOperation::RespondActivityTaskCanceledByID
                | WorkflowOperation::RespondActivityTaskCompletedByID
                | WorkflowOperation::RespondActivityTaskFailedByID
        ) {
            if value.is_null() {
                return Err(cadence_api::validation::err_request_not_set().into());
            }
            validate_domain(&value)?;
            for (field, alt, message) in [
                (
                    "workflowID",
                    "workflowId",
                    "WorkflowId is not set on request.",
                ),
                (
                    "activityID",
                    "activityId",
                    "ActivityID is not set on request.",
                ),
            ] {
                if request_string_any(&value, &[field, alt]).is_empty() {
                    return Err(CadenceError::BadRequest(BadRequestError::new(message)));
                }
            }
        }
        if operation == WorkflowOperation::RecordActivityTaskHeartbeat {
            if value.is_null() {
                return Err(cadence_api::validation::err_request_not_set().into());
            }
            if value.get("taskToken").is_none_or(Value::is_null) {
                return Err(CadenceError::BadRequest(BadRequestError::new(
                    "Task token not set on request.",
                )));
            }
        }
        match operation {
            WorkflowOperation::PollForActivityTask | WorkflowOperation::PollForDecisionTask => {
                let request: tasks::ListTaskListPartitionsRequest =
                    parse_request(serde_json::json!({
                        "domain": value.get("domain").cloned().unwrap_or(Value::Null),
                        "taskList": value.get("taskList").cloned().unwrap_or(Value::Null),
                    }))?;
                self.validator
                    .validate_list_task_list_partitions_request(Some(&request))?;
                self.validator.check_identity(
                    &request.domain,
                    value
                        .get("identity")
                        .and_then(Value::as_str)
                        .unwrap_or_default(),
                )?;
            }
            WorkflowOperation::CountWorkflowExecutions => {
                let request: service_types::CountWorkflowExecutionsRequest =
                    parse_request(value.clone())?;
                self.validator
                    .validate_count_workflow_executions_request(Some(&request))?;
            }
            WorkflowOperation::ScanWorkflowExecutions
            | WorkflowOperation::ListWorkflowExecutions => {
                let mut request: service_types::ListWorkflowExecutionsRequest =
                    parse_request(value.clone())?;
                self.validator
                    .validate_list_workflow_executions_request(Some(&mut request))?;
                set_i32_field(&mut value, "pageSize", request.page_size);
            }
            WorkflowOperation::ListOpenWorkflowExecutions => {
                let mut request: service_types::ListOpenWorkflowExecutionsRequest =
                    parse_request(value.clone())?;
                self.validator
                    .validate_list_open_workflow_executions_request(Some(&mut request))?;
                set_i32_field(&mut value, "maximumPageSize", request.maximum_page_size);
            }
            WorkflowOperation::ListClosedWorkflowExecutions => {
                let mut request: service_types::ListClosedWorkflowExecutionsRequest =
                    parse_request(value.clone())?;
                self.validator
                    .validate_list_closed_workflow_executions_request(Some(&mut request))?;
                set_i32_field(&mut value, "maximumPageSize", request.maximum_page_size);
            }
            WorkflowOperation::ListArchivedWorkflowExecutions => {
                let mut request: service_types::ListArchivedWorkflowExecutionsRequest =
                    parse_request(value.clone())?;
                self.validator
                    .validate_list_archived_workflow_executions_request(Some(&mut request))?;
                set_i32_field(&mut value, "pageSize", request.page_size);
            }
            WorkflowOperation::DescribeTaskList => {
                let request: tasks::DescribeTaskListRequest = parse_request(value.clone())?;
                self.validator
                    .validate_describe_task_list_request(Some(&request))?;
            }
            WorkflowOperation::ListTaskListPartitions => {
                let request: tasks::ListTaskListPartitionsRequest = parse_request(value.clone())?;
                self.validator
                    .validate_list_task_list_partitions_request(Some(&request))?;
            }
            WorkflowOperation::GetTaskListsByDomain => {
                let request: tasks::GetTaskListsByDomainRequest = parse_request(value.clone())?;
                self.validator
                    .validate_get_task_lists_by_domain_request(Some(&request))?;
            }
            WorkflowOperation::ResetStickyTaskList => {
                let request: service_types::ResetStickyTaskListRequest =
                    parse_request(value.clone())?;
                self.validator
                    .validate_reset_sticky_task_list_request(Some(&request))?;
            }
            WorkflowOperation::ExportWorkflowExecution => {
                // Go `ExportWorkflowExecution`: request, domain, then execution checks.
                if value.is_null() {
                    return Err(cadence_api::validation::err_request_not_set().into());
                }
                let request: cadence_api::types::ExportWorkflowExecutionRequest =
                    parse_request(value.clone())?;
                if request.domain.is_empty() {
                    return Err(cadence_api::validation::err_domain_not_set().into());
                }
                cadence_api::validation::check_execution(request.execution.as_ref())?;
            }
            WorkflowOperation::RefreshWorkflowTasks => {
                let request: cadence_api::types::RefreshWorkflowTasksRequest =
                    parse_request(value.clone())?;
                self.validator
                    .validate_refresh_workflow_tasks_request(Some(&request))?;
            }
            _ => {}
        }
        if matches!(
            operation,
            WorkflowOperation::CountWorkflowExecutions
                | WorkflowOperation::ScanWorkflowExecutions
                | WorkflowOperation::ListWorkflowExecutions
        ) {
            if let Some(validator) = &self.visibility_query_validator {
                let query = value
                    .get("query")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let validated_query = validator.validate_query(query)?;
                if let Some(object) = value.as_object_mut() {
                    object.insert("query".to_owned(), Value::String(validated_query));
                }
            }
        }
        if matches!(
            operation,
            WorkflowOperation::ListOpenWorkflowExecutions
                | WorkflowOperation::ListClosedWorkflowExecutions
        ) {
            let filter_fields: &[&str] =
                if operation == WorkflowOperation::ListClosedWorkflowExecutions {
                    &["executionFilter", "typeFilter", "statusFilter"]
                } else {
                    &["executionFilter", "typeFilter"]
                };
            let has_filter = filter_fields
                .iter()
                .any(|key| value.get(*key).is_some_and(|filter| !filter.is_null()));
            if has_filter
                && self
                    .visibility_filter_policy
                    .as_ref()
                    .is_some_and(|policy| {
                        policy.filters_disabled(
                            value
                                .get("domain")
                                .and_then(Value::as_str)
                                .unwrap_or_default(),
                        )
                    })
            {
                return Err(CadenceError::BadRequest(BadRequestError::new(
                    "No permission to do this operation.",
                )));
            }
        }
        Ok(value)
    }
}

struct OutstandingPollGuard {
    canceller: Arc<dyn OutstandingPollCanceller>,
    cancellation: Option<(Value, Option<String>)>,
}

impl OutstandingPollGuard {
    fn new(
        canceller: Arc<dyn OutstandingPollCanceller>,
        request: Value,
        target_cluster: Option<String>,
    ) -> Self {
        Self {
            canceller,
            cancellation: Some((request, target_cluster)),
        }
    }

    fn disarm(mut self) {
        self.cancellation = None;
    }
}

impl Drop for OutstandingPollGuard {
    fn drop(&mut self) {
        let Some((request, target_cluster)) = self.cancellation.take() else {
            return;
        };
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let canceller = Arc::clone(&self.canceller);
        runtime.spawn(async move {
            let _ = canceller.cancel_poll(request, target_cluster).await;
        });
    }
}

fn insert_partition_config(envelope: &mut Value, caller: &CallerMetadata) {
    if let Some(config) = caller.partition_config.as_ref().filter(|c| !c.is_empty()) {
        envelope["partitionConfig"] = serde_json::json!(config);
    }
}

fn poll_cancellation_request(operation: WorkflowOperation, request: &Value) -> Value {
    let task_list_type = match operation {
        // Go persistence.TaskListTypeDecision = 0, TaskListTypeActivity = 1.
        WorkflowOperation::PollForDecisionTask => 0,
        WorkflowOperation::PollForActivityTask => 1,
        _ => unreachable!("poll cancellation requested for non-poll operation"),
    };
    serde_json::json!({
        "domainUUID": request.get("domainUUID").cloned().unwrap_or(Value::Null),
        "pollerID": request.get("pollerID").cloned().unwrap_or(Value::Null),
        "taskListType": task_list_type,
        "taskList": request.get("pollRequest").and_then(|v| v.get("taskList")).cloned().unwrap_or(Value::Null),
    })
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct EncodedTaskToken {
    #[serde(default, deserialize_with = "cadence_api::b64::deserialize_bytes")]
    task_token: Vec<u8>,
}

#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct EncodedTaskTokenRequest<'a> {
    #[serde(serialize_with = "cadence_api::b64::serialize_bytes")]
    task_token: &'a Vec<u8>,
}

fn encoded_task_token(request: &Value) -> Result<Vec<u8>, CadenceError> {
    serde_json::from_value::<EncodedTaskToken>(request.clone())
        .map(|token| token.task_token)
        .map_err(|error| CadenceError::BadRequest(BadRequestError::new(error.to_string())))
}

fn decode_workflow_task_token(
    request: &Value,
) -> Result<cadence_api::tasktoken::TaskToken, CadenceError> {
    let encoded = encoded_task_token(request)?;
    cadence_api::tasktoken::JsonTaskTokenSerializer::deserialize(&encoded)
        .map_err(|error| CadenceError::BadRequest(BadRequestError::new(error.to_string())))
}

fn decode_query_task_token(
    request: &Value,
) -> Result<cadence_api::tasktoken::QueryTaskToken, CadenceError> {
    let encoded = encoded_task_token(request)?;
    cadence_api::tasktoken::JsonTaskTokenSerializer::deserialize_query_token(&encoded)
        .map_err(|error| CadenceError::BadRequest(BadRequestError::new(error.to_string())))
}

/// Go `RespondQueryTaskCompleted`: `completeRequest.WorkerVersionInfo` is taken from the
/// caller's client-implementation and feature-version headers (set even when empty).
fn set_query_worker_version_info(prepared: &mut Value, caller: &CallerMetadata) {
    if let Some(completed) = prepared
        .get_mut("completedRequest")
        .and_then(Value::as_object_mut)
    {
        let mut info = serde_json::Map::new();
        if !caller.client_impl.is_empty() {
            info.insert("impl".into(), Value::String(caller.client_impl.clone()));
        }
        if !caller.feature_version.is_empty() {
            info.insert(
                "featureVersion".into(),
                Value::String(caller.feature_version.clone()),
            );
        }
        completed.insert("workerVersionInfo".into(), Value::Object(info));
    }
}

fn prepare_task_token_request(
    operation: WorkflowOperation,
    request: Value,
) -> Result<Value, CadenceError> {
    if operation == WorkflowOperation::RespondQueryTaskCompleted {
        let token = decode_query_task_token(&request)?;
        if token.domain_id.is_empty() || token.task_list.is_empty() || token.task_id.is_empty() {
            return Err(CadenceError::BadRequest(BadRequestError::new(
                "Invalid TaskToken.",
            )));
        }
        return Ok(serde_json::json!({
            "domainUUID": token.domain_id,
            "taskList": {"name": token.task_list},
            "taskID": token.task_id,
            "completedRequest": request,
        }));
    }
    let token = decode_workflow_task_token(&request)?;
    if token.domain_id.is_empty() {
        return Err(cadence_api::validation::err_domain_not_set().into());
    }
    let mut internal = serde_json::json!({"domainUUID": token.domain_id});
    let field = match operation {
        WorkflowOperation::RecordActivityTaskHeartbeat
        | WorkflowOperation::RecordActivityTaskHeartbeatByID => "heartbeatRequest",
        WorkflowOperation::RespondActivityTaskCompleted
        | WorkflowOperation::RespondActivityTaskCompletedByID
        | WorkflowOperation::RespondDecisionTaskCompleted => "completeRequest",
        WorkflowOperation::RespondActivityTaskFailed
        | WorkflowOperation::RespondActivityTaskFailedByID
        | WorkflowOperation::RespondDecisionTaskFailed => "failedRequest",
        WorkflowOperation::RespondActivityTaskCanceled
        | WorkflowOperation::RespondActivityTaskCanceledByID => "cancelRequest",
        _ => unreachable!("matched task-token operation"),
    };
    internal[field] = request;
    Ok(internal)
}

fn prepare_by_id_task_request(
    operation: WorkflowOperation,
    request: Value,
    domain_id: String,
) -> Result<Value, CadenceError> {
    let token = cadence_api::tasktoken::TaskToken {
        domain_id,
        workflow_id: request_string_any(&request, &["workflowID", "workflowId"]),
        run_id: request_string_any(&request, &["runID", "runId"]),
        activity_id: request_string_any(&request, &["activityID", "activityId"]),
        // Go: ScheduleID is constants.EmptyEventID so History resolves by ActivityID.
        schedule_id: -23,
        ..Default::default()
    };
    let token_bytes = cadence_api::tasktoken::JsonTaskTokenSerializer::serialize(&token)
        .map_err(|error| CadenceError::Unknown(error.to_string()))?;
    let mut token_request = serde_json::to_value(EncodedTaskTokenRequest {
        task_token: &token_bytes,
    })
    .map_err(|error| CadenceError::Unknown(error.to_string()))?;
    let fields: &[&str] = match operation {
        WorkflowOperation::RecordActivityTaskHeartbeatByID => &["details", "identity"],
        WorkflowOperation::RespondActivityTaskCompletedByID => &["result", "identity"],
        WorkflowOperation::RespondActivityTaskFailedByID => &[
            "reason",
            "details",
            "identity",
            "failureOptions",
            "heartbeatDetails",
        ],
        WorkflowOperation::RespondActivityTaskCanceledByID => &["details", "identity"],
        _ => unreachable!("matched activity-by-ID operation"),
    };
    for field in fields {
        if let Some(value) = request.get(field) {
            token_request[field] = value.clone();
        }
    }
    prepare_task_token_request(operation, token_request)
}

fn request_string_any(request: &Value, fields: &[&str]) -> String {
    fields
        .iter()
        .map(|f| request_string(request, f))
        .find(|v| !v.is_empty())
        .unwrap_or_default()
}

fn request_string(request: &Value, field: &str) -> String {
    request
        .get(field)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned()
}

fn parse_request<T: serde::de::DeserializeOwned>(value: Value) -> Result<T, CadenceError> {
    serde_json::from_value(value)
        .map_err(|error| CadenceError::BadRequest(BadRequestError::new(error.to_string())))
}

fn set_i32_field(value: &mut Value, field: &str, number: i32) {
    if let Some(object) = value.as_object_mut() {
        object.insert(field.to_owned(), Value::from(number));
    }
}

/// Match the generated Go rate-limit wrapper's preflight checks. The quota
/// policy itself is injected by the production decorator; these request
/// checks run before that policy and before the workflow handler.
fn validate_ratelimit_wrapper_request(
    operation: WorkflowOperation,
    request: &Value,
) -> Result<(), CadenceError> {
    let Some(rule) = crate::wrappers::ratelimited::operation_rule(operation.name()) else {
        return Ok(());
    };
    if request.is_null() {
        return Err(cadence_api::validation::err_request_not_set().into());
    }
    use crate::wrappers::ratelimited::RequestClass;
    if rule.class != RequestClass::Worker {
        let domain = if matches!(
            operation,
            WorkflowOperation::StartWorkflowExecutionAsync
                | WorkflowOperation::SignalWithStartWorkflowExecutionAsync
        ) {
            request.get("request").unwrap_or(request)
        } else {
            request
        };
        if domain
            .get("domain")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .is_empty()
        {
            return Err(cadence_api::validation::err_domain_not_set().into());
        }
        return Ok(());
    }

    match operation {
        WorkflowOperation::ResetStickyTaskList
        | WorkflowOperation::RecordActivityTaskHeartbeatByID
        | WorkflowOperation::RespondActivityTaskCanceledByID
        | WorkflowOperation::RespondActivityTaskCompletedByID
        | WorkflowOperation::RespondActivityTaskFailedByID => {
            if request
                .get("domain")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .is_empty()
            {
                return Err(cadence_api::validation::err_domain_not_set().into());
            }
        }
        _ if request.get("taskToken").is_none_or(Value::is_null) => {
            return Err(CadenceError::BadRequest(BadRequestError::new(
                "Task token not set on request.",
            )));
        }
        _ => {}
    }
    Ok(())
}

fn workflow_payload_sizes(
    operation: WorkflowOperation,
    request: &Value,
) -> Result<Vec<usize>, CadenceError> {
    let invalid = |error: serde_json::Error| {
        CadenceError::BadRequest(BadRequestError::new(error.to_string()))
    };
    let sizes = match operation {
        WorkflowOperation::QueryWorkflow => {
            let request: tasks::QueryWorkflowRequest =
                serde_json::from_value(request.clone()).map_err(invalid)?;
            vec![request
                .query
                .as_ref()
                .map_or(0, |query| query.query_args.len())]
        }
        WorkflowOperation::SignalWorkflowExecution => {
            let request: cadence_api::types::SignalWorkflowExecutionRequest =
                serde_json::from_value(request.clone()).map_err(invalid)?;
            vec![request.input.len()]
        }
        WorkflowOperation::StartWorkflowExecution => {
            vec![
                base64_json_field_size(request, "input")?
                    + memo_json_payload_size(request.get("memo"))?,
            ]
        }
        WorkflowOperation::SignalWithStartWorkflowExecution => {
            vec![
                base64_json_field_size(request, "signalInput")?,
                base64_json_field_size(request, "input")?
                    + memo_json_payload_size(request.get("memo"))?,
            ]
        }
        _ => return Ok(Vec::new()),
    };
    Ok(sizes)
}

/// Count bytes represented by an already validated Go-compatible JSON []byte
/// base64 string without allocating a decoded Vec. Start validation runs before
/// this check, so the string has already passed the API's STANDARD decoder.
fn base64_json_field_size(request: &Value, field: &str) -> Result<usize, CadenceError> {
    let Some(value) = request.get(field) else {
        return Ok(0);
    };
    if value.is_null() {
        return Ok(0);
    }
    let encoded = value.as_str().ok_or_else(|| {
        CadenceError::BadRequest(BadRequestError::new(format!("invalid type for {field}")))
    })?;
    decoded_base64_size(encoded).ok_or_else(|| {
        CadenceError::BadRequest(BadRequestError::new(format!("invalid base64 for {field}")))
    })
}

fn memo_json_payload_size(memo: Option<&Value>) -> Result<usize, CadenceError> {
    let Some(fields) = memo.and_then(|memo| memo.get("fields")) else {
        return Ok(0);
    };
    let Some(fields) = fields.as_object() else {
        return Ok(0);
    };
    let bytes = fields.iter().try_fold(0usize, |sum, (key, value)| {
        let encoded = value.as_str().ok_or_else(|| {
            CadenceError::BadRequest(BadRequestError::new("invalid memo field"))
        })?;
        let size = decoded_base64_size(encoded).ok_or_else(|| {
            CadenceError::BadRequest(BadRequestError::new("invalid base64 memo field"))
        })?;
        Ok::<_, CadenceError>(sum + key.len() + size)
    })?;
    Ok(bytes + 48)
}

fn decoded_base64_size(encoded: &str) -> Option<usize> {
    let bytes = encoded.as_bytes();
    if bytes.len() % 4 != 0 {
        return None;
    }
    let padding = bytes
        .iter()
        .rev()
        .take_while(|&&byte| byte == b'=')
        .count();
    if padding > 2
        || bytes[..bytes.len().saturating_sub(padding)]
            .iter()
            .any(|byte| !byte.is_ascii_alphanumeric() && *byte != b'+' && *byte != b'/')
    {
        return None;
    }
    Some(bytes.len() / 4 * 3 - padding)
}

fn activity_blob_payload_field(operation: WorkflowOperation) -> Option<&'static str> {
    match operation {
        WorkflowOperation::RecordActivityTaskHeartbeat
        | WorkflowOperation::RecordActivityTaskHeartbeatByID => Some("details"),
        WorkflowOperation::RespondActivityTaskCompleted
        | WorkflowOperation::RespondActivityTaskCompletedByID => Some("result"),
        WorkflowOperation::RespondActivityTaskFailed
        | WorkflowOperation::RespondActivityTaskFailedByID
        | WorkflowOperation::RespondActivityTaskCanceled
        | WorkflowOperation::RespondActivityTaskCanceledByID => Some("details"),
        _ => None,
    }
}

/// Copy the public activity poll fields explicitly, matching Go's
/// `WorkflowHandler.PollForActivityTask`. In particular, do not leak Matching
/// only fields through the public Frontend API response.
fn shape_activity_poll_response(matching_response: Value) -> Value {
    let fields = [
        "taskToken",
        "workflowExecution",
        "activityID",
        // The Rust API types serialize this field as `activityId`.
        "activityId",
        "activityType",
        "input",
        "scheduledTimestamp",
        "scheduleToCloseTimeoutSeconds",
        "startedTimestamp",
        "startToCloseTimeoutSeconds",
        "heartbeatTimeoutSeconds",
        "attempt",
        "scheduledTimestampOfThisAttempt",
        "heartbeatDetails",
        "workflowType",
        "workflowDomain",
        "header",
        "autoConfigHint",
    ];
    let mut response = serde_json::Map::new();
    for field in fields {
        if let Some(value) = matching_response.get(field) {
            response.insert(field.to_owned(), value.clone());
        }
    }
    Value::Object(response)
}

/// Go's decision poll response is empty when Matching has no workflow
/// execution. `autoConfigHint` is the sole Matching field retained in that
/// case; the full task response includes only the public Workflow API fields.
fn shape_decision_poll_response(mut matching_response: Value) -> Value {
    if matching_response
        .get("workflowExecution")
        .is_none_or(Value::is_null)
    {
        return matching_response
            .get("autoConfigHint")
            .filter(|value| !value.is_null())
            .map(|hint| serde_json::json!({"autoConfigHint": hint}))
            .unwrap_or_else(|| serde_json::json!({}));
    }

    if let Value::Object(fields) = &mut matching_response {
        fields.retain(|key, _| {
            matches!(
                key.as_str(),
                "taskToken"
                    | "workflowExecution"
                    | "workflowType"
                    | "previousStartedEventID"
                    | "startedEventID"
                    | "previousStartedEventId"
                    | "startedEventId"
                    | "nextEventId"
                    | "query"
                    | "backlogCountHint"
                    | "attempt"
                    | "history"
                    | "nextPageToken"
                    | "workflowExecutionTaskList"
                    | "scheduledTimestamp"
                    | "startedTimestamp"
                    | "queries"
                    | "nextEventID"
                    | "totalHistoryBytes"
                    | "autoConfigHint"
            )
        });
    }
    matching_response
}

fn activity_backend_request_field(operation: WorkflowOperation) -> &'static str {
    match operation {
        WorkflowOperation::RecordActivityTaskHeartbeat
        | WorkflowOperation::RecordActivityTaskHeartbeatByID => "heartbeatRequest",
        WorkflowOperation::RespondActivityTaskCompleted
        | WorkflowOperation::RespondActivityTaskCompletedByID => "completeRequest",
        WorkflowOperation::RespondActivityTaskFailed
        | WorkflowOperation::RespondActivityTaskFailedByID => "failedRequest",
        WorkflowOperation::RespondActivityTaskCanceled
        | WorkflowOperation::RespondActivityTaskCanceledByID => "cancelRequest",
        _ => unreachable!("not an activity response operation"),
    }
}

fn request_bytes(request: &Value, field: &str) -> Result<Vec<u8>, CadenceError> {
    let Some(value) = request.get(field).filter(|value| !value.is_null()) else {
        return Ok(Vec::new());
    };
    serde_json::from_value::<EncodedTaskToken>(serde_json::json!({"taskToken": value}))
        .map(|encoded| encoded.task_token)
        .map_err(|error| CadenceError::BadRequest(BadRequestError::new(error.to_string())))
}

fn workflow_payload_execution(request: &Value) -> (String, String) {
    let execution = request
        .get("workflowExecution")
        .or_else(|| request.get("execution"));
    let workflow_id = request
        .get("workflowId")
        .or_else(|| execution.and_then(|execution| execution.get("workflowId")))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let run_id = execution
        .and_then(|execution| execution.get("runId"))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    (workflow_id, run_id)
}

fn validate_domain(request: &Value) -> Result<(), CadenceError> {
    if request.is_null() {
        return Err(cadence_api::validation::err_request_not_set().into());
    }
    if request
        .get("domain")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .is_empty()
    {
        return Err(cadence_api::validation::err_domain_not_set().into());
    }
    Ok(())
}

fn validate_long_poll_deadline(deadline: Option<std::time::Instant>) -> Result<(), CadenceError> {
    let Some(deadline) = deadline else {
        return Err(CadenceError::BadRequest(BadRequestError::new(
            "Context timeout is not set.",
        )));
    };
    if deadline.saturating_duration_since(std::time::Instant::now())
        < std::time::Duration::from_secs(2)
    {
        return Err(CadenceError::BadRequest(BadRequestError::new(
            "Context timeout is too short.",
        )));
    }
    Ok(())
}

fn isolation_group_wait_deadline(
    deadline: Option<std::time::Instant>,
) -> Option<std::time::Instant> {
    let deadline = deadline?;
    let now = std::time::Instant::now();
    let remaining = deadline.saturating_duration_since(now);
    // Match Go's context timeout tailroom calculation without converting the
    // full duration to a potentially overflowing Duration multiplication.
    let tailroom_nanos = remaining.as_nanos().saturating_add(19) / 20;
    let tailroom = std::time::Duration::from_nanos(tailroom_nanos.min(u64::MAX as u128) as u64);
    deadline.checked_sub(tailroom).or(Some(now))
}

fn check_live_history_token(
    request: &cadence_api::service_types::GetWorkflowExecutionHistoryRequest,
) -> Result<(), CadenceError> {
    if request.next_page_token.is_empty() {
        return Ok(());
    }
    let token =
        crate::handler_workflow_history::deserialize_history_token(&request.next_page_token)
            .map_err(|_| {
                CadenceError::BadRequest(BadRequestError::new("Invalid NextPageToken."))
            })?;
    crate::handler_workflow_history::validate_history_run_id(
        request
            .execution
            .as_ref()
            .map_or("", |execution| execution.run_id.as_str()),
        &token,
    )?;
    Ok(())
}

fn normalize_archived_execution_times(response: &mut Value) {
    if let Some(executions) = response.get_mut("executions").and_then(Value::as_array_mut) {
        for execution in executions {
            let execution_time = execution
                .get("executionTime")
                .filter(|value| !value.is_null())
                .and_then(Value::as_i64)
                .unwrap_or_default();
            if execution_time == 0 {
                if let Some(start_time) = execution
                    .get("startTime")
                    .filter(|value| !value.is_null())
                    .cloned()
                {
                    execution["executionTime"] = start_time;
                }
            }
        }
    }
}

fn validate_execution_field(request: &Value, field: &str) -> Result<(), CadenceError> {
    let execution = request
        .get(field)
        .cloned()
        .map(serde_json::from_value::<cadence_api::types::WorkflowExecution>)
        .transpose()
        .map_err(|error| CadenceError::BadRequest(BadRequestError::new(error.to_string())))?;
    cadence_api::validation::check_execution(execution.as_ref())?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    #[tokio::test]
    async fn respond_query_completed_carries_worker_version_info_from_headers() {
        let caller = CallerMetadata::from_sdk_headers(&HashMap::from([
            ("cadence-client-name".into(), "uber-go".into()),
            ("cadence-client-feature-version".into(), "1.7.0".into()),
        ]));
        let token = cadence_api::tasktoken::QueryTaskToken {
            domain_id: "domain-uuid".into(),
            task_list: "sticky".into(),
            task_id: "query".into(),
            ..Default::default()
        };
        let request = tasks::RespondQueryTaskCompletedRequest {
            task_token: cadence_api::tasktoken::JsonTaskTokenSerializer::serialize_query_token(
                &token,
            )
            .unwrap(),
            worker_version_info: Some(cadence_api::types::WorkerVersionInfo {
                impl_: "ignored".into(),
                feature_version: "0.0.0".into(),
            }),
            ..Default::default()
        };
        let handler = Handler::new(CapturingBackend::default());
        handler
            .dispatch_with_metadata(
                "RespondQueryTaskCompleted",
                serde_json::to_value(request).unwrap(),
                &caller,
            )
            .await
            .unwrap();
        let calls = handler.backend.0.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, WorkflowOperation::RespondQueryTaskCompleted);
        assert_eq!(
            calls[0].1["completedRequest"]["workerVersionInfo"],
            serde_json::json!({"impl": "uber-go", "featureVersion": "1.7.0"})
        );
    }

    #[derive(Default)]
    struct RecordingMetrics {
        requests: Mutex<Vec<String>>,
        counters: Mutex<Vec<crate::wrappers::metered::Counter>>,
        operations: Mutex<Vec<(String, Vec<crate::wrappers::metered::MetricTag>)>>,
        latency_samples: Mutex<Vec<String>>,
    }

    impl crate::wrappers::metered::Metrics for RecordingMetrics {
        fn increment(&self, counter: crate::wrappers::metered::Counter) {
            self.counters.lock().unwrap().push(counter);
        }

        fn increment_requests(&self, operation: &str) {
            self.requests.lock().unwrap().push(operation.to_owned());
        }

        fn record_operation(
            &self,
            operation: &str,
            _: std::time::Duration,
            tags: &[crate::wrappers::metered::MetricTag],
        ) {
            self.operations
                .lock()
                .unwrap()
                .push((operation.to_owned(), tags.to_vec()));
        }

        fn record_latency_histogram(&self, operation: &str, _: std::time::Duration) {
            self.latency_samples
                .lock()
                .unwrap()
                .push(operation.to_owned());
        }
    }

    #[derive(Default)]
    struct FakeBackend(Mutex<Vec<WorkflowOperation>>);

    #[derive(Default)]
    struct CapturingBackend(Mutex<Vec<(WorkflowOperation, Value)>>);

    #[derive(Default)]
    struct RestartBackend(Mutex<Vec<(WorkflowOperation, Value)>>);

    struct AlreadyStartedBackend;

    #[derive(Default)]
    struct RecordingAsyncPublisher(Mutex<Vec<crate::handler_workflow_async::AsyncWorkflowMessage>>);

    #[derive(Default)]
    struct RecordingPollCanceller {
        calls: Mutex<Vec<(Value, Option<String>)>>,
        called: tokio::sync::Notify,
    }

    #[derive(Default)]
    struct RejectPollAdmission(Mutex<Vec<(String, String, String, bool)>>);

    #[derive(Default)]
    struct RejectPollIsolationWait(Mutex<Vec<(String, String)>>);

    struct FailingPollIsolationWait;

    impl PollIsolationGroupWaiter for RejectPollIsolationWait {
        fn wait_until_healthy<'a>(
            &'a self,
            domain: &'a str,
            isolation_group: &'a str,
            _: Option<std::time::Instant>,
        ) -> Pin<Box<dyn Future<Output = Result<bool, CadenceError>> + Send + 'a>> {
            self.0
                .lock()
                .unwrap()
                .push((domain.to_owned(), isolation_group.to_owned()));
            Box::pin(async { Ok(false) })
        }
    }

    impl PollIsolationGroupWaiter for FailingPollIsolationWait {
        fn wait_until_healthy<'a>(
            &'a self,
            _: &'a str,
            _: &'a str,
            _: Option<std::time::Instant>,
        ) -> Pin<Box<dyn Future<Output = Result<bool, CadenceError>> + Send + 'a>> {
            Box::pin(async { Err(CadenceError::Unknown("isolation state unavailable".into())) })
        }
    }

    impl PollAdmissionPolicy for RejectPollAdmission {
        fn admit<'a>(
            &'a self,
            domain: &'a str,
            isolation_group: &'a str,
            binary_checksum: &'a str,
            decision_poll: bool,
        ) -> Pin<Box<dyn Future<Output = Result<(), CadenceError>> + Send + 'a>> {
            self.0.lock().unwrap().push((
                domain.to_owned(),
                isolation_group.to_owned(),
                binary_checksum.to_owned(),
                decision_poll,
            ));
            Box::pin(async {
                Err(CadenceError::BadRequest(BadRequestError::new(
                    "binary bad-build already marked as bad deployment",
                )))
            })
        }
    }

    impl OutstandingPollCanceller for RecordingPollCanceller {
        fn cancel_poll<'a>(
            &'a self,
            request: Value,
            target_cluster: Option<String>,
        ) -> WorkflowFuture<'a> {
            Box::pin(async move {
                self.calls.lock().unwrap().push((request, target_cluster));
                self.called.notify_one();
                Ok(Value::Null)
            })
        }
    }

    impl AsyncWorkflowPublisher for RecordingAsyncPublisher {
        fn publish<'a>(
            &'a self,
            message: crate::handler_workflow_async::AsyncWorkflowMessage,
        ) -> WorkflowFuture<'a> {
            self.0.lock().unwrap().push(message);
            Box::pin(async { Ok(Value::Null) })
        }
    }

    impl WorkflowBackend for CapturingBackend {
        fn invoke<'a>(
            &'a self,
            operation: WorkflowOperation,
            request: Value,
        ) -> WorkflowFuture<'a> {
            Box::pin(async move {
                self.0.lock().unwrap().push((operation, request));
                Ok(Value::Null)
            })
        }
    }

    impl WorkflowBackend for AlreadyStartedBackend {
        fn invoke<'a>(&'a self, _: WorkflowOperation, _: Value) -> WorkflowFuture<'a> {
            Box::pin(async {
                Err(CadenceError::WorkflowAlreadyStarted(
                    cadence_api::errors::WorkflowExecutionAlreadyStartedError {
                        run_id: "diagnostic-run-existing".into(),
                        ..Default::default()
                    },
                ))
            })
        }
    }

    impl WorkflowBackend for RestartBackend {
        fn invoke<'a>(
            &'a self,
            operation: WorkflowOperation,
            request: Value,
        ) -> WorkflowFuture<'a> {
            Box::pin(async move {
                self.0.lock().unwrap().push((operation, request));
                match operation {
                    WorkflowOperation::GetWorkflowExecutionHistory => Ok(serde_json::json!({
                        "history": {"events": [{
                            "workflowExecutionStartedEventAttributes": {
                                "workflowType": {"name": "Order"},
                                "taskList": {"name": "orders", "kind": 0},
                                "input": "AQI=",
                                "executionStartToCloseTimeoutSeconds": 3600,
                                "taskStartToCloseTimeoutSeconds": 10,
                                "cronSchedule": "0 * * * *",
                                "retryPolicy": {"initialIntervalInSeconds": 5},
                                "jitterStartSeconds": 7,
                                "header": {"fields": {"trace": "AQ=="}},
                                "memo": {"fields": {"key": "dmFsdWU="}},
                                "searchAttributes": {"indexedFields": {"Keyword": "dmFsdWU="}},
                                "cronOverlapPolicy": 1,
                                "activeClusterSelectionPolicy": 0
                            }
                        }]}
                    })),
                    WorkflowOperation::StartWorkflowExecution => {
                        Ok(serde_json::json!({"runID": "new-run"}))
                    }
                    _ => Ok(Value::Null),
                }
            })
        }
    }

    struct StaticDomainLookup;

    #[derive(Default)]
    struct RecordingArchivedVisibilityReader(Mutex<Vec<Value>>);

    impl ArchivedVisibilityReader for RecordingArchivedVisibilityReader {
        fn list_archived<'a>(&'a self, request: Value) -> WorkflowFuture<'a> {
            self.0.lock().unwrap().push(request);
            Box::pin(async {
                Ok(serde_json::json!({
                    "executions": [{"startTime": 123, "executionTime": 0}],
                    "nextPageToken": "AQI="
                }))
            })
        }
    }

    #[derive(Default)]
    struct RecordingArchivedHistoryReader(Mutex<Vec<(String, Value)>>);

    impl ArchivedHistoryReader for RecordingArchivedHistoryReader {
        fn get_if_archived<'a>(
            &'a self,
            domain_id: String,
            request: Value,
        ) -> Pin<Box<dyn Future<Output = Result<Option<Value>, CadenceError>> + Send + 'a>>
        {
            self.0.lock().unwrap().push((domain_id, request));
            Box::pin(async {
                Ok(Some(serde_json::json!({
                    "history": {"events": []},
                    "nextPageToken": null,
                    "archived": true
                })))
            })
        }
    }

    struct DrainedIsolationGroup;

    struct SmallQueryBlobLimit;

    impl WorkflowBlobSizePolicy for SmallQueryBlobLimit {
        fn error_limit(&self, _: &str) -> usize {
            2
        }
    }

    #[derive(Default)]
    struct RecordingBlobSizePolicy(Mutex<Vec<WorkflowBlobSizeMeasurement>>);

    impl WorkflowBlobSizePolicy for RecordingBlobSizePolicy {
        fn error_limit(&self, _: &str) -> usize {
            5
        }

        fn warning_limit(&self, _: &str) -> usize {
            2
        }

        fn observe(&self, measurement: WorkflowBlobSizeMeasurement) {
            self.0.lock().unwrap().push(measurement);
        }
    }

    impl IsolationGroupState for DrainedIsolationGroup {
        fn is_drained(&self, _: &str, _: &str) -> Result<bool, String> {
            Ok(true)
        }
    }

    impl WorkflowDomainLookup for StaticDomainLookup {
        fn domain_id(&self, domain: &str) -> Result<String, CadenceError> {
            Ok(format!("uuid:{domain}"))
        }

        fn domain_name(&self, domain_id: &str) -> Result<Option<String>, CadenceError> {
            Ok(domain_id.strip_prefix("uuid:").map(str::to_owned))
        }
    }

    struct FailingBackend(&'static str);

    impl WorkflowBackend for FailingBackend {
        fn invoke<'a>(
            &'a self,
            _: WorkflowOperation,
            _: Value,
        ) -> Pin<Box<dyn Future<Output = Result<Value, CadenceError>> + Send + 'a>> {
            Box::pin(async move { Err(CadenceError::Unknown(self.0.to_owned())) })
        }
    }

    #[derive(Default)]
    struct RedirectBackend(Mutex<Vec<Option<String>>>);

    impl WorkflowBackend for RedirectBackend {
        fn invoke<'a>(&'a self, _: WorkflowOperation, _: Value) -> WorkflowFuture<'a> {
            Box::pin(async { Ok(Value::Null) })
        }

        fn invoke_on_cluster<'a>(
            &'a self,
            _: WorkflowOperation,
            _: Value,
            target_cluster: Option<String>,
        ) -> WorkflowFuture<'a> {
            Box::pin(async move {
                self.0.lock().unwrap().push(target_cluster);
                Ok(Value::Null)
            })
        }
    }

    struct ForwardToCluster(&'static str);

    impl RequestRedirector for ForwardToCluster {
        fn invoke<'a>(
            &'a self,
            _: WorkflowOperation,
            _: &'a Value,
            mut next: WorkflowNext<'a>,
        ) -> WorkflowFuture<'a> {
            let target = self.0.to_owned();
            Box::pin(async move { next(Some(target)).await })
        }
    }

    #[derive(serde::Serialize)]
    struct EncodedHistoryToken {
        #[serde(
            rename = "nextPageToken",
            serialize_with = "cadence_api::b64::serialize_bytes"
        )]
        next_page_token: Vec<u8>,
    }

    impl WorkflowBackend for FakeBackend {
        fn invoke<'a>(
            &'a self,
            operation: WorkflowOperation,
            request: Value,
        ) -> Pin<Box<dyn Future<Output = Result<Value, CadenceError>> + Send + 'a>> {
            Box::pin(async move {
                self.0.lock().unwrap().push(operation);
                Ok(request)
            })
        }
    }

    #[derive(Default)]
    struct RecordingAuthorization(Mutex<Vec<String>>);

    impl RequestAuthorization for RecordingAuthorization {
        fn authorize(&self, operation: &str, _: &Value, actor: &str) -> Result<(), CadenceError> {
            self.0.lock().unwrap().push(format!("{operation}:{actor}"));
            Ok(())
        }
    }

    #[derive(Default)]
    struct DenyRateLimit(Mutex<Vec<String>>);

    impl RequestRateLimit for DenyRateLimit {
        fn allow(&self, operation: &str, _: &Value) -> Result<(), CadenceError> {
            self.0.lock().unwrap().push(operation.to_owned());
            Err(CadenceError::ServiceBusy(
                cadence_api::errors::ServiceBusyError::new("limited"),
            ))
        }
    }

    #[derive(Default)]
    struct RecordingVersionCheck(Mutex<Vec<(String, String)>>);

    impl crate::wrappers::versioncheck::VersionChecker for RecordingVersionCheck {
        fn client_supported(
            &self,
            _: bool,
            client_impl: &str,
            feature_version: &str,
        ) -> Result<(), cadence_api::errors::ClientVersionNotSupportedError> {
            self.0
                .lock()
                .unwrap()
                .push((client_impl.to_owned(), feature_version.to_owned()));
            Ok(())
        }
    }

    #[derive(Default)]
    struct RecordingVisibilityQuery(Mutex<Vec<String>>);

    impl VisibilityQueryValidator for RecordingVisibilityQuery {
        fn validate_query(&self, query: &str) -> Result<String, CadenceError> {
            self.0.lock().unwrap().push(query.to_owned());
            Ok(format!("validated:{query}"))
        }
    }

    struct DisabledVisibilityFilters(&'static str);

    impl VisibilityFilterPolicy for DisabledVisibilityFilters {
        fn filters_disabled(&self, domain: &str) -> bool {
            domain == self.0
        }
    }

    struct FixedDecisionLimit(i64);

    impl DecisionResultLimitPolicy for FixedDecisionLimit {
        fn decision_result_count_limit(&self, _domain: &str) -> i64 {
            self.0
        }
    }

    #[tokio::test]
    async fn decision_result_count_limit_rejects_like_go() {
        let token = cadence_api::tasktoken::JsonTaskTokenSerializer::serialize(
            &cadence_api::tasktoken::TaskToken {
                domain_id: "uuid:shop".into(),
                workflow_id: "order-1".into(),
                run_id: "run-1".into(),
                ..Default::default()
            },
        )
        .unwrap();
        let body = serde_json::json!({
            "taskToken": cadence_api::b64::encode_bytes(&token),
            "identity": "w",
            "decisions": [{}, {}],
        });
        let handler = Handler::new(CapturingBackend::default())
            .with_domain_lookup(Arc::new(StaticDomainLookup))
            .with_decision_result_limit_policy(Arc::new(FixedDecisionLimit(1)));
        let err = handler
            .dispatch("RespondDecisionTaskCompleted", body.clone())
            .await
            .unwrap_err();
        assert!(err
            .to_string()
            .contains("Decision result count exceeds limit."));
        assert!(handler.backend.0.lock().unwrap().is_empty());
        let handler = Handler::new(CapturingBackend::default())
            .with_domain_lookup(Arc::new(StaticDomainLookup))
            .with_decision_result_limit_policy(Arc::new(FixedDecisionLimit(0)));
        handler
            .dispatch("RespondDecisionTaskCompleted", body)
            .await
            .unwrap();
    }

    struct DomainHistoryPageSize;

    impl HistoryPageSizePolicy for DomainHistoryPageSize {
        fn maximum_page_size(&self, domain: &str) -> i32 {
            if domain == "shop" {
                350
            } else {
                125
            }
        }
    }

    struct DisabledWorkflowQueries(&'static str);

    impl WorkflowQueryPolicy for DisabledWorkflowQueries {
        fn query_disallowed(&self, domain: &str) -> bool {
            domain == self.0
        }
    }

    struct StaticSearchAttributes;

    impl SearchAttributeProvider for StaticSearchAttributes {
        fn valid_search_attributes(&self) -> HashMap<String, cadence_api::enums::IndexedValueType> {
            HashMap::from([(
                "CustomKeywordField".to_owned(),
                cadence_api::enums::IndexedValueType::Keyword,
            )])
        }
    }

    #[test]
    fn operation_names_round_trip_and_include_list_tasklist_surface() {
        assert_eq!(WorkflowOperation::ALL.len(), 46);
        for operation in WorkflowOperation::ALL {
            assert_eq!(
                WorkflowOperation::from_name(operation.name()),
                Some(*operation)
            );
        }
        assert!(WorkflowOperation::from_name("CountWorkflowExecutions").is_some());
        assert!(WorkflowOperation::from_name("ScanWorkflowExecutions").is_some());
        assert!(WorkflowOperation::from_name("GetTaskListsByDomain").is_some());
    }

    #[tokio::test]
    async fn dispatch_preserves_request_and_backend_errors() {
        let backend = FakeBackend::default();
        let handler = Handler::new(backend);
        let request = serde_json::json!({
            "domain": "sample",
            "workflowId": "wf",
            "workflowType": {"name": "type"},
            "taskList": {"name": "tasks"},
            "requestId": "550e8400-e29b-41d4-a716-446655440000",
            "executionStartToCloseTimeoutSeconds": 60,
            "taskStartToCloseTimeoutSeconds": 10,
            "futureSdkField": "preserved"
        });
        assert_eq!(
            handler
                .dispatch("StartWorkflowExecution", request.clone())
                .await
                .unwrap(),
            request
        );
        assert_eq!(
            handler.backend.0.lock().unwrap().as_slice(),
            &[WorkflowOperation::StartWorkflowExecution]
        );
        assert!(handler.dispatch("NotAnApi", Value::Null).await.is_err());
    }

    #[tokio::test]
    async fn archived_visibility_uses_domain_uuid_and_go_execution_time_fallback() {
        let reader = Arc::new(RecordingArchivedVisibilityReader::default());
        let handler = Handler::new(FakeBackend::default())
            .with_domain_lookup(Arc::new(StaticDomainLookup))
            .with_archived_visibility_reader(reader.clone());
        let response = handler
            .dispatch(
                "ListArchivedWorkflowExecutions",
                serde_json::json!({
                    "domain": "archive-domain",
                    "pageSize": 23,
                    "nextPageToken": "AQID",
                    "query": "WorkflowType = 'sample'"
                }),
            )
            .await
            .unwrap();
        assert_eq!(
            reader.0.lock().unwrap().as_slice(),
            &[serde_json::json!({
                "domainUUID": "uuid:archive-domain",
                "pageSize": 23,
                "nextPageToken": "AQID",
                "query": "WorkflowType = 'sample'"
            })]
        );
        assert_eq!(response["executions"][0]["executionTime"], 123);
        assert_eq!(response["nextPageToken"], "AQI=");
    }

    const ARCHIVE_RUN: &str = "6f1f9a2e-5b6c-4d1e-9c1a-0a1b2c3d4e5f";

    struct ArchiveDomains(crate::archive_readers::DomainArchival);

    impl crate::archive_readers::ArchivalDomainConfig for ArchiveDomains {
        fn archival(
            &self,
            _: &str,
        ) -> Result<crate::archive_readers::DomainArchival, CadenceError> {
            Ok(self.0.clone())
        }
    }

    struct ArchiveProbe(bool);

    impl crate::archive_readers::ExecutionProbe for ArchiveProbe {
        fn exists<'a>(
            &'a self,
            _: &'a str,
            _: &'a str,
            _: &'a str,
        ) -> Pin<Box<dyn Future<Output = Result<bool, CadenceError>> + Send + 'a>> {
            let exists = self.0;
            Box::pin(async move { Ok(exists) })
        }
    }

    fn archive_tmp(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "cadence-handler-archive-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn archive_config(status: &str, read: bool) -> crate::archive_readers::ArchivalConfig {
        crate::archive_readers::ArchivalConfig::new(
            status,
            Arc::new(|| "enabled".to_owned()),
            read,
            Arc::new(|| true),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn handler_lists_archived_visibility_through_real_filestore_reader() {
        use cadence_api::enums::ArchivalStatus;
        let root = archive_tmp("vis");
        let domain_dir = root.join("uuid:archived");
        std::fs::create_dir_all(&domain_dir).unwrap();
        let record = serde_json::json!({"WorkflowID":"wf-a","RunID":"run-a","WorkflowTypeName":"t",
            "StartTimestamp":5,"ExecutionTimestamp":0,"CloseTimestamp":10,
            "CloseStatus":"COMPLETED","HistoryLength":4});
        std::fs::write(
            domain_dir.join(cadence_common::archiver::visibility_filename(10, "run-a")),
            serde_json::to_vec(&record).unwrap(),
        )
        .unwrap();
        let archival = crate::archive_readers::DomainArchival {
            visibility_status: Some(ArchivalStatus::Enabled),
            visibility_uri: format!("file://{}", root.display()),
            ..Default::default()
        };
        let provider = || cadence_common::archiver::ArchiverProvider::new(["filestore".to_owned()]);
        let make = |config, archival| {
            Handler::new(FakeBackend::default())
                .with_domain_lookup(Arc::new(StaticDomainLookup))
                .with_archived_visibility_reader(Arc::new(
                    crate::archive_readers::ArchivedVisibility::new(
                        config,
                        provider(),
                        Arc::new(ArchiveDomains(archival)),
                    ),
                ))
        };
        let request = serde_json::json!({
            "domain": "archived", "pageSize": 10, "query": "WorkflowType = 't'"
        });
        let response = make(archive_config("enabled", true), archival.clone())
            .dispatch("ListArchivedWorkflowExecutions", request.clone())
            .await
            .unwrap();
        assert_eq!(response["executions"][0]["execution"]["workflowId"], "wf-a");
        assert_eq!(response["executions"][0]["closeStatus"], 0);
        // Go falls back to the start time when the archived execution time is zero.
        assert_eq!(response["executions"][0]["executionTime"], 5);
        let err = make(archive_config("disabled", true), archival.clone())
            .dispatch("ListArchivedWorkflowExecutions", request.clone())
            .await
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            "Cluster is not configured for visibility archival"
        );
        let err = make(
            archive_config("enabled", true),
            crate::archive_readers::DomainArchival::default(),
        )
        .dispatch("ListArchivedWorkflowExecutions", request)
        .await
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            "Domain is not configured for visibility archival"
        );
        let _ = std::fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn handler_serves_archived_history_through_real_filestore_reader() {
        use cadence_api::enums::ArchivalStatus;
        let root = archive_tmp("hist");
        let name =
            cadence_common::archiver::history_filename("uuid:archived", "wf-a", ARCHIVE_RUN, 2);
        std::fs::write(
            root.join(name),
            br#"[{"events":[{"eventId":1},{"eventId":2}]},{"events":[{"eventId":3}]}]"#,
        )
        .unwrap();
        let archival = crate::archive_readers::DomainArchival {
            history_status: Some(ArchivalStatus::Enabled),
            history_uri: format!("file://{}", root.display()),
            ..Default::default()
        };
        let make = |exists: bool| {
            Handler::new(CapturingBackend::default())
                .with_domain_lookup(Arc::new(StaticDomainLookup))
                .with_archived_history_reader(Arc::new(
                    crate::archive_readers::ArchivedHistory::new(
                        archive_config("enabled", true),
                        cadence_common::archiver::ArchiverProvider::new(["filestore".to_owned()]),
                        Arc::new(ArchiveDomains(archival.clone())),
                        Arc::new(ArchiveProbe(exists)),
                    ),
                ))
        };
        let request = serde_json::json!({
            "domain": "archived",
            "execution": {"workflowId": "wf-a", "runId": ARCHIVE_RUN},
            "maximumPageSize": 10,
            "waitForNewEvent": false
        });
        let response = make(false)
            .dispatch("GetWorkflowExecutionHistory", request.clone())
            .await
            .unwrap();
        assert_eq!(response["archived"], true);
        assert_eq!(response["history"]["events"].as_array().unwrap().len(), 3);
        // History still knows the execution: the archive is not consulted.
        let live = make(true)
            .dispatch("GetWorkflowExecutionHistory", request)
            .await
            .unwrap();
        assert!(live.get("archived").is_none());
        let _ = std::fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn archived_history_reader_receives_validated_request_and_skip_archival_bypasses_it() {
        let reader = Arc::new(RecordingArchivedHistoryReader::default());
        let handler = Handler::new(CapturingBackend::default())
            .with_domain_lookup(Arc::new(StaticDomainLookup))
            .with_archived_history_reader(reader.clone());
        let request = serde_json::json!({
            "domain": "history-domain",
            "execution": {"workflowId": "workflow-1"},
            "maximumPageSize": 50,
            "waitForNewEvent": false
        });
        let response = handler
            .dispatch("GetWorkflowExecutionHistory", request.clone())
            .await
            .unwrap();
        assert_eq!(response["archived"], true);
        assert_eq!(reader.0.lock().unwrap()[0].0, "uuid:history-domain");
        assert_eq!(reader.0.lock().unwrap()[0].1["maximumPageSize"], 50);

        let response = handler
            .dispatch(
                "GetWorkflowExecutionHistory",
                serde_json::json!({
                    "domain": "history-domain",
                    "execution": {"workflowId": "workflow-1"},
                    "maximumPageSize": 50,
                    "waitForNewEvent": false,
                    "skipArchival": true
                }),
            )
            .await
            .unwrap();
        assert_eq!(response, Value::Null);
        assert_eq!(reader.0.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn archived_history_continuation_token_is_not_validated_as_live_token() {
        let reader = Arc::new(RecordingArchivedHistoryReader::default());
        let handler = Handler::new(CapturingBackend::default())
            .with_domain_lookup(Arc::new(StaticDomainLookup))
            .with_archived_history_reader(reader.clone());
        let response = handler
            .dispatch(
                "GetWorkflowExecutionHistory",
                serde_json::json!({
                    "domain": "history-domain",
                    "execution": {"workflowId": "workflow-1", "runId": "00000000-0000-0000-0000-000000000001"},
                    "nextPageToken": "AQID"
                }),
            )
            .await
            .unwrap();
        assert_eq!(response["archived"], true);
        assert_eq!(reader.0.lock().unwrap()[0].1["nextPageToken"], "AQID");
    }

    #[test]
    fn persistence_domain_lookup_preserves_cached_domain_uuid() {
        let manager = Arc::new(cadence_persistence::InMemoryDomainStore::new());
        manager
            .create(
                cadence_api::types::DomainInfo {
                    name: "cached-domain".into(),
                    uuid: "cached-domain-uuid".into(),
                    ..Default::default()
                },
                Default::default(),
                Default::default(),
                false,
            )
            .unwrap();
        let lookup = PersistenceWorkflowDomainLookup::new(manager);
        assert_eq!(
            lookup.domain_id("cached-domain").unwrap(),
            "cached-domain-uuid"
        );
        assert_eq!(
            lookup.domain_name("cached-domain-uuid").unwrap(),
            Some("cached-domain".into())
        );
        assert!(matches!(
            lookup.domain_id("missing"),
            Err(CadenceError::EntityNotExists(_))
        ));
        assert!(matches!(
            lookup.domain_name("missing-uuid"),
            Err(CadenceError::EntityNotExists(_))
        ));
    }

    #[tokio::test]
    async fn stop_rejects_workflow_calls_but_keeps_health_available() {
        let handler = Handler::new(FakeBackend::default());
        handler.stop();

        let error = handler
            .dispatch(
                "StartWorkflowExecution",
                serde_json::json!({"domain":"shop"}),
            )
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "cadence internal error, msg: Shutting down"
        );

        assert!(
            handler
                .dispatch("Health", serde_json::Value::Null)
                .await
                .unwrap()["ok"]
                .as_bool()
                == Some(false)
        );
        assert!(handler.backend.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn cluster_info_matches_go_constants_and_remains_available_while_stopping() {
        let handler = Handler::new(FakeBackend::default());
        handler.stop();
        assert_eq!(
            handler
                .dispatch("GetClusterInfo", Value::Null)
                .await
                .unwrap(),
            serde_json::json!({
                "supportedClientVersions": {
                    "goSdk": "1.7.0",
                    "javaSdk": "1.5.0"
                }
            })
        );
        assert!(handler.backend.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn search_attributes_uses_local_dynamic_config_provider() {
        let handler = Handler::new(FakeBackend::default())
            .with_search_attribute_provider(Arc::new(StaticSearchAttributes));
        assert_eq!(
            handler
                .dispatch("GetSearchAttributes", Value::Null)
                .await
                .unwrap(),
            serde_json::json!({"keys": {"CustomKeywordField": 1}})
        );
        assert!(handler.backend.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn health_warmup_promotes_only_if_status_stays_warming() {
        let handler = Handler::new(FakeBackend::default());
        handler.start(std::time::Duration::from_millis(1));
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        let health = handler.dispatch("Health", Value::Null).await.unwrap();
        assert_eq!(health["ok"], true);
        assert_eq!(health["msg"], "OK");

        handler.update_health_status(HealthStatus::ShuttingDown);
        handler.start(std::time::Duration::ZERO);
        tokio::task::yield_now().await;
        let health = handler.dispatch("Health", Value::Null).await.unwrap();
        assert_eq!(health["ok"], false);
        assert_eq!(health["msg"], "ShuttingDown");
    }

    #[tokio::test]
    async fn dispatch_runs_go_metered_wrapper_around_validation_and_backend() {
        let metrics = Arc::new(RecordingMetrics::default());
        let handler = Handler::with_metrics(
            FakeBackend::default(),
            crate::request_validator::RequestValidator::default(),
            metrics.clone(),
        );
        let error = handler
            .dispatch("DescribeWorkflowExecution", serde_json::json!({}))
            .await
            .unwrap_err();

        assert_eq!(error.to_string(), "Domain not set on request.");
        assert_eq!(
            *metrics.requests.lock().unwrap(),
            ["DescribeWorkflowExecution"]
        );
        assert_eq!(
            *metrics.counters.lock().unwrap(),
            [crate::wrappers::metered::Counter::BadRequest]
        );
        assert_eq!(
            metrics.operations.lock().unwrap()[0].0,
            "DescribeWorkflowExecution"
        );
        assert_eq!(
            metrics.operations.lock().unwrap()[0].1,
            crate::wrappers::metered::request_tags(
                "DescribeWorkflowExecution",
                &serde_json::json!({})
            )
        );
        assert_eq!(
            *metrics.latency_samples.lock().unwrap(),
            ["DescribeWorkflowExecution"]
        );
    }

    #[tokio::test]
    async fn metered_wrapper_normalizes_uncategorized_backend_errors() {
        let metrics = Arc::new(RecordingMetrics::default());
        let handler = Handler::with_metrics(
            FailingBackend("backend broke"),
            crate::request_validator::RequestValidator::default(),
            metrics.clone(),
        );
        let error = handler
            .dispatch("GetSearchAttributes", Value::Null)
            .await
            .unwrap_err();

        assert!(matches!(error, CadenceError::Internal(_)));
        assert_eq!(
            error.to_string(),
            "cadence internal uncategorized error, msg: backend broke"
        );
        assert_eq!(
            *metrics.counters.lock().unwrap(),
            [crate::wrappers::metered::Counter::Failures]
        );
    }

    #[tokio::test]
    async fn wrapper_order_is_access_then_metered_rate_limit_then_version() {
        let authorization = Arc::new(RecordingAuthorization::default());
        let rate_limit = Arc::new(DenyRateLimit::default());
        let version = Arc::new(RecordingVersionCheck::default());
        let metrics = Arc::new(RecordingMetrics::default());
        let handler = Handler::with_metrics(
            FakeBackend::default(),
            crate::request_validator::RequestValidator::default(),
            metrics.clone(),
        )
        .with_access_control(authorization.clone())
        .with_rate_limit(rate_limit.clone())
        .with_version_check(Arc::new(|| true), version.clone());
        let error = handler
            .dispatch_with_metadata(
                "DescribeWorkflowExecution",
                serde_json::json!({"domain": "shop", "workflowExecution": {"workflowId": "wf"}}),
                &CallerMetadata {
                    actor: "sdk-worker".to_owned(),
                    client_impl: "go-sdk".to_owned(),
                    feature_version: "1.2".to_owned(),
                    isolation_group: String::new(),
                    partition_config: None,
                    original_headers: HashMap::new(),
                    deadline: None,
                    ..Default::default()
                },
            )
            .await
            .unwrap_err();

        assert_eq!(error.to_string(), "limited");
        assert_eq!(
            *authorization.0.lock().unwrap(),
            ["DescribeWorkflowExecution:sdk-worker"]
        );
        assert_eq!(*rate_limit.0.lock().unwrap(), ["DescribeWorkflowExecution"]);
        assert!(version.0.lock().unwrap().is_empty());
        assert!(handler.backend.0.lock().unwrap().is_empty());
        assert_eq!(
            *metrics.requests.lock().unwrap(),
            ["DescribeWorkflowExecution"]
        );
    }

    #[tokio::test]
    async fn access_control_denial_is_outside_metering() {
        struct Deny;
        impl RequestAuthorization for Deny {
            fn authorize(&self, _: &str, _: &Value, _: &str) -> Result<(), CadenceError> {
                Err(CadenceError::AccessDenied(
                    cadence_api::errors::AccessDeniedError::new("Request unauthorized."),
                ))
            }
        }

        let metrics = Arc::new(RecordingMetrics::default());
        let handler = Handler::with_metrics(
            FakeBackend::default(),
            crate::request_validator::RequestValidator::default(),
            metrics.clone(),
        )
        .with_access_control(Arc::new(Deny));
        let error = handler
            .dispatch(
                "StartWorkflowExecution",
                serde_json::json!({"domain": "shop"}),
            )
            .await
            .unwrap_err();

        assert_eq!(error.to_string(), "Request unauthorized.");
        assert!(metrics.requests.lock().unwrap().is_empty());
        assert!(metrics.counters.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn cluster_redirection_wraps_and_selects_the_backend_cluster() {
        let backend = RedirectBackend::default();
        let metrics = Arc::new(RecordingMetrics::default());
        let handler = Handler::with_metrics(
            backend,
            crate::request_validator::RequestValidator::default(),
            metrics.clone(),
        )
        .with_cluster_redirection(Arc::new(ForwardToCluster("cluster-b")));

        handler
            .dispatch("GetSearchAttributes", Value::Null)
            .await
            .unwrap();

        assert_eq!(
            *handler.backend.0.lock().unwrap(),
            [Some("cluster-b".to_owned())]
        );
        assert_eq!(*metrics.requests.lock().unwrap(), ["GetSearchAttributes"]);
    }

    #[tokio::test]
    async fn workflow_start_validates_before_calling_backend() {
        let backend = FakeBackend::default();
        let handler = Handler::new(backend);
        let error = handler
            .dispatch("StartWorkflowExecution", serde_json::json!({"domain": "d"}))
            .await
            .unwrap_err();
        assert!(matches!(error, CadenceError::BadRequest(_)));
        assert!(handler.backend.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn asynchronous_start_validates_embedded_request_before_backend() {
        let backend = FakeBackend::default();
        let handler = Handler::new(backend);
        let error = handler
            .dispatch(
                "StartWorkflowExecutionAsync",
                serde_json::json!({"request": {"domain": "d"}}),
            )
            .await
            .unwrap_err();
        assert!(matches!(error, CadenceError::BadRequest(_)));
        assert!(handler.backend.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn signal_and_describe_validate_in_go_order_before_backend() {
        let handler = Handler::new(FakeBackend::default());
        let missing_domain = handler
            .dispatch("DescribeWorkflowExecution", serde_json::json!({}))
            .await
            .unwrap_err();
        assert_eq!(missing_domain.to_string(), "Domain not set on request.");

        let missing_signal = handler
            .dispatch(
                "SignalWorkflowExecution",
                serde_json::json!({
                    "domain": "shop",
                    "workflowExecution": {"workflowId": "wf"}
                }),
            )
            .await
            .unwrap_err();
        assert_eq!(
            missing_signal.to_string(),
            "SignalName is not set on request."
        );
        assert!(handler.backend.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn query_requires_query_and_query_type_after_execution_validation() {
        let handler = Handler::new(FakeBackend::default());
        let request = serde_json::json!({
            "domain": "shop",
            "execution": {"workflowId": "checkout"}
        });
        assert_eq!(
            handler
                .dispatch("QueryWorkflow", request.clone())
                .await
                .unwrap_err()
                .to_string(),
            "WorkflowQuery is not set on request."
        );
        let request = serde_json::json!({
            "domain": "shop",
            "execution": {"workflowId": "checkout"},
            "query": {"queryArgs": ""}
        });
        assert_eq!(
            handler
                .dispatch("QueryWorkflow", request)
                .await
                .unwrap_err()
                .to_string(),
            "QueryType is not set on request."
        );
        assert!(handler.backend.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn query_domain_policy_runs_after_execution_and_before_query_payload() {
        let handler = Handler::new(CapturingBackend::default())
            .with_workflow_query_policy(Arc::new(DisabledWorkflowQueries("shop")));
        let error = handler
            .dispatch(
                "QueryWorkflow",
                serde_json::json!({
                    "domain": "shop",
                    "execution": {"workflowId": "wf"}
                }),
            )
            .await
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            "Domain is not allowed to query, please contact cadence team to re-enable queries."
        );
        assert!(handler.backend.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn diagnose_requires_complete_execution_before_backend() {
        let handler = Handler::new(FakeBackend::default());
        for execution in [
            serde_json::json!({"workflowId": "checkout"}),
            serde_json::json!({"runId": "run-1"}),
        ] {
            let error = handler
                .dispatch(
                    "DiagnoseWorkflowExecution",
                    serde_json::json!({"domain": "shop", "workflowExecution": execution}),
                )
                .await
                .unwrap_err();
            assert_eq!(error.to_string(), "Execution is not set on request.");
        }
        assert!(handler.backend.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn generated_ratelimit_wrapper_checks_domain_and_worker_token_first() {
        let handler = Handler::new(FakeBackend::default());
        assert_eq!(
            handler
                .dispatch("GetTaskListsByDomain", serde_json::json!({}))
                .await
                .unwrap_err()
                .to_string(),
            "Domain not set on request."
        );
        assert_eq!(
            handler
                .dispatch("RespondActivityTaskCompleted", serde_json::json!({}))
                .await
                .unwrap_err()
                .to_string(),
            "Task token not set on request."
        );
        assert!(handler.backend.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn visibility_validator_defaults_page_size_without_dropping_unknown_fields() {
        let handler = Handler::new(FakeBackend::default());
        let response = handler
            .dispatch(
                "ListWorkflowExecutions",
                serde_json::json!({
                    "domain": "shop",
                    "pageSize": 0,
                    "nextPageToken": "",
                    "query": "WorkflowType='order'",
                    "futureSdkField": "preserved"
                }),
            )
            .await
            .unwrap();
        assert_eq!(response["pageSize"], 1000);
        assert_eq!(response["futureSdkField"], "preserved");
    }

    #[tokio::test]
    async fn visibility_and_task_list_validation_fail_before_backend() {
        let handler = Handler::new(FakeBackend::default());
        let filter_error = handler
            .dispatch(
                "ListOpenWorkflowExecutions",
                serde_json::json!({"domain": "shop"}),
            )
            .await
            .unwrap_err();
        assert_eq!(filter_error.to_string(), "StartTimeFilter is required");

        let task_list_error = handler
            .dispatch(
                "DescribeTaskList",
                serde_json::json!({"domain": "shop", "taskListType": 0}),
            )
            .await
            .unwrap_err();
        assert_eq!(
            task_list_error.to_string(),
            "TaskList is not set on request."
        );
        assert!(handler.backend.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn describe_task_list_builds_go_matching_request_after_domain_lookup() {
        let backend = CapturingBackend::default();
        let handler = Handler::new(backend).with_domain_lookup(Arc::new(StaticDomainLookup));
        handler
            .dispatch(
                "DescribeTaskList",
                serde_json::json!({
                    "domain": "shop",
                    "taskList": {"name": "orders"},
                    "taskListType": 0,
                    "includeTaskListStatus": true
                }),
            )
            .await
            .unwrap();
        let calls = handler.backend.0.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, WorkflowOperation::DescribeTaskList);
        assert_eq!(
            calls[0].1,
            serde_json::json!({
                "domainUUID": "uuid:shop",
                "descRequest": {
                    "domain": "shop",
                    "taskList": {"name": "orders"},
                    "taskListType": 0,
                    "includeTaskListStatus": true
                }
            })
        );
    }

    #[tokio::test]
    async fn describe_workflow_uses_public_execution_field_and_history_envelope() {
        let backend = CapturingBackend::default();
        let handler = Handler::new(backend).with_domain_lookup(Arc::new(StaticDomainLookup));
        handler
            .dispatch(
                "DescribeWorkflowExecution",
                serde_json::json!({
                    "domain": "shop",
                    "execution": {
                        "workflowId": "wf",
                        "runId": "550e8400-e29b-41d4-a716-446655440000"
                    }
                }),
            )
            .await
            .unwrap();
        let calls = handler.backend.0.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(
            calls[0].1,
            serde_json::json!({
                "domainUUID": "uuid:shop",
                "request": {
                    "domain": "shop",
                    "execution": {
                        "workflowId": "wf",
                        "runId": "550e8400-e29b-41d4-a716-446655440000"
                    }
                }
            })
        );
    }

    #[tokio::test]
    async fn workflow_history_operations_build_go_request_envelopes() {
        let backend = CapturingBackend::default();
        let handler = Handler::new(backend).with_domain_lookup(Arc::new(StaticDomainLookup));
        let cases = [
            (
                "SignalWorkflowExecution",
                serde_json::json!({
                    "domain": "shop",
                    "workflowExecution": {"workflowId": "wf"},
                    "signalName": "wake"
                }),
                "signalRequest",
            ),
            (
                "TerminateWorkflowExecution",
                serde_json::json!({
                    "domain": "shop",
                    "workflowExecution": {"workflowId": "wf"}
                }),
                "terminateRequest",
            ),
            (
                "ResetWorkflowExecution",
                serde_json::json!({
                    "domain": "shop",
                    "workflowExecution": {"workflowId": "wf"}
                }),
                "resetRequest",
            ),
            (
                "RequestCancelWorkflowExecution",
                serde_json::json!({
                    "domain": "shop",
                    "workflowExecution": {"workflowId": "wf"}
                }),
                "cancelRequest",
            ),
            (
                "QueryWorkflow",
                serde_json::json!({
                    "domain": "shop",
                    "execution": {"workflowId": "wf"},
                    "query": {"queryType": "status"}
                }),
                "request",
            ),
        ];
        for (operation, request, envelope_field) in cases {
            handler.dispatch(operation, request.clone()).await.unwrap();
            let mut expected = serde_json::json!({"domainUUID": "uuid:shop"});
            expected[envelope_field] = request;
            let calls = handler.backend.0.lock().unwrap();
            assert_eq!(calls.last().unwrap().1, expected, "{operation}");
        }
    }

    #[tokio::test]
    async fn start_workflow_builds_history_request_with_domain_uuid() {
        let backend = CapturingBackend::default();
        let handler = Handler::new(backend).with_domain_lookup(Arc::new(StaticDomainLookup));
        let request = serde_json::json!({
            "domain": "shop",
            "workflowId": "order-1",
            "workflowType": {"name": "Order"},
            "taskList": {"name": "orders"},
            "requestId": "550e8400-e29b-41d4-a716-446655440000",
            "executionStartToCloseTimeoutSeconds": 60,
            "taskStartToCloseTimeoutSeconds": 10
        });
        handler
            .dispatch("StartWorkflowExecution", request.clone())
            .await
            .unwrap();
        let calls = handler.backend.0.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(
            calls[0].1,
            serde_json::json!({"domainUUID": "uuid:shop", "startRequest": request})
        );
    }

    #[tokio::test]
    async fn signal_with_start_builds_history_request_with_domain_uuid() {
        let backend = CapturingBackend::default();
        let handler = Handler::new(backend).with_domain_lookup(Arc::new(StaticDomainLookup));
        let request = serde_json::json!({
            "domain": "shop",
            "workflowId": "order-1",
            "workflowType": {"name": "Order"},
            "taskList": {"name": "orders"},
            "requestId": "550e8400-e29b-41d4-a716-446655440000",
            "executionStartToCloseTimeoutSeconds": 60,
            "taskStartToCloseTimeoutSeconds": 10,
            "signalName": "confirmed"
        });
        handler
            .dispatch("SignalWithStartWorkflowExecution", request.clone())
            .await
            .unwrap();
        let calls = handler.backend.0.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(
            calls[0].1,
            serde_json::json!({
                "domainUUID": "uuid:shop",
                "signalWithStartRequest": request
            })
        );
    }

    #[tokio::test]
    async fn restart_reads_start_event_and_starts_a_new_run_with_go_fields() {
        let handler = Handler::new(RestartBackend::default())
            .with_domain_lookup(Arc::new(StaticDomainLookup));
        let response = handler
            .dispatch(
                "RestartWorkflowExecution",
                serde_json::json!({
                    "domain": "shop",
                    "workflowExecution": {
                        "workflowId": "order-1",
                        "runId": "550e8400-e29b-41d4-a716-446655440000"
                    },
                    "identity": "operator"
                }),
            )
            .await
            .unwrap();

        assert_eq!(response, serde_json::json!({"runID": "new-run"}));
        let calls = handler.backend.0.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].0, WorkflowOperation::GetWorkflowExecutionHistory);
        assert_eq!(calls[0].1["skipArchival"], true);
        assert_eq!(calls[1].0, WorkflowOperation::StartWorkflowExecution);
        assert_eq!(calls[1].1["domainUUID"], "uuid:shop");
        let start = &calls[1].1["startRequest"];
        assert_eq!(start["workflowIdReusePolicy"], 3);
        assert_eq!(start["domain"], "shop");
        assert_eq!(start["workflowId"], "order-1");
        assert_eq!(start["workflowType"]["name"], "Order");
        assert_eq!(start["identity"], "operator");
        assert_eq!(start["delayStartSeconds"], 0);
        assert_eq!(start["cronSchedule"], "0 * * * *");
        assert_eq!(start["jitterStartSeconds"], 7);
        assert!(uuid::Uuid::parse_str(start["requestId"].as_str().unwrap()).is_ok());
    }

    #[tokio::test]
    async fn restart_rejects_a_drained_isolation_group_before_history_lookup() {
        let backend = RestartBackend::default();
        let handler = Handler::new(backend)
            .with_domain_lookup(Arc::new(StaticDomainLookup))
            .with_isolation_group_state(Arc::new(DrainedIsolationGroup));
        let error = handler
            .dispatch_with_metadata(
                "RestartWorkflowExecution",
                serde_json::json!({
                    "domain": "shop",
                    "workflowExecution": {
                        "workflowId": "order-1",
                        "runId": "550e8400-e29b-41d4-a716-446655440000"
                    }
                }),
                &CallerMetadata {
                    isolation_group: "dca1".into(),
                    ..CallerMetadata::default()
                },
            )
            .await
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            "Domain shop is drained from isolation group dca1."
        );
        assert!(handler.backend.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn async_start_publishes_go_thriftrw_message_and_skips_history_backend() {
        let publisher = Arc::new(RecordingAsyncPublisher::default());
        let handler = Handler::new(FakeBackend::default()).with_async_publisher(publisher.clone());
        handler
            .dispatch_with_metadata(
                "StartWorkflowExecutionAsync",
                serde_json::json!({
                    "request": {
                        "requestId": "550e8400-e29b-41d4-a716-446655440001",
                        "domain": "shop",
                        "workflowId": "order-19",
                        "workflowType": {"name": "Order"},
                        "taskList": {"name": "orders"},
                        "executionStartToCloseTimeoutSeconds": 100,
                        "taskStartToCloseTimeoutSeconds": 10,
                        "input": "AQI="
                    }
                }),
                &CallerMetadata {
                    original_headers: HashMap::from([("x-cadence-trace".into(), "abc".into())]),
                    ..CallerMetadata::default()
                },
            )
            .await
            .unwrap();

        let messages = publisher.0.lock().unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].domain, "shop");
        assert_eq!(messages[0].partition_key, "order-19");
        assert_eq!(messages[0].headers["x-cadence-trace"], b"abc");
        assert!(handler.backend.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn diagnose_starts_system_workflow_with_go_input_and_request_policy() {
        let handler = Handler::new(CapturingBackend::default())
            .with_domain_lookup(Arc::new(StaticDomainLookup));
        let response = handler
            .dispatch(
                "DiagnoseWorkflowExecution",
                serde_json::json!({
                    "domain": "shop",
                    "workflowExecution": {
                        "workflowId": "order-20",
                        "runId": "550e8400-e29b-41d4-a716-446655440000"
                    },
                    "identity": "operator"
                }),
            )
            .await
            .unwrap();

        assert_eq!(response["domain"], "cadence-system");
        assert_eq!(
            response["diagnosticWorkflowExecution"]["workflowId"],
            "shop-550e8400-e29b-41d4-a716-446655440000"
        );
        let calls = handler.backend.0.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, WorkflowOperation::StartWorkflowExecution);
        assert_eq!(calls[0].1["domainUUID"], "uuid:cadence-system");
        let start: cadence_api::types::StartWorkflowExecutionRequest =
            serde_json::from_value(calls[0].1["startRequest"].clone()).unwrap();
        assert_eq!(
            start.workflow_id,
            "shop-550e8400-e29b-41d4-a716-446655440000"
        );
        assert_eq!(
            start.workflow_id_reuse_policy,
            Some(cadence_api::enums::WorkflowIDReusePolicy::AllowDuplicate)
        );
        assert_eq!(
            start.input,
            br#"{"Domain":"shop","Identity":"operator","WorkflowID":"order-20","RunID":"550e8400-e29b-41d4-a716-446655440000"}"#
        );
    }

    #[tokio::test]
    async fn diagnose_treats_already_started_as_success_with_existing_run_id() {
        let handler = Handler::new(AlreadyStartedBackend);
        let response = handler
            .dispatch(
                "DiagnoseWorkflowExecution",
                serde_json::json!({
                    "domain": "shop",
                    "workflowExecution": {
                        "workflowId": "order-21",
                        "runId": "550e8400-e29b-41d4-a716-446655440000"
                    }
                }),
            )
            .await
            .unwrap();

        assert_eq!(
            response["diagnosticWorkflowExecution"]["runId"],
            "diagnostic-run-existing"
        );
    }

    #[tokio::test]
    async fn query_rejects_oversized_args_after_domain_resolution() {
        let handler = Handler::new(CapturingBackend::default())
            .with_domain_lookup(Arc::new(StaticDomainLookup))
            .with_blob_size_policy(Arc::new(SmallQueryBlobLimit));
        let error = handler
            .dispatch(
                "QueryWorkflow",
                serde_json::json!({
                    "domain": "shop",
                    "execution": {
                        "workflowId": "order-22",
                        "runId": "550e8400-e29b-41d4-a716-446655440000"
                    },
                    "query": {"queryType": "status", "queryArgs": "AQID"}
                }),
            )
            .await
            .unwrap_err();

        assert_eq!(error.to_string(), "Blob data size exceeds limit.");
        assert!(handler.backend.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn signal_rejects_oversized_input_before_history_dispatch() {
        let handler = Handler::new(CapturingBackend::default())
            .with_domain_lookup(Arc::new(StaticDomainLookup))
            .with_blob_size_policy(Arc::new(SmallQueryBlobLimit));
        let error = handler
            .dispatch(
                "SignalWorkflowExecution",
                serde_json::json!({
                    "domain": "shop",
                    "workflowExecution": {
                        "workflowId": "order-23",
                        "runId": "550e8400-e29b-41d4-a716-446655440000"
                    },
                    "signalName": "refresh",
                    "input": "AQID"
                }),
            )
            .await
            .unwrap_err();

        assert_eq!(error.to_string(), "Blob data size exceeds limit.");
        assert!(handler.backend.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn signal_blob_warning_reports_go_metric_dimensions_and_thresholds() {
        let policy = Arc::new(RecordingBlobSizePolicy::default());
        let handler = Handler::new(CapturingBackend::default())
            .with_domain_lookup(Arc::new(StaticDomainLookup))
            .with_blob_size_policy(policy.clone());
        handler
            .dispatch(
                "SignalWorkflowExecution",
                serde_json::json!({
                    "domain": "shop",
                    "workflowExecution": {
                        "workflowId": "order-25",
                        "runId": "550e8400-e29b-41d4-a716-446655440000"
                    },
                    "signalName": "refresh",
                    "input": "AwQF"
                }),
            )
            .await
            .unwrap();

        assert_eq!(
            policy.0.lock().unwrap().as_slice(),
            &[WorkflowBlobSizeMeasurement {
                operation: "SignalWorkflowExecution",
                domain: "shop".into(),
                domain_id: "uuid:shop".into(),
                workflow_id: "order-25".into(),
                run_id: "550e8400-e29b-41d4-a716-446655440000".into(),
                actual_size: 3,
                warning_limit: 2,
                error_limit: 5,
                configured_warning_above_error: false,
                outcome: BlobSizeOutcome::Warning,
            }]
        );
    }

    #[tokio::test]
    async fn activity_payload_limits_fail_oversized_completion_like_go() {
        let handler = Handler::new(CapturingBackend::default())
            .with_domain_lookup(Arc::new(StaticDomainLookup))
            .with_blob_size_policy(Arc::new(SmallQueryBlobLimit));
        let token = cadence_api::tasktoken::JsonTaskTokenSerializer::serialize(
            &cadence_api::tasktoken::TaskToken {
                domain_id: "uuid:shop".into(),
                workflow_id: "order-1".into(),
                run_id: "run-1".into(),
                ..Default::default()
            },
        )
        .unwrap();

        handler
            .dispatch(
                "RespondActivityTaskCompleted",
                serde_json::json!({
                    "taskToken": cadence_api::b64::encode_bytes(&token),
                    "result": "AQID",
                    "identity": "worker"
                }),
            )
            .await
            .unwrap();

        let calls = handler.backend.0.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, WorkflowOperation::RespondActivityTaskFailed);
        assert_eq!(
            calls[0].1["failedRequest"]["reason"],
            "COMPLETE_RESULT_EXCEEDS_LIMIT"
        );
        assert_eq!(calls[0].1["failedRequest"]["details"], "AQI=");
        assert_eq!(calls[0].1["failedRequest"]["identity"], "worker");
    }

    #[tokio::test]
    async fn respond_calls_reject_identity_over_limit_like_go() {
        let handler = Handler::new(CapturingBackend::default())
            .with_domain_lookup(Arc::new(StaticDomainLookup))
            .with_blob_size_policy(Arc::new(SmallQueryBlobLimit));
        let token = cadence_api::tasktoken::JsonTaskTokenSerializer::serialize(
            &cadence_api::tasktoken::TaskToken {
                domain_id: "uuid:shop".into(),
                workflow_id: "order-1".into(),
                run_id: "run-1".into(),
                ..Default::default()
            },
        )
        .unwrap();
        let long = "i".repeat(1001);
        let err = handler
            .dispatch(
                "RespondActivityTaskFailed",
                serde_json::json!({
                    "taskToken": cadence_api::b64::encode_bytes(&token),
                    "identity": long,
                }),
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("Identity length exceeds limit."));
        let err = handler
            .dispatch(
                "RespondActivityTaskCompletedByID",
                serde_json::json!({
                    "domain": "shop",
                    "workflowID": "order-1",
                    "activityID": "a1",
                    "identity": "i".repeat(1001),
                }),
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("Identity length exceeds limit."));
        assert!(handler.backend.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn oversized_heartbeat_fails_activity_and_returns_cancel_requested() {
        let handler = Handler::new(CapturingBackend::default())
            .with_domain_lookup(Arc::new(StaticDomainLookup))
            .with_blob_size_policy(Arc::new(SmallQueryBlobLimit));
        let token = cadence_api::tasktoken::JsonTaskTokenSerializer::serialize(
            &cadence_api::tasktoken::TaskToken {
                domain_id: "uuid:shop".into(),
                workflow_id: "order-1".into(),
                run_id: "run-1".into(),
                ..Default::default()
            },
        )
        .unwrap();

        let response = handler
            .dispatch(
                "RecordActivityTaskHeartbeat",
                serde_json::json!({
                    "taskToken": cadence_api::b64::encode_bytes(&token),
                    "details": "AQID",
                    "identity": "worker"
                }),
            )
            .await
            .unwrap();

        assert_eq!(response, serde_json::json!({"cancelRequested": true}));
        let calls = handler.backend.0.lock().unwrap();
        assert_eq!(calls[0].0, WorkflowOperation::RespondActivityTaskFailed);
        assert_eq!(
            calls[0].1["failedRequest"]["reason"],
            "HEARTBEAT_EXCEEDS_LIMIT"
        );
        assert_eq!(calls[0].1["failedRequest"]["details"], "AQI=");
    }

    #[tokio::test]
    async fn oversized_failure_details_are_truncated_and_retagged() {
        let handler = Handler::new(CapturingBackend::default())
            .with_domain_lookup(Arc::new(StaticDomainLookup))
            .with_blob_size_policy(Arc::new(SmallQueryBlobLimit));
        let token = cadence_api::tasktoken::JsonTaskTokenSerializer::serialize(
            &cadence_api::tasktoken::TaskToken {
                domain_id: "uuid:shop".into(),
                workflow_id: "order-1".into(),
                run_id: "run-1".into(),
                ..Default::default()
            },
        )
        .unwrap();

        handler
            .dispatch(
                "RespondActivityTaskFailed",
                serde_json::json!({
                    "taskToken": cadence_api::b64::encode_bytes(&token),
                    "reason": "worker failure",
                    "details": "AQID",
                    "identity": "worker"
                }),
            )
            .await
            .unwrap();

        let calls = handler.backend.0.lock().unwrap();
        assert_eq!(calls[0].0, WorkflowOperation::RespondActivityTaskFailed);
        assert_eq!(
            calls[0].1["failedRequest"]["reason"],
            "FAILURE_DETAILS_EXCEEDS_LIMIT"
        );
        assert_eq!(calls[0].1["failedRequest"]["details"], "AQI=");
    }

    #[tokio::test]
    async fn oversized_cancel_by_id_is_converted_to_a_failed_activity() {
        let handler = Handler::new(CapturingBackend::default())
            .with_domain_lookup(Arc::new(StaticDomainLookup))
            .with_blob_size_policy(Arc::new(SmallQueryBlobLimit));

        handler
            .dispatch(
                "RespondActivityTaskCanceledByID",
                serde_json::json!({
                    "domain": "shop",
                    "workflowId": "order-1",
                    "activityId": "activity-1",
                    "details": "AQID",
                    "identity": "worker"
                }),
            )
            .await
            .unwrap();

        let calls = handler.backend.0.lock().unwrap();
        assert_eq!(calls[0].0, WorkflowOperation::RespondActivityTaskFailed);
        assert_eq!(
            calls[0].1["failedRequest"]["reason"],
            "CANCEL_DETAILS_EXCEEDS_LIMIT"
        );
        assert_eq!(calls[0].1["failedRequest"]["details"], "AQI=");
        let synthesized_token = decode_workflow_task_token(&serde_json::json!({
            "taskToken": calls[0].1["failedRequest"]["taskToken"]
        }))
        .unwrap();
        assert_eq!(synthesized_token.workflow_id, "order-1");
        assert_eq!(synthesized_token.activity_id, "activity-1");
        assert_eq!(synthesized_token.schedule_id, -23);
    }

    #[test]
    fn start_blob_size_includes_go_memo_map_overhead() {
        let request = serde_json::json!({
            "domain": "shop",
            "workflowId": "order-24",
            "workflowType": {"name": "Order"},
            "taskList": {"name": "orders"},
            "input": "AQI=",
            "memo": {"fields": {"note": "AQ=="}}
        });

        assert_eq!(
            workflow_payload_sizes(WorkflowOperation::StartWorkflowExecution, &request).unwrap(),
            vec![55]
        );
    }

    #[test]
    fn present_empty_memo_fields_keep_go_map_overhead() {
        let request = serde_json::json!({"input": "", "memo": {"fields": {}}});

        assert_eq!(
            workflow_payload_sizes(WorkflowOperation::StartWorkflowExecution, &request).unwrap(),
            vec![48]
        );
    }

    #[test]
    fn blob_size_rejects_invalid_base64_without_length_underflow() {
        for encoded in ["=", "====", "AA=A"] {
            let request = serde_json::json!({"input": encoded});
            assert!(
                workflow_payload_sizes(WorkflowOperation::StartWorkflowExecution, &request)
                    .is_err()
            );
        }
    }

    #[test]
    fn signal_with_start_blob_sizes_count_decoded_bytes_without_materializing_them() {
        let request = serde_json::json!({
            "input": "AQIDBA==",
            "signalInput": "BQY=",
            "memo": {"fields": {"a": "Bw==", "longer": "CAk="}}
        });

        assert_eq!(
            workflow_payload_sizes(
                WorkflowOperation::SignalWithStartWorkflowExecution,
                &request
            )
            .unwrap(),
            vec![2, 4 + (1 + 1 + 6 + 2) + 48]
        );
    }

    #[tokio::test]
    async fn count_visibility_builds_go_persistence_request_with_validated_query() {
        let backend = CapturingBackend::default();
        let handler = Handler::new(backend)
            .with_domain_lookup(Arc::new(StaticDomainLookup))
            .with_visibility_query_validator(Arc::new(RecordingVisibilityQuery::default()));
        handler
            .dispatch(
                "CountWorkflowExecutions",
                serde_json::json!({"domain": "shop", "query": "WorkflowType='order'"}),
            )
            .await
            .unwrap();
        let calls = handler.backend.0.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, WorkflowOperation::CountWorkflowExecutions);
        assert_eq!(
            calls[0].1,
            serde_json::json!({
                "domainUUID": "uuid:shop",
                "domain": "shop",
                "query": "validated:WorkflowType='order'"
            })
        );
    }

    #[tokio::test]
    async fn open_visibility_filter_builds_go_persistence_request() {
        let backend = CapturingBackend::default();
        let handler = Handler::new(backend).with_domain_lookup(Arc::new(StaticDomainLookup));
        handler
            .dispatch(
                "ListOpenWorkflowExecutions",
                serde_json::json!({
                    "domain": "shop",
                    "maximumPageSize": 25,
                    "StartTimeFilter": {"earliestTime": 10, "latestTime": 20},
                    "executionFilter": {"workflowId": "order-27"}
                }),
            )
            .await
            .unwrap();

        let calls = handler.backend.0.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, WorkflowOperation::ListOpenWorkflowExecutions);
        assert_eq!(
            calls[0].1,
            serde_json::json!({
                "domainUUID": "uuid:shop",
                "domain": "shop",
                "pageSize": 25,
                "nextPageToken": null,
                "earliestTime": 10,
                "latestTime": 20,
                "workflowId": "order-27"
            })
        );
    }

    #[tokio::test]
    async fn activity_heartbeat_decodes_token_and_builds_go_history_envelope() {
        let token = cadence_api::tasktoken::TaskToken {
            domain_id: "domain-uuid".into(),
            workflow_id: "wf".into(),
            run_id: "run".into(),
            schedule_id: 7,
            activity_id: "activity".into(),
            ..Default::default()
        };
        let api_request = tasks::RecordActivityTaskHeartbeatRequest {
            task_token: cadence_api::tasktoken::JsonTaskTokenSerializer::serialize(&token).unwrap(),
            details: vec![1, 2, 3],
            identity: "worker".into(),
        };
        let expected_request = serde_json::to_value(&api_request).unwrap();
        let handler = Handler::new(CapturingBackend::default());
        handler
            .dispatch("RecordActivityTaskHeartbeat", expected_request.clone())
            .await
            .unwrap();
        let calls = handler.backend.0.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, WorkflowOperation::RecordActivityTaskHeartbeat);
        assert_eq!(
            calls[0].1,
            serde_json::json!({
                "domainUUID": "domain-uuid",
                "heartbeatRequest": expected_request
            })
        );
    }

    #[tokio::test]
    async fn activity_heartbeat_by_id_builds_go_task_token_and_history_envelope() {
        let handler = Handler::new(CapturingBackend::default())
            .with_domain_lookup(Arc::new(StaticDomainLookup));
        let request = serde_json::json!({
            "domain": "shop",
            "workflowId": "wf",
            "runId": "run",
            "activityId": "activity",
            "details": "AQID",
            "identity": "worker"
        });
        handler
            .dispatch("RecordActivityTaskHeartbeatByID", request)
            .await
            .unwrap();
        let token = cadence_api::tasktoken::TaskToken {
            domain_id: "uuid:shop".into(),
            workflow_id: "wf".into(),
            run_id: "run".into(),
            schedule_id: -23,
            activity_id: "activity".into(),
            ..Default::default()
        };
        let synthesized_request = serde_json::to_value(EncodedTaskTokenRequest {
            task_token: &cadence_api::tasktoken::JsonTaskTokenSerializer::serialize(&token)
                .unwrap(),
        })
        .unwrap();
        let mut heartbeat_request = synthesized_request;
        heartbeat_request["details"] = serde_json::json!("AQID");
        heartbeat_request["identity"] = serde_json::json!("worker");
        let calls = handler.backend.0.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(
            calls[0].1,
            serde_json::json!({
                "domainUUID": "uuid:shop",
                "heartbeatRequest": heartbeat_request
            })
        );
    }

    #[tokio::test]
    async fn poll_methods_validate_task_list_before_matching_call() {
        let handler = Handler::new(FakeBackend::default());
        let caller = CallerMetadata {
            deadline: Some(std::time::Instant::now() + std::time::Duration::from_secs(30)),
            ..Default::default()
        };
        for operation in ["PollForActivityTask", "PollForDecisionTask"] {
            let error = handler
                .dispatch_with_metadata(
                    operation,
                    serde_json::json!({"domain": "shop", "taskList": {"name": ""}}),
                    &caller,
                )
                .await
                .unwrap_err();
            assert_eq!(error.to_string(), "TaskList is not set on request.");
        }
        assert!(handler.backend.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn poll_requires_context_deadline_and_two_second_minimum() {
        let handler = Handler::new(FakeBackend::default());
        let request = serde_json::json!({
            "domain": "shop",
            "taskList": {"name": "orders"}
        });
        let missing = handler
            .dispatch("PollForActivityTask", request.clone())
            .await
            .unwrap_err();
        assert_eq!(missing.to_string(), "Context timeout is not set.");

        let short_deadline = CallerMetadata {
            deadline: Some(std::time::Instant::now() + std::time::Duration::from_secs(1)),
            ..Default::default()
        };
        let short = handler
            .dispatch_with_metadata("PollForActivityTask", request, &short_deadline)
            .await
            .unwrap_err();
        assert_eq!(short.to_string(), "Context timeout is too short.");
        assert!(handler.backend.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn bad_binary_poll_returns_go_bad_request_before_matching_dispatch() {
        let admission = Arc::new(RejectPollAdmission::default());
        let handler = Handler::new(CapturingBackend::default())
            .with_domain_lookup(Arc::new(StaticDomainLookup))
            .with_poll_admission(admission.clone());
        let caller = CallerMetadata {
            isolation_group: "blue-workers".into(),
            deadline: Some(std::time::Instant::now() + std::time::Duration::from_secs(30)),
            ..Default::default()
        };
        let error = handler
            .dispatch_with_metadata(
                "PollForDecisionTask",
                serde_json::json!({
                    "domain": "shop",
                    "taskList": {"name": "orders"},
                    "binaryChecksum": "bad-build"
                }),
                &caller,
            )
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "binary bad-build already marked as bad deployment"
        );
        assert_eq!(
            *admission.0.lock().unwrap(),
            vec![(
                "shop".into(),
                "blue-workers".into(),
                "bad-build".into(),
                true
            )]
        );
        assert!(handler.backend.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn poll_isolation_wait_exhaustion_returns_empty_without_matching_call() {
        let waiter = Arc::new(RejectPollIsolationWait::default());
        let backend = CapturingBackend::default();
        let handler = Handler::new(backend).with_poll_isolation_waiter(waiter.clone());
        let caller = CallerMetadata {
            isolation_group: "drained-workers".into(),
            deadline: Some(std::time::Instant::now() + std::time::Duration::from_secs(30)),
            ..Default::default()
        };
        let response = handler
            .dispatch_with_metadata(
                "PollForActivityTask",
                serde_json::json!({
                    "domain": "shop",
                    "taskList": {"name": "orders"}
                }),
                &caller,
            )
            .await
            .unwrap();
        assert_eq!(response, serde_json::json!({}));
        assert_eq!(
            waiter.0.lock().unwrap().as_slice(),
            &[("shop".into(), "drained-workers".into())]
        );
        assert!(handler.backend.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn poll_isolation_state_lookup_error_fails_open_like_go() {
        let handler = Handler::new(CapturingBackend::default())
            .with_domain_lookup(Arc::new(StaticDomainLookup))
            .with_poll_isolation_waiter(Arc::new(FailingPollIsolationWait));
        let caller = CallerMetadata {
            deadline: Some(std::time::Instant::now() + std::time::Duration::from_secs(30)),
            ..Default::default()
        };
        let response = handler
            .dispatch_with_metadata(
                "PollForDecisionTask",
                serde_json::json!({
                    "domain": "shop",
                    "taskList": {"name": "orders"}
                }),
                &caller,
            )
            .await
            .unwrap();
        assert_eq!(response, serde_json::json!({}));
        assert_eq!(handler.backend.0.lock().unwrap().len(), 1);
    }

    #[test]
    fn poll_isolation_wait_keeps_go_five_percent_deadline_tailroom() {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(100);
        let wait_deadline = isolation_group_wait_deadline(Some(deadline)).unwrap();
        let remaining_tailroom = deadline.duration_since(wait_deadline);
        assert!(remaining_tailroom >= std::time::Duration::from_millis(4_999));
        assert!(remaining_tailroom <= std::time::Duration::from_millis(5_001));
    }

    #[tokio::test]
    async fn poll_calls_build_go_matching_envelope_and_fresh_poller_id() {
        let handler = Handler::new(CapturingBackend::default())
            .with_domain_lookup(Arc::new(StaticDomainLookup));
        let caller = CallerMetadata {
            isolation_group: "blue-workers".into(),
            deadline: Some(std::time::Instant::now() + std::time::Duration::from_secs(30)),
            ..Default::default()
        };
        for operation in ["PollForActivityTask", "PollForDecisionTask"] {
            let poll_request = serde_json::json!({
                "domain": "shop",
                "taskList": {"name": "orders"},
                "identity": "worker-1"
            });
            handler
                .dispatch_with_metadata(operation, poll_request.clone(), &caller)
                .await
                .unwrap();
        }

        let calls = handler.backend.0.lock().unwrap();
        assert_eq!(calls.len(), 2);
        for (operation, request) in calls.iter() {
            assert_eq!(request["domainUUID"], serde_json::json!("uuid:shop"));
            assert_eq!(request["isolationGroup"], "blue-workers");
            assert_eq!(request["pollRequest"]["taskList"]["name"], "orders");
            let poller_id = request["pollerID"].as_str().unwrap();
            assert!(uuid::Uuid::parse_str(poller_id).is_ok());
            assert_eq!(
                *operation,
                WorkflowOperation::from_name(operation.name()).unwrap()
            );
        }
        assert_ne!(calls[0].1["pollerID"], calls[1].1["pollerID"]);
    }

    #[test]
    fn start_envelopes_carry_partition_config_only_when_present() {
        let mut envelope = serde_json::json!({"domainUUID": "d"});
        insert_partition_config(&mut envelope, &CallerMetadata::default());
        assert!(envelope.get("partitionConfig").is_none());
        let caller = CallerMetadata {
            partition_config: Some(HashMap::from([("isolation-group".into(), "blue".into())])),
            ..Default::default()
        };
        insert_partition_config(&mut envelope, &caller);
        assert_eq!(envelope["partitionConfig"]["isolation-group"], "blue");
    }

    #[tokio::test]
    async fn dropped_poll_dispatch_cancels_matching_poller_with_go_fields() {
        let canceller = Arc::new(RecordingPollCanceller::default());
        let request = serde_json::json!({
            "domainUUID": "domain-uuid",
            "pollerID": "poller-id",
            "pollRequest": {"taskList": {"name": "orders"}}
        });
        let cancel = poll_cancellation_request(WorkflowOperation::PollForActivityTask, &request);
        assert_eq!(
            cancel,
            serde_json::json!({
                "domainUUID": "domain-uuid",
                "pollerID": "poller-id",
                "taskListType": 1,
                "taskList": {"name": "orders"}
            })
        );

        drop(OutstandingPollGuard::new(
            canceller.clone(),
            cancel,
            Some("cluster-b".into()),
        ));
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            canceller.called.notified(),
        )
        .await
        .unwrap();
        assert_eq!(
            canceller.calls.lock().unwrap().as_slice(),
            &[(
                serde_json::json!({
                    "domainUUID": "domain-uuid",
                    "pollerID": "poller-id",
                    "taskListType": 1,
                    "taskList": {"name": "orders"}
                }),
                Some("cluster-b".into())
            )]
        );
    }

    #[tokio::test]
    async fn by_id_activity_methods_validate_workflow_and_activity_ids() {
        let handler = Handler::new(FakeBackend::default());
        for operation in [
            "RecordActivityTaskHeartbeatByID",
            "RespondActivityTaskCanceledByID",
            "RespondActivityTaskCompletedByID",
            "RespondActivityTaskFailedByID",
        ] {
            let base = serde_json::json!({"domain": "shop"});
            assert_eq!(
                handler
                    .dispatch(operation, base.clone())
                    .await
                    .unwrap_err()
                    .to_string(),
                "WorkflowId is not set on request."
            );
            let workflow = serde_json::json!({"domain": "shop", "workflowId": "wf"});
            assert_eq!(
                handler
                    .dispatch(operation, workflow)
                    .await
                    .unwrap_err()
                    .to_string(),
                "ActivityID is not set on request."
            );
        }
        assert!(handler.backend.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn history_token_errors_match_go_before_backend() {
        let handler = Handler::new(FakeBackend::default());
        let invalid = handler
            .dispatch(
                "GetWorkflowExecutionHistory",
                serde_json::json!({
                    "domain": "shop",
                    "execution": {"workflowId": "checkout"},
                    "nextPageToken": "e30="
                }),
            )
            .await
            .unwrap_err();
        assert_eq!(invalid.to_string(), "Invalid NextPageToken.");

        let token = crate::handler_workflow_history::HistoryContinuationToken {
            run_id: "token-run".into(),
            ..Default::default()
        };
        let bytes = crate::handler_workflow_history::serialize_history_token(Some(&token))
            .unwrap()
            .unwrap();
        let encoded = serde_json::to_value(EncodedHistoryToken {
            next_page_token: bytes,
        })
        .unwrap()["nextPageToken"]
            .as_str()
            .unwrap()
            .to_owned();
        let mismatch = handler
            .dispatch(
                "GetWorkflowExecutionHistory",
                serde_json::json!({
                    "domain": "shop",
                    "execution": {
                        "workflowId": "checkout",
                        "runId": "550e8400-e29b-41d4-a716-446655440000"
                    },
                    "nextPageToken": encoded
                }),
            )
            .await
            .unwrap_err();
        assert_eq!(
            mismatch.to_string(),
            "RunID in the request does not match the NextPageToken."
        );
        assert!(handler.backend.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn history_page_size_uses_domain_default_and_go_hard_cap() {
        let handler = Handler::new(FakeBackend::default()).with_history_max_page_size(1200);
        let request = serde_json::json!({
            "domain": "shop",
            "execution": {"workflowId": "wf"},
            "maximumPageSize": 0,
            "futureSdkField": true
        });
        let response = handler
            .dispatch("GetWorkflowExecutionHistory", request)
            .await
            .unwrap();
        assert_eq!(response["maximumPageSize"], 1000);
        assert_eq!(response["futureSdkField"], true);

        let response = handler
            .dispatch(
                "GetWorkflowExecutionHistory",
                serde_json::json!({
                    "domain": "shop",
                    "execution": {"workflowId": "wf"},
                    "maximumPageSize": 1500
                }),
            )
            .await
            .unwrap();
        assert_eq!(response["maximumPageSize"], 1000);
    }

    #[tokio::test]
    async fn history_page_size_policy_resolves_dynamic_default_by_domain() {
        let handler = Handler::new(FakeBackend::default())
            .with_history_page_size_policy(Arc::new(DomainHistoryPageSize));
        let response = handler
            .dispatch(
                "GetWorkflowExecutionHistory",
                serde_json::json!({
                    "domain": "shop",
                    "execution": {"workflowId": "wf"},
                    "maximumPageSize": 0
                }),
            )
            .await
            .unwrap();

        assert_eq!(response["maximumPageSize"], 350);
    }

    #[tokio::test]
    async fn count_visibility_query_uses_injected_go_validator() {
        let query_validator = Arc::new(RecordingVisibilityQuery::default());
        let handler = Handler::new(FakeBackend::default())
            .with_visibility_query_validator(query_validator.clone());
        let response = handler
            .dispatch(
                "CountWorkflowExecutions",
                serde_json::json!({
                    "domain": "shop",
                    "query": "WorkflowType = 'checkout'",
                    "futureSdkField": "kept"
                }),
            )
            .await
            .unwrap();

        assert_eq!(
            *query_validator.0.lock().unwrap(),
            ["WorkflowType = 'checkout'"]
        );
        assert_eq!(response["query"], "validated:WorkflowType = 'checkout'");
        assert_eq!(response["futureSdkField"], "kept");
    }

    #[tokio::test]
    async fn filtered_visibility_list_obeys_domain_dynamic_filter_gate() {
        let handler = Handler::new(CapturingBackend::default())
            .with_visibility_filter_policy(Arc::new(DisabledVisibilityFilters("shop")));
        let error = handler
            .dispatch(
                "ListOpenWorkflowExecutions",
                serde_json::json!({
                    "domain": "shop",
                    "StartTimeFilter": {"earliestTime": 1, "latestTime": 2},
                    "executionFilter": {"workflowId": "wf"}
                }),
            )
            .await
            .unwrap_err();

        assert_eq!(error.to_string(), "No permission to do this operation.");
        assert!(handler.backend.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn unfiltered_visibility_list_is_not_blocked_by_filter_gate() {
        let handler = Handler::new(CapturingBackend::default())
            .with_domain_lookup(Arc::new(StaticDomainLookup))
            .with_visibility_filter_policy(Arc::new(DisabledVisibilityFilters("shop")));
        handler
            .dispatch(
                "ListOpenWorkflowExecutions",
                serde_json::json!({
                    "domain": "shop",
                    "StartTimeFilter": {"earliestTime": 1, "latestTime": 2}
                }),
            )
            .await
            .unwrap();

        let calls = handler.backend.0.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].1["domainUUID"], "uuid:shop");
    }

    #[test]
    fn activity_poll_response_exposes_only_go_frontend_fields() {
        let response = shape_activity_poll_response(serde_json::json!({
            "taskToken": "AQI=",
            "workflowExecution": {"workflowId": "wf", "runId": "run"},
            "activityID": "activity",
            "activityType": {"name": "work"},
            "input": "AwQ=",
            "autoConfigHint": {"enabled": true},
            "branchToken": "internal-branch",
            "pollerID": "internal-poller"
        }));

        assert_eq!(response["taskToken"], "AQI=");
        assert_eq!(response["activityID"], "activity");
        assert_eq!(response["autoConfigHint"]["enabled"], true);
        assert!(response.get("branchToken").is_none());
        assert!(response.get("pollerID").is_none());
    }

    #[test]
    fn decision_poll_without_task_returns_only_auto_config_hint() {
        assert_eq!(
            shape_decision_poll_response(serde_json::json!({
                "autoConfigHint": {"enabled": true},
                "pollerID": "internal-poller"
            })),
            serde_json::json!({"autoConfigHint": {"enabled": true}})
        );
        assert_eq!(
            shape_decision_poll_response(serde_json::json!({"pollerID": "internal-poller"})),
            serde_json::json!({})
        );
    }

    #[test]
    fn solfix14_transport_tags_follow_caller_metadata() {
        assert!(transport_tags(&CallerMetadata::default()).is_empty());
        let tags = transport_tags(&CallerMetadata {
            transport_caller: "svc".into(),
            transport: "tchannel".into(),
            ..Default::default()
        });
        assert_eq!(
            tags.iter()
                .map(|t| (t.key, t.value.as_str()))
                .collect::<Vec<_>>(),
            [("caller", "svc"), ("transport", "tchannel")]
        );
    }
}
