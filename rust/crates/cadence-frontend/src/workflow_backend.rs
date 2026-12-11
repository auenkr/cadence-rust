//! Production `WorkflowBackend`: Go Frontend's outbound History/Matching calls.
//!
//! The Handler (Go `WorkflowHandler`) builds the internal request envelopes
//! (`domainUUID`, `startRequest`, ...) as JSON. This module encodes them into
//! the History/Matching Thrift envelopes (field IDs from
//! `go/idls/thrift/history.thrift`) and sends them over YARPC/TChannel, which
//! is how Go Frontend reaches History and Matching with `EnableGRPCOutbound`
//! off. Replies are decoded with the shared `FromThrift` converters.
#![allow(clippy::result_large_err)]

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use cadence_api::errors::{
    AccessDeniedError, BadRequestError, CadenceError, CancellationAlreadyRequestedError,
    ClientVersionNotSupportedError, DomainNotActiveError, EntityNotExistsError,
    InternalServiceError, LimitExceededError, QueryFailedError, RetryTaskV2Error, ServiceBusyError,
    ShardOwnershipLostError, WorkflowExecutionAlreadyCompletedError,
    WorkflowExecutionAlreadyStartedError,
};
use cadence_api::{service_types as st, tasks as tk, types as ty};
use cadence_service_core::tchannel_json_client::{call_thrift, JsonCallError};
use cadence_thrift::protocol::{Reader, Writer};
use cadence_thrift::value::{read_struct, write_struct, FromThrift, Struct, ToThrift, Value};
use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::handler_workflow::{WorkflowBackend, WorkflowOperation};
use crate::workflow_visibility::EsOp;

const HISTORY_SERVICE: &str = "cadence-history";
const CALLER: &str = "cadence-frontend";
/// Go's frontend client default timeout for History calls.
const HISTORY_TIMEOUT: Duration = Duration::from_secs(30);
/// Go `common.CreateHistoryServiceRetryPolicy`: 50ms initial, x2, 10s cap, 30s expiration.
const HISTORY_RETRY_INITIAL: Duration = Duration::from_millis(50);
const HISTORY_RETRY_MAX_INTERVAL: Duration = Duration::from_secs(10);
const HISTORY_RETRY_EXPIRATION: Duration = Duration::from_secs(30);
/// Go `constants.WorkflowIDRateLimitReason`.
const WORKFLOW_ID_RATE_LIMIT_REASON: &str = "external-workflow-id-rate-limit";

#[derive(Clone)]
pub struct ProductionBackend {
    history_addr: String,
    matching_addr: String,
    membership: cadence_service_core::admin::MembershipSlot,
    num_history_shards: i32,
    pub(crate) history_access: Option<crate::workflow_matching::HistoryAccess>,
    pub(crate) domains: Option<std::sync::Arc<dyn crate::handler_workflow::WorkflowDomainLookup>>,
    pub(crate) visibility:
        Option<std::sync::Arc<dyn cadence_persistence::visibility_reader::VisibilityStore>>,
    pub(crate) es: Option<crate::workflow_visibility::EsBinding>,
    pub(crate) pinot: Option<crate::pinot_visibility::PinotBinding>,
    pub(crate) list_sampler: Option<std::sync::Arc<crate::workflow_visibility::ListSampler>>,
    pub(crate) visibility_query_metrics:
        Option<std::sync::Arc<dyn cadence_service_core::matching_metrics::MetricSink>>,
    pub(crate) visibility_manual_latency: bool,
    header_rules: std::sync::Arc<Vec<cadence_service_core::header_forwarding::HeaderRule>>,
    pub(crate) history_page_size:
        Option<std::sync::Arc<dyn crate::handler_workflow::HistoryPageSizePolicy>>,
    /// Go matching client `multiLoadBalancer` (poll partition selection).
    pub(crate) matching_lb:
        Option<std::sync::Arc<cadence_common::matching_lb::MatchingLoadBalancer>>,
    pub(crate) matching_polls: crate::workflow_matching::MatchingPolls,
    /// Go `system.enableGRPCOutbound`: gRPC transport for mapped methods.
    grpc: Option<crate::grpc_outbound::GrpcOutbound>,
    /// Go `ClusterMetadata.GetCurrentClusterName` (export continuation tokens).
    pub(crate) current_cluster_name: String,
}

impl std::fmt::Debug for ProductionBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProductionBackend")
            .field("history_addr", &self.history_addr)
            .field("matching_addr", &self.matching_addr)
            .finish_non_exhaustive()
    }
}

type BackendFuture<'a> =
    Pin<Box<dyn Future<Output = Result<serde_json::Value, CadenceError>> + Send + 'a>>;

pub(crate) fn bad_request(message: impl Into<String>) -> CadenceError {
    CadenceError::BadRequest(BadRequestError::new(message))
}

pub(crate) fn internal(message: impl Into<String>) -> CadenceError {
    CadenceError::Internal(InternalServiceError::new(message))
}

pub(crate) fn domain_uuid(envelope: &serde_json::Value, key: &str) -> Result<Value, CadenceError> {
    let id = envelope
        .get(key)
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default();
    Ok(Value::Bytes(id.as_bytes().to_vec()))
}

pub(crate) fn typed<T: DeserializeOwned>(
    envelope: &serde_json::Value,
    key: &str,
) -> Result<T, CadenceError> {
    let inner = envelope
        .get(key)
        .cloned()
        .unwrap_or(serde_json::Value::Null);
    serde_json::from_value(inner).map_err(|e| bad_request(format!("invalid {key}: {e}")))
}

pub(crate) fn to_json<T: Serialize>(value: &T) -> Result<serde_json::Value, CadenceError> {
    serde_json::to_value(value).map_err(|e| internal(e.to_string()))
}

fn message_of(exception: &Struct) -> String {
    match exception.get(1) {
        Some(Value::Bytes(b)) => String::from_utf8_lossy(b).into_owned(),
        _ => String::new(),
    }
}

/// Map a History/Matching Thrift exception to the public Cadence error, the
/// way Go's thrift client adapters rebuild `types.*Error` values.
fn exception_to_error(name: &str, exception: &Struct, details: &str) -> CadenceError {
    let mut message = message_of(exception);
    if message.is_empty() {
        message = details.to_owned();
    }
    match name {
        "BadRequestError" => CadenceError::BadRequest(BadRequestError::new(message)),
        "EntityNotExistsError" => match EntityNotExistsError::from_thrift(exception) {
            Ok(e) => CadenceError::EntityNotExists(e),
            Err(_) => CadenceError::EntityNotExists(EntityNotExistsError::new(message)),
        },
        "WorkflowExecutionAlreadyCompletedError" => CadenceError::WorkflowAlreadyCompleted(
            WorkflowExecutionAlreadyCompletedError::new(message),
        ),
        "WorkflowExecutionAlreadyStartedError" => {
            match WorkflowExecutionAlreadyStartedError::from_thrift(exception) {
                Ok(e) => CadenceError::WorkflowAlreadyStarted(e),
                Err(_) => {
                    CadenceError::WorkflowAlreadyStarted(WorkflowExecutionAlreadyStartedError {
                        message,
                        ..Default::default()
                    })
                }
            }
        }
        "DomainNotActiveError" => match DomainNotActiveError::from_thrift(exception) {
            Ok(e) => CadenceError::DomainNotActive(e),
            Err(_) => CadenceError::DomainNotActive(DomainNotActiveError {
                message,
                ..Default::default()
            }),
        },
        "ServiceBusyError" => match ServiceBusyError::from_thrift(exception) {
            Ok(e) => CadenceError::ServiceBusy(e),
            Err(_) => CadenceError::ServiceBusy(ServiceBusyError::new(message)),
        },
        "LimitExceededError" => CadenceError::LimitExceeded(LimitExceededError::new(message)),
        "QueryFailedError" => CadenceError::QueryFailed(QueryFailedError::new(message)),
        "CancellationAlreadyRequestedError" => CadenceError::CancellationAlreadyRequested(
            CancellationAlreadyRequestedError::new(message),
        ),
        "AccessDeniedError" => CadenceError::AccessDenied(AccessDeniedError::new(message)),
        "ClientVersionNotSupportedError" => {
            match ClientVersionNotSupportedError::from_thrift(exception) {
                Ok(e) => CadenceError::ClientVersionNotSupported(e),
                Err(_) => CadenceError::ClientVersionNotSupported(Default::default()),
            }
        }
        "RetryTaskV2Error" => match RetryTaskV2Error::from_thrift(exception) {
            Ok(e) => CadenceError::RetryTaskV2(e),
            Err(_) => internal(message),
        },
        // History reports these with the message in field 10.
        "ShardOwnershipLostError" => {
            CadenceError::ShardOwnershipLost(ShardOwnershipLostError::with_owner(
                match exception.get(10) {
                    Some(Value::Bytes(b)) => String::from_utf8_lossy(b).into_owned(),
                    _ => message,
                },
                match exception.get(20) {
                    Some(Value::Bytes(b)) => String::from_utf8_lossy(b).into_owned(),
                    _ => String::new(),
                },
            ))
        }
        _ => internal(message),
    }
}

/// Decode only the routing selector from the already validated History envelope.
/// Field IDs mirror history.thrift and shared.thrift; task tokens use Go JSON.
fn history_workflow_id(method: &str, envelope: &Struct) -> Result<String, CadenceError> {
    let Some(Value::Struct(request)) = envelope.get(20) else {
        return Err(bad_request("History request is missing"));
    };
    let bytes = if method.starts_with("Respond") || method == "RecordActivityTaskHeartbeat" {
        let Some(Value::Bytes(token)) = request.get(10) else {
            return Err(bad_request("Invalid TaskToken."));
        };
        let token: serde_json::Value =
            serde_json::from_slice(token).map_err(|_| bad_request("Invalid TaskToken."))?;
        return token
            .get("workflowId")
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned)
            .ok_or_else(|| bad_request("Invalid TaskToken."));
    } else if method == "StartWorkflowExecution" || method == "SignalWithStartWorkflowExecution" {
        request.get(20)
    } else if method == "ResetStickyTaskList" {
        request.get(10)
    } else {
        match request.get(20) {
            Some(Value::Struct(execution)) => execution.get(10),
            _ => None,
        }
    };
    match bytes {
        Some(Value::Bytes(bytes)) => {
            String::from_utf8(bytes.clone()).map_err(|_| bad_request("Invalid WorkflowId."))
        }
        _ => Err(bad_request("WorkflowId is not set on request.")),
    }
}

impl ProductionBackend {
    pub fn new(history_addr: String, matching_addr: String) -> Self {
        Self {
            history_addr,
            matching_addr,
            membership: Default::default(),
            num_history_shards: 4,
            history_access: None,
            history_page_size: None,
            visibility: None,
            es: None,
            pinot: None,
            list_sampler: None,
            visibility_query_metrics: None,
            visibility_manual_latency: false,
            domains: None,
            header_rules: Default::default(),
            matching_lb: None,
            matching_polls: Default::default(),
            grpc: None,
            current_cluster_name: String::new(),
        }
    }

    /// Name of the cluster this Frontend serves.
    pub fn with_current_cluster(mut self, name: String) -> Self {
        self.current_cluster_name = name;
        self
    }

    /// Honour `system.enableGRPCOutbound` (see `grpc_outbound`).
    pub fn with_grpc_outbound(mut self, grpc: crate::grpc_outbound::GrpcOutbound) -> Self {
        self.grpc = Some(grpc);
        self
    }

    /// Install Go's matching-client partition load balancer.
    pub fn with_matching_load_balancer(
        mut self,
        lb: std::sync::Arc<cadence_common::matching_lb::MatchingLoadBalancer>,
    ) -> Self {
        self.matching_lb = Some(lb);
        self
    }

    /// Go `HeaderForwardingMiddleware` rules for outbound History/Matching calls.
    pub fn with_header_rules(
        mut self,
        rules: Vec<cadence_service_core::header_forwarding::HeaderRule>,
    ) -> Self {
        self.header_rules = std::sync::Arc::new(rules);
        self
    }

    pub fn header_rules(
        &self,
    ) -> std::sync::Arc<Vec<cadence_service_core::header_forwarding::HeaderRule>> {
        self.header_rules.clone()
    }

    /// Go `config.HistoryMaxPageSize(domainName)` for decision-poll history.
    pub fn with_history_page_size_policy(
        mut self,
        policy: std::sync::Arc<dyn crate::handler_workflow::HistoryPageSizePolicy>,
    ) -> Self {
        self.history_page_size = Some(policy);
        self
    }

    pub fn with_history_access(mut self, access: crate::workflow_matching::HistoryAccess) -> Self {
        self.history_access = Some(access);
        self
    }

    pub fn with_domains(
        mut self,
        domains: std::sync::Arc<dyn crate::handler_workflow::WorkflowDomainLookup>,
    ) -> Self {
        self.domains = Some(domains);
        self
    }

    pub fn with_history_routing(
        mut self,
        membership: cadence_service_core::admin::MembershipSlot,
        num_history_shards: i32,
    ) -> Self {
        self.membership = membership;
        self.num_history_shards = num_history_shards.max(1);
        self
    }

    pub(crate) fn history_addr_for_workflow(
        &self,
        workflow_id: &str,
    ) -> Result<String, CadenceError> {
        let shard = crate::workflow_matching::workflow_id_to_history_shard(
            workflow_id,
            self.num_history_shards,
        );
        self.history_addr_for_shard(shard)
    }

    fn history_addr_for_shard(&self, shard: i32) -> Result<String, CadenceError> {
        let owner = self
            .membership
            .get()
            .map(|resolver| resolver.history_owner(shard))
            .transpose()
            .map_err(internal)?
            .flatten();
        Ok(owner
            .map(|host| host.address)
            .unwrap_or_else(|| self.history_addr.clone()))
    }

    /// Matching owner of `task_list` from live membership; falls back to the
    /// configured address when no ring is available.
    pub(crate) fn matching_addr_for(&self, task_list: &str) -> String {
        self.membership
            .get()
            .and_then(|resolver| resolver.matching_owner(task_list).ok().flatten())
            .map(|host| host.address)
            .unwrap_or_else(|| self.matching_addr.clone())
    }

    /// One History call: `envelope` is the single IDL argument. Returns the
    /// success struct (empty for `void` methods).
    pub(crate) async fn history(
        &self,
        method: &str,
        envelope: Struct,
    ) -> Result<Struct, CadenceError> {
        let workflow_id = history_workflow_id(method, &envelope)?;
        retry_history_call(
            || self.history_addr_for_workflow(&workflow_id),
            |address| {
                let envelope = envelope.clone();
                async move {
                    self.call(
                        &address,
                        HISTORY_SERVICE,
                        "HistoryService",
                        method,
                        envelope,
                    )
                    .await
                }
            },
            HISTORY_TIMEOUT,
        )
        .await
    }

    async fn call(
        &self,
        addr: &str,
        service: &str,
        thrift_service: &str,
        method: &str,
        envelope: Struct,
    ) -> Result<Struct, CadenceError> {
        self.call_with_timeout(
            addr,
            service,
            thrift_service,
            method,
            envelope,
            HISTORY_TIMEOUT,
        )
        .await
    }

    pub(crate) async fn call_with_timeout(
        &self,
        addr: &str,
        service: &str,
        thrift_service: &str,
        method: &str,
        envelope: Struct,
        timeout: Duration,
    ) -> Result<Struct, CadenceError> {
        if let Some(grpc) = &self.grpc {
            let member_grpc = self.membership.get().and_then(|resolver| {
                let host = if service == HISTORY_SERVICE {
                    resolver.history_host(addr)
                } else {
                    resolver.matching_host(addr)
                };
                host.ok().flatten().map(|h| h.grpc_address)
            });
            if let Some(result) = grpc
                .try_call(
                    addr,
                    member_grpc.as_deref(),
                    service,
                    method,
                    &envelope,
                    timeout,
                    &self.header_rules,
                )
                .await
            {
                return result;
            }
        }
        let args = Struct {
            fields: vec![(1, Value::Struct(envelope))],
        };
        let mut writer = Writer::new();
        write_struct(&mut writer, &args);
        let procedure = format!("{thrift_service}::{method}");
        let response = call_thrift(
            addr,
            service,
            &procedure,
            CALLER,
            &cadence_service_core::header_forwarding::forward_for_current_call(
                &self.header_rules,
                &[],
            ),
            &writer.into_bytes(),
            cadence_service_core::header_forwarding::clamp_to_inbound_deadline(timeout),
        )
        .await;
        let response = response.map_err(|error| match error {
            JsonCallError::Application(message) => {
                internal(format!("{service} {method}: {message}"))
            }
            JsonCallError::Transport(error) => {
                if error.to_string().contains("deadline exceeded") {
                    internal(format!("context deadline exceeded: {error}"))
                } else {
                    CadenceError::ServiceBusy(ServiceBusyError::new(format!(
                        "{service} unavailable: {error}"
                    )))
                }
            }
        })?;
        let result = read_struct(&mut Reader::new(&response.body))
            .map_err(|e| internal(format!("invalid {service} Thrift result: {e}")))?;
        if response.application_error {
            let header = |name: &str| {
                response
                    .headers
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case(name))
                    .map(|(_, v)| v.as_str())
                    .unwrap_or_default()
            };
            let name = header("$rpc$-application-error-name");
            let details = header("$rpc$-application-error-details");
            let exception = match result.fields.first() {
                Some((_, Value::Struct(s))) => s.clone(),
                _ => Struct::default(),
            };
            return Err(exception_to_error(name, &exception, details));
        }
        Ok(match result.get(0) {
            Some(Value::Struct(s)) => s.clone(),
            _ => Struct::default(),
        })
    }

    async fn history_void(
        &self,
        method: &str,
        envelope: Struct,
    ) -> Result<serde_json::Value, CadenceError> {
        self.history(method, envelope).await?;
        Ok(serde_json::json!({}))
    }

    async fn history_typed<R: FromThrift + Serialize>(
        &self,
        method: &str,
        envelope: Struct,
    ) -> Result<serde_json::Value, CadenceError> {
        let reply = self.history(method, envelope).await?;
        let response = R::from_thrift(&reply)
            .map_err(|e| internal(format!("invalid {method} response: {e}")))?;
        to_json(&response)
    }

    async fn dispatch(
        &self,
        operation: WorkflowOperation,
        request: serde_json::Value,
    ) -> Result<serde_json::Value, CadenceError> {
        use WorkflowOperation as Op;
        // Envelope field 10 is `domainUUID`; field 20 is the public request.
        let env = |inner: Struct, extras: Vec<(i16, Value)>| -> Result<Struct, CadenceError> {
            let mut fields = vec![
                (10, domain_uuid(&request, "domainUUID")?),
                (20, Value::Struct(inner)),
            ];
            fields.extend(extras);
            Ok(Struct { fields })
        };
        match operation {
            Op::StartWorkflowExecution => {
                let start: ty::StartWorkflowExecutionRequest = typed(&request, "startRequest")?;
                let mut extras = start_extras(&start)?;
                extras.extend(partition_config_field(&request, 62));
                let envelope = env(start.to_thrift(), extras)?;
                self.history_typed::<ty::StartWorkflowExecutionResponse>(
                    "StartWorkflowExecution",
                    envelope,
                )
                .await
            }
            Op::SignalWithStartWorkflowExecution => {
                let inner: st::SignalWithStartWorkflowExecutionRequest =
                    typed(&request, "signalWithStartRequest")?;
                let envelope = env(inner.to_thrift(), partition_config_field(&request, 30))?;
                self.history_typed::<ty::StartWorkflowExecutionResponse>(
                    "SignalWithStartWorkflowExecution",
                    envelope,
                )
                .await
            }
            Op::SignalWorkflowExecution => {
                let inner: ty::SignalWorkflowExecutionRequest = typed(&request, "signalRequest")?;
                self.history_void("SignalWorkflowExecution", env(inner.to_thrift(), vec![])?)
                    .await
            }
            Op::TerminateWorkflowExecution => {
                let inner: ty::TerminateWorkflowExecutionRequest =
                    typed(&request, "terminateRequest")?;
                self.history_void(
                    "TerminateWorkflowExecution",
                    env(inner.to_thrift(), vec![])?,
                )
                .await
            }
            Op::RequestCancelWorkflowExecution => {
                let inner: st::RequestCancelWorkflowExecutionRequest =
                    typed(&request, "cancelRequest")?;
                self.history_void(
                    "RequestCancelWorkflowExecution",
                    env(inner.to_thrift(), vec![])?,
                )
                .await
            }
            Op::ResetWorkflowExecution => {
                let inner: ty::ResetWorkflowExecutionRequest = typed(&request, "resetRequest")?;
                self.history_typed::<ty::ResetWorkflowExecutionResponse>(
                    "ResetWorkflowExecution",
                    env(inner.to_thrift(), vec![])?,
                )
                .await
            }
            Op::DescribeWorkflowExecution => {
                let inner: st::DescribeWorkflowExecutionRequest = typed(&request, "request")?;
                self.history_typed::<st::DescribeWorkflowExecutionResponse>(
                    "DescribeWorkflowExecution",
                    env(inner.to_thrift(), vec![])?,
                )
                .await
            }
            Op::QueryWorkflow => {
                let inner: tk::QueryWorkflowRequest = typed(&request, "request")?;
                let reply = self
                    .history("QueryWorkflow", env(inner.to_thrift(), vec![])?)
                    .await?;
                // History's QueryWorkflowResponse wraps the public one at field 10.
                match reply.get(10) {
                    Some(Value::Struct(s)) => {
                        let response = tk::QueryWorkflowResponse::from_thrift(s).map_err(|e| {
                            internal(format!("invalid QueryWorkflow response: {e}"))
                        })?;
                        to_json(&response)
                    }
                    _ => Ok(serde_json::json!({})),
                }
            }
            Op::ResetStickyTaskList => {
                let execution: ty::WorkflowExecution = typed(&request, "execution")?;
                self.history_typed::<st::ResetStickyTaskListResponse>(
                    "ResetStickyTaskList",
                    env(execution.to_thrift(), vec![])?,
                )
                .await
            }
            Op::RefreshWorkflowTasks => {
                let inner: ty::RefreshWorkflowTasksRequest = typed(&request, "request")?;
                // The IDL spells this field `domainUIID` (still field 10).
                self.history_void(
                    "RefreshWorkflowTasks",
                    Struct {
                        fields: vec![
                            (10, domain_uuid(&request, "domainUIID")?),
                            (20, Value::Struct(inner.to_thrift())),
                        ],
                    },
                )
                .await
            }
            Op::RecordActivityTaskHeartbeat | Op::RecordActivityTaskHeartbeatByID => {
                let inner: tk::RecordActivityTaskHeartbeatRequest =
                    typed(&request, "heartbeatRequest")?;
                self.history_typed::<tk::RecordActivityTaskHeartbeatResponse>(
                    "RecordActivityTaskHeartbeat",
                    env(inner.to_thrift(), vec![])?,
                )
                .await
            }
            Op::RespondActivityTaskCompleted | Op::RespondActivityTaskCompletedByID => {
                let inner: tk::RespondActivityTaskCompletedRequest =
                    typed(&request, "completeRequest")?;
                self.history_void(
                    "RespondActivityTaskCompleted",
                    env(inner.to_thrift(), vec![])?,
                )
                .await
            }
            Op::RespondActivityTaskFailed | Op::RespondActivityTaskFailedByID => {
                let inner: tk::RespondActivityTaskFailedRequest = typed(&request, "failedRequest")?;
                self.history_void("RespondActivityTaskFailed", env(inner.to_thrift(), vec![])?)
                    .await
            }
            Op::RespondActivityTaskCanceled | Op::RespondActivityTaskCanceledByID => {
                let inner: tk::RespondActivityTaskCanceledRequest =
                    typed(&request, "cancelRequest")?;
                self.history_void(
                    "RespondActivityTaskCanceled",
                    env(inner.to_thrift(), vec![])?,
                )
                .await
            }
            Op::RespondDecisionTaskFailed => {
                let inner: tk::RespondDecisionTaskFailedRequest = typed(&request, "failedRequest")?;
                self.history_void("RespondDecisionTaskFailed", env(inner.to_thrift(), vec![])?)
                    .await
            }
            Op::PollForDecisionTask => self.poll_decision(&request).await,
            Op::PollForActivityTask => self.poll_activity(&request).await,
            Op::RespondDecisionTaskCompleted => self.respond_decision_completed(&request).await,
            Op::RespondQueryTaskCompleted => self.respond_query_completed(&request).await,
            Op::DescribeTaskList => self.describe_task_list(&request).await,
            Op::ListTaskListPartitions => self.list_task_list_partitions(&request).await,
            Op::GetTaskListsByDomain => self.get_task_lists_by_domain(&request).await,
            Op::GetWorkflowExecutionHistory => self.get_workflow_execution_history(request).await,
            Op::ExportWorkflowExecution => self.export_workflow_execution(request).await,
            Op::ListOpenWorkflowExecutions => self.list_visibility(&request, false).await,
            Op::ListClosedWorkflowExecutions => self.list_visibility(&request, true).await,
            Op::ListWorkflowExecutions => self.es_query_op(&request, EsOp::List).await,
            Op::ScanWorkflowExecutions => self.es_query_op(&request, EsOp::Scan).await,
            Op::CountWorkflowExecutions => self.es_query_op(&request, EsOp::Count).await,
            other => Err(crate::handler_workflow::unimplemented_operation(other.name()).into()),
        }
    }
}

#[tonic::async_trait]
impl crate::async_history::HistoryQueueClient for ProductionBackend {
    async fn enqueue(
        &self,
        request: cadence_proto::history::EnqueueAsyncWorkflowMessageRequest,
    ) -> Result<(), CadenceError> {
        let grpc = self
            .grpc
            .as_ref()
            .ok_or_else(|| bad_request("Feature not supported on TChannel"))?;
        let shard_id = request.shard_id;
        let timeout =
            cadence_service_core::header_forwarding::clamp_to_inbound_deadline(HISTORY_TIMEOUT);
        retry_history_call(
            || self.history_addr_for_shard(shard_id),
            |address| {
                let request = request.clone();
                async move {
                    let member_grpc = self.membership.get().and_then(|resolver| {
                        resolver
                            .history_host(&address)
                            .ok()
                            .flatten()
                            .map(|host| host.grpc_address)
                    });
                    grpc.enqueue_async_workflow_message(
                        &address,
                        member_grpc.as_deref(),
                        request,
                        cadence_service_core::header_forwarding::clamp_to_inbound_deadline(
                            HISTORY_TIMEOUT,
                        ),
                        &self.header_rules,
                    )
                    .await
                }
            },
            timeout,
        )
        .await
    }
}

/// History envelope `partitionConfig` (map<string,string>) when present.
fn partition_config_field(request: &serde_json::Value, id: i16) -> Vec<(i16, Value)> {
    let config: Option<std::collections::HashMap<String, String>> = request
        .get("partitionConfig")
        .and_then(|v| serde_json::from_value(v.clone()).ok());
    let mut fields = cadence_thrift::value::Fields::new();
    fields.omap_str_str(id, &config);
    fields.fields
}

/// Go `common.CreateHistoryStartWorkflowRequest`: first-decision backoff and
/// the retry expiration timestamp (History fields 60 and 50).
fn start_extras(
    start: &ty::StartWorkflowExecutionRequest,
) -> Result<Vec<(i16, Value)>, CadenceError> {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|e| internal(e.to_string()))?;
    let now_nanos = now.as_nanos() as i64;
    let delay = start.delay_start_seconds.unwrap_or(0);
    let jitter = start.jitter_start_seconds.unwrap_or(0);
    let first_run_at = start.first_run_at_timestamp.unwrap_or(0);
    let mut backoff = delay;
    if first_run_at > now_nanos {
        backoff = ((first_run_at - now_nanos) / 1_000_000_000) as i32;
    } else if !start.cron_schedule.is_empty() {
        let delayed = chrono::DateTime::from_timestamp(
            now.as_secs() as i64 + i64::from(delay),
            now.subsec_nanos(),
        )
        .ok_or_else(|| internal("invalid time"))?
        .naive_utc();
        backoff = cadence_common::cron::get_backoff_for_next_schedule_in_seconds(
            &start.cron_schedule,
            delayed,
            delayed,
            start.cron_overlap_policy.map(|p| p.value()),
            delayed,
            Duration::from_secs(jitter.max(0) as u64),
        )
        .map_err(bad_request)?
            + delay;
    } else if jitter > 0 {
        backoff += (uuid::Uuid::new_v4().as_u128() % (jitter as u128 + 1)) as i32;
    }
    let mut extras = vec![(60, Value::I32(backoff))];
    if let Some(policy) = &start.retry_policy {
        if policy.expiration_interval_in_seconds > 0 {
            let seconds = i64::from(policy.expiration_interval_in_seconds) + i64::from(backoff);
            let deadline = now_nanos + seconds * 1_000_000_000;
            // Go rounds to the millisecond.
            let rounded = (deadline + 500_000) / 1_000_000 * 1_000_000;
            extras.push((50, Value::I64(rounded)));
        }
    }
    Ok(extras)
}

impl WorkflowBackend for ProductionBackend {
    fn invoke<'a>(
        &'a self,
        operation: WorkflowOperation,
        request: serde_json::Value,
    ) -> BackendFuture<'a> {
        Box::pin(self.dispatch(operation, request))
    }

    #[cfg(test)]
    fn invoke_typed_reply<'a>(
        &'a self,
        operation: WorkflowOperation,
        request: serde_json::Value,
        _: Option<String>,
    ) -> crate::handler_workflow::WorkflowReplyFuture<'a> {
        use crate::handler_workflow::WorkflowReply;
        use WorkflowOperation as Op;

        Box::pin(async move {
            let response: Box<dyn ToThrift + Send> = match operation {
                Op::PollForDecisionTask => Box::new(self.poll_decision_typed(&request).await?),
                Op::RespondDecisionTaskCompleted => {
                    match FIXTURE_COMPLETION.try_with(std::sync::Arc::clone) {
                        Ok(completion) => {
                            Box::new(self.complete_decision(&request, &completion).await?)
                        }
                        Err(_) => Box::new(self.respond_decision_completed_typed(&request).await?),
                    }
                }
                Op::GetWorkflowExecutionHistory => {
                    Box::new(self.get_workflow_execution_history_typed(request).await?)
                }
                _ => {
                    return self
                        .dispatch(operation, request)
                        .await
                        .map(WorkflowReply::Json)
                }
            };
            Ok(WorkflowReply::Thrift(response))
        })
    }
}

/// `WorkflowApi` installed into the shared transports: the ported Go
/// `WorkflowHandler` over the production History/Matching backend.
pub struct HandlerApi {
    handler: crate::handler_workflow::Handler<
        crate::wrappers::redirection_runtime::ForwardingBackend<ProductionBackend>,
    >,
    admin_auth: AdminAccessControl,
    schedule_redirect: Option<crate::wrappers::redirection_runtime::ScheduleRedirect>,
    domain_guard: crate::domain_guard::DomainGuard,
    admin_metrics: crate::wrappers::metrics_sink::SinkAdminMetrics,
    visibility_producer: Option<(crate::async_kafka::KafkaProducer, bool)>,
    matching_backend: ProductionBackend,
    dynamic_config:
        std::sync::Arc<std::sync::Mutex<cadence_service_core::admin::DynamicConfigOverlay>>,
}

/// Go `accesscontrolled.NewAdminHandler`: every Admin method needs
/// `PermissionAdmin` except `DescribeCluster` (`PermissionRead`).
struct AdminAccessControl(std::sync::Arc<SelectedAuthorizer>);

impl cadence_service_core::workflow_api::AdminAuthorizer for AdminAccessControl {
    fn authorize_admin(
        &self,
        api: &str,
        token: &str,
    ) -> Result<(), cadence_service_core::workflow_api::AdminAuthError> {
        use crate::wrappers::accesscontrolled::{Attributes, Authorizer, Decision, Permission};
        use cadence_service_core::workflow_api::AdminAuthError;
        let attributes = Attributes {
            operation: api.to_owned(),
            permission: Some(if api == "DescribeCluster" {
                Permission::Read
            } else {
                Permission::Admin
            }),
            auth_token: token.to_owned(),
            ..Default::default()
        };
        match self.0.authorize(&attributes) {
            Err(e) => Err(AdminAuthError::Failed(e)),
            Ok(Decision::Allow) => Ok(()),
            Ok(Decision::Deny) => Err(AdminAuthError::Denied("Request unauthorized.".into())),
        }
    }

    fn authorize_domain_api(
        &self,
        api: &str,
        domain: &str,
        token: &str,
    ) -> Result<(), cadence_service_core::workflow_api::AdminAuthError> {
        use crate::wrappers::accesscontrolled::{Attributes, Authorizer, Decision, Permission};
        use cadence_service_core::workflow_api::AdminAuthError;
        let permission = match api {
            "DescribeDomain" => Permission::Read,
            "FailoverDomain" => Permission::Write,
            "RegisterDomain" | "UpdateDomain" | "DeprecateDomain" | "DeleteDomain" => {
                Permission::Admin
            }
            _ => return Ok(()),
        };
        let attributes = Attributes {
            operation: api.to_owned(),
            permission: Some(permission),
            domain: domain.to_owned(),
            auth_token: token.to_owned(),
            ..Default::default()
        };
        match self.0.authorize(&attributes) {
            Err(e) => Err(AdminAuthError::Failed(e)),
            Ok(Decision::Allow) => Ok(()),
            Ok(Decision::Deny) => Err(AdminAuthError::Denied("Request unauthorized.".into())),
        }
    }
}

/// Shares one `SelectedAuthorizer` between the Workflow and Admin wrappers.
struct SharedAuthorizer(std::sync::Arc<SelectedAuthorizer>);

impl crate::wrappers::accesscontrolled::Authorizer for SharedAuthorizer {
    type Error = String;

    fn authorize(
        &self,
        attributes: &crate::wrappers::accesscontrolled::Attributes,
    ) -> Result<crate::wrappers::accesscontrolled::Decision, Self::Error> {
        crate::wrappers::accesscontrolled::Authorizer::authorize(&*self.0, attributes)
    }
}

impl std::fmt::Debug for HandlerApi {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("HandlerApi")
    }
}

impl HandlerApi {
    async fn call_reply(
        &self,
        operation: &str,
        request: serde_json::Value,
        ctx: cadence_service_core::workflow_api::CallerContext,
        inner: bool,
        thrift: bool,
    ) -> Result<crate::handler_workflow::WorkflowReply, CadenceError> {
        let (isolation_group, partition_config) =
            crate::production_hooks::context_from_headers(&ctx.headers)?;
        let caller = crate::handler_workflow::CallerMetadata {
            isolation_group,
            partition_config,
            deadline: ctx.deadline,
            original_headers: ctx.headers.clone(),
            transport_caller: ctx
                .headers
                .get("rpc-caller")
                .or_else(|| ctx.headers.get("cn"))
                .cloned()
                .unwrap_or_default(),
            transport: ctx.transport.to_owned(),
            ..crate::handler_workflow::CallerMetadata::from_sdk_headers(&ctx.headers)
        };
        let inbound = ctx.headers.clone();
        cadence_persistence::caller_type::scope_from_headers(
            &ctx.headers,
            cadence_service_core::header_forwarding::INBOUND_DEADLINE.scope(
                ctx.deadline,
                cadence_service_core::header_forwarding::INBOUND_HEADERS.scope(
                    inbound,
                    async move {
                        if inner {
                            self.handler
                                .dispatch_inner_with_metadata(operation, request, &caller)
                                .await
                                .map(crate::handler_workflow::WorkflowReply::Json)
                        } else {
                            self.handler
                                .dispatch_reply_with_metadata(operation, request, &caller, thrift)
                                .await
                        }
                    },
                ),
            ),
        )
        .await
    }
}

#[cfg(test)]
tokio::task_local! {
    pub(crate) static FIXTURE_COMPLETION: std::sync::Arc<tk::RespondDecisionTaskCompletedRequest>;
}

impl cadence_service_core::workflow_api::WorkflowApi for HandlerApi {
    fn cancel_outstanding_polls(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async {
            let enabled = self.dynamic_config.lock().is_ok_and(|config| {
                cadence_persistence::dynamic_config::boolean(
                    config.property_values("frontend.cancelOutstandingPollsOnShutdown"),
                    None,
                    false,
                )
            });
            if enabled {
                self.matching_backend.cancel_matching_polls().await;
            }
        })
    }

    fn admin_delete_visibility<'a>(
        &'a self,
        domain_id: &'a str,
        execution: &'a cadence_api::types::WorkflowExecution,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Option<bool>> + Send + 'a>> {
        Box::pin(async move {
            let (producer, pinot) = self.visibility_producer.as_ref()?;
            let payload = if *pinot {
                serde_json::json!({
                    "DomainID": domain_id,
                    "WorkflowID": execution.workflow_id,
                    "RunID": execution.run_id,
                    "IsDeleted": true,
                    "EventTimeMs": chrono::Utc::now().timestamp_millis(),
                })
                .to_string()
                .into_bytes()
            } else {
                cadence_thrift::encode_visibility_delete(
                    domain_id,
                    &execution.workflow_id,
                    &execution.run_id,
                    i64::MAX,
                )
            };
            Some(
                producer
                    .publish_visibility(&execution.workflow_id, payload)
                    .await
                    .is_ok(),
            )
        })
    }

    fn domain_validator(&self) -> Option<&dyn cadence_service_core::workflow_api::DomainValidator> {
        Some(&self.domain_guard)
    }

    fn admin_authorizer(&self) -> Option<&dyn cadence_service_core::workflow_api::AdminAuthorizer> {
        Some(&self.admin_auth)
    }

    fn admin_metrics(&self) -> Option<&dyn cadence_service_core::workflow_api::AdminMetrics> {
        Some(&self.admin_metrics)
    }

    fn serves(&self, operation: &str) -> bool {
        WorkflowOperation::from_name(operation).is_some_and(|op| op != WorkflowOperation::Health)
    }

    fn observe_local(
        &self,
        operation: &str,
        request: &serde_json::Value,
        elapsed: std::time::Duration,
        error: Option<i32>,
    ) {
        self.handler
            .observe_local(operation, request, elapsed, error);
    }

    fn call<'a>(
        &'a self,
        operation: &'a str,
        request: serde_json::Value,
        ctx: cadence_service_core::workflow_api::CallerContext,
    ) -> cadence_service_core::workflow_api::ApiFuture<'a> {
        Box::pin(async move {
            self.call_reply(operation, request, ctx, false, false)
                .await
                .map(crate::handler_workflow::WorkflowReply::into_json)
        })
    }

    fn call_inner<'a>(
        &'a self,
        operation: &'a str,
        request: serde_json::Value,
        ctx: cadence_service_core::workflow_api::CallerContext,
    ) -> cadence_service_core::workflow_api::ApiFuture<'a> {
        Box::pin(async move {
            self.call_reply(operation, request, ctx, true, false)
                .await
                .map(crate::handler_workflow::WorkflowReply::into_json)
        })
    }

    #[cfg(test)]
    fn fixture_uses_typed_reply(
        &self,
        operation: &str,
        _: &cadence_service_core::workflow_api::CallerContext,
    ) -> bool {
        crate::frontend_budget::uses_typed_reply(operation)
    }

    #[cfg(test)]
    fn fixture_thrift_response<'a>(
        &'a self,
        operation: &'a str,
        request: serde_json::Value,
        ctx: cadence_service_core::workflow_api::CallerContext,
    ) -> cadence_service_core::workflow_api::FixtureThriftFuture<'a> {
        use crate::handler_workflow::WorkflowReply;
        use cadence_service_core::workflow_api::FixtureReply;

        Box::pin(async move {
            self.call_reply(operation, request, ctx, false, true)
                .await
                .map(|reply| match reply {
                    WorkflowReply::Json(value) => FixtureReply::Json(value),
                    WorkflowReply::Thrift(value) => FixtureReply::Typed(value),
                })
        })
    }

    #[cfg(test)]
    fn fixture_uses_typed_completion(&self) -> bool {
        crate::frontend_budget::uses_typed_completion()
    }

    #[cfg(test)]
    fn fixture_thrift_completion(
        &self,
        request: tk::RespondDecisionTaskCompletedRequest,
        ctx: cadence_service_core::workflow_api::CallerContext,
    ) -> cadence_service_core::workflow_api::FixtureThriftFuture<'_> {
        // The local fixture runs the normal admission wrappers. Only these
        // fields are read by policy for decision completion.
        let mut policy = serde_json::Map::new();
        if !request.task_token.is_empty() {
            policy.insert(
                "taskToken".into(),
                cadence_api::b64::encode_bytes(&request.task_token).into(),
            );
        }
        if !request.identity.is_empty() {
            policy.insert("identity".into(), request.identity.clone().into());
        }
        if !request.decisions.is_empty() {
            policy.insert(
                "decisions".into(),
                serde_json::Value::Array(vec![serde_json::Value::Null; request.decisions.len()]),
            );
        }
        Box::pin(FIXTURE_COMPLETION.scope(
            std::sync::Arc::new(request),
            self.fixture_thrift_response("RespondDecisionTaskCompleted", policy.into(), ctx),
        ))
    }

    fn redirect<'a>(
        &'a self,
        operation: &'a str,
        request: &'a serde_json::Value,
        ctx: &'a cadence_service_core::workflow_api::CallerContext,
    ) -> cadence_service_core::workflow_api::RedirectFuture<'a> {
        Box::pin(async move {
            match &self.schedule_redirect {
                Some(redirect) => redirect.route(operation, request, &ctx.headers).await,
                None => Ok(None),
            }
        })
    }

    fn redirect_with_local<'a>(
        &'a self,
        operation: &'a str,
        request: &'a serde_json::Value,
        ctx: &'a cadence_service_core::workflow_api::CallerContext,
        local: cadence_service_core::workflow_api::LocalCall,
    ) -> cadence_service_core::workflow_api::RedirectLocalFuture<'a> {
        Box::pin(async move {
            match &self.schedule_redirect {
                Some(redirect) => {
                    redirect
                        .route_with_local(operation, request, &ctx.headers, local)
                        .await
                }
                None => Ok(cadence_service_core::workflow_api::RedirectedReply::Local(
                    (*local)().await,
                )),
            }
        })
    }
}

fn service_addr(
    config: &cadence_service_core::config::Config,
    service: &str,
    env: &str,
    default_port: u16,
) -> String {
    if let Ok(addr) = std::env::var(env) {
        return addr;
    }
    let rpc = config.services.get(service).map(|s| &s.rpc);
    let host = rpc
        .map(|r| r.host.as_str())
        .filter(|h| !h.is_empty())
        .or_else(|| {
            rpc.map(|r| r.bind_on_ip.as_str())
                .filter(|ip| !ip.is_empty() && *ip != "0.0.0.0")
        })
        .unwrap_or("127.0.0.1");
    let port = rpc
        .map(|r| r.port)
        .filter(|p| *p != 0)
        .unwrap_or(default_port);
    format!("{host}:{port}")
}

/// Live `frontend.validSearchAttributes` + validator limits (Go `SearchAttributesValidator`).
struct ProdSearchAttributes {
    state: cadence_service_core::handlers::AppState,
}

impl crate::handler_workflow::SearchAttributeProvider for ProdSearchAttributes {
    fn valid_search_attributes(
        &self,
    ) -> std::collections::HashMap<String, cadence_api::enums::IndexedValueType> {
        cadence_service_core::admin::valid_search_attributes(&self.state.admin)
    }

    fn search_attribute_limits(&self, domain: &str) -> crate::search_attr_validator::Limits {
        let d = crate::search_attr_validator::Limits::default();
        let Ok(o) = self.state.admin.dynamic_config.lock() else {
            return d;
        };
        let int = |key: &str, default: i64| {
            cadence_persistence::dynamic_config::integer(
                o.property_values(key),
                Some(domain),
                default,
            )
        };
        crate::search_attr_validator::Limits {
            number_of_keys: int(
                "frontend.searchAttributesNumberOfKeysLimit",
                d.number_of_keys,
            ),
            size_of_value: int("frontend.searchAttributesSizeOfValueLimit", d.size_of_value),
            total_size: int("frontend.searchAttributesTotalSizeLimit", d.total_size),
        }
    }

    fn validation_enabled(&self) -> bool {
        self.state.admin.dynamic_config.lock().map_or(true, |o| {
            cadence_persistence::dynamic_config::boolean(
                o.property_values("frontend.enableQueryAttributeValidation"),
                None,
                true,
            )
        })
    }
}

impl crate::handler_workflow::VisibilityQueryValidator for ProdSearchAttributes {
    fn validate_query(&self, query: &str) -> Result<String, CadenceError> {
        use crate::handler_workflow::SearchAttributeProvider;
        crate::es_query::validate_query(
            query,
            &self.valid_search_attributes(),
            self.validation_enabled(),
        )
        .map_err(crate::workflow_visibility::map_query_error)
    }
}

type SharedOverlay =
    std::sync::Arc<std::sync::Mutex<cadence_service_core::admin::DynamicConfigOverlay>>;

fn overlay_integer(overlay: &SharedOverlay, key: &str, domain: &str, default: i64) -> i64 {
    overlay.lock().map_or(default, |o| {
        cadence_persistence::dynamic_config::integer(o.property_values(key), Some(domain), default)
    })
}

/// Go `limit.blobSize.error` (2 MiB) / `limit.blobSize.warn` (256 KiB)
/// with the warning log of `common.CheckEventBlobSizeLimit`.
struct DynamicBlobSizePolicy(SharedOverlay);

impl crate::handler_workflow::WorkflowBlobSizePolicy for DynamicBlobSizePolicy {
    fn error_limit(&self, domain: &str) -> usize {
        overlay_integer(&self.0, "limit.blobSize.error", domain, 2 * 1024 * 1024).max(0) as usize
    }

    fn warning_limit(&self, domain: &str) -> usize {
        overlay_integer(&self.0, "limit.blobSize.warn", domain, 256 * 1024).max(0) as usize
    }

    fn observe(&self, m: crate::handler_workflow::WorkflowBlobSizeMeasurement) {
        use crate::handler_workflow::BlobSizeOutcome;
        if m.configured_warning_above_error {
            eprintln!(
                "WARN Error limit is less than warn limit. domain={} domainID={}",
                m.domain, m.domain_id
            );
        }
        match m.outcome {
            BlobSizeOutcome::WithinWarningLimit => {}
            BlobSizeOutcome::Warning => eprintln!(
                "WARN Blob size exceeds limit. operation={} domain={} domainID={} workflowID={} runID={} size={} limit={}",
                m.operation, m.domain, m.domain_id, m.workflow_id, m.run_id, m.actual_size, m.warning_limit
            ),
            BlobSizeOutcome::Exceeded => eprintln!(
                "ERROR Blob size exceeds limit. operation={} domain={} domainID={} workflowID={} runID={} size={} limit={}",
                m.operation, m.domain, m.domain_id, m.workflow_id, m.run_id, m.actual_size, m.error_limit
            ),
        }
    }
}

/// Go `system.disallowQuery` (domain filtered).
struct DynamicQueryPolicy(SharedOverlay);

impl crate::handler_workflow::WorkflowQueryPolicy for DynamicQueryPolicy {
    fn query_disallowed(&self, domain: &str) -> bool {
        self.0.lock().is_ok_and(|o| {
            cadence_persistence::dynamic_config::boolean(
                o.property_values("system.disallowQuery"),
                Some(domain),
                false,
            )
        })
    }
}

/// Go `client/matching` load-balancer dynamic config (Frontend matching client).
struct FrontendLbConfig {
    overlay: SharedOverlay,
    domains: std::sync::Arc<dyn crate::handler_workflow::WorkflowDomainLookup>,
}

impl FrontendLbConfig {
    fn tl_int(&self, key: &str, domain: &str, task_list: &str, task_type: i32) -> i64 {
        self.overlay.lock().map_or(1, |o| {
            cadence_persistence::dynamic_config::task_list_integer(
                o.property_values(key),
                Some(domain),
                task_list,
                task_type,
                1,
            )
        })
    }
}

impl cadence_common::matching_lb::LbDynamicConfig for FrontendLbConfig {
    fn domain_name(&self, domain_id: &str) -> Option<String> {
        self.domains.domain_name(domain_id).ok().flatten()
    }
    fn num_read_partitions(&self, domain: &str, task_list: &str, task_type: i32) -> i64 {
        self.tl_int(
            "matching.numTasklistReadPartitions",
            domain,
            task_list,
            task_type,
        )
    }
    fn num_write_partitions(&self, domain: &str, task_list: &str, task_type: i32) -> i64 {
        self.tl_int(
            "matching.numTasklistWritePartitions",
            domain,
            task_list,
            task_type,
        )
    }
    fn read_from_cache(&self, domain: &str, task_list: &str, task_type: i32) -> bool {
        self.overlay.lock().is_ok_and(|o| {
            cadence_persistence::dynamic_config::task_list_boolean(
                o.property_values("matching.enableGetNumberOfPartitionsFromCache"),
                Some(domain),
                task_list,
                task_type,
                false,
            )
        })
    }
    /// Go `GetStringPropertyFilteredByTaskListInfo(TasklistLoadBalancerStrategy)`.
    fn strategy(&self, domain: &str, task_list: &str, task_type: i32) -> String {
        self.overlay.lock().map_or_else(
            |_| "weighted".to_owned(),
            |o| {
                cadence_persistence::dynamic_config::task_list_string(
                    o.property_values("system.tasklistLoadBalancerStrategy"),
                    Some(domain),
                    task_list,
                    task_type,
                    "weighted",
                )
            },
        )
    }
    fn isolation_assignment_enabled(&self, domain: &str) -> bool {
        self.overlay.lock().is_ok_and(|o| {
            cadence_persistence::dynamic_config::boolean(
                o.property_values("matching.enablePartitionIsolationGroupAssignment"),
                Some(domain),
                false,
            )
        })
    }
}

/// Go `frontend.historyMaxPageSize` (domain filtered, default 1000).
struct DynamicHistoryPageSize(SharedOverlay);

impl crate::handler_workflow::HistoryPageSizePolicy for DynamicHistoryPageSize {
    fn maximum_page_size(&self, domain: &str) -> i32 {
        overlay_integer(&self.0, "frontend.historyMaxPageSize", domain, 1000) as i32
    }
}

/// Go `frontend.sendRawWorkflowHistory` (domain filtered, default false).
struct DynamicRawHistory(SharedOverlay);

impl crate::handler_workflow::RawHistoryPolicy for DynamicRawHistory {
    fn send_raw_history(&self, domain: &str) -> bool {
        self.0.lock().is_ok_and(|o| {
            cadence_persistence::dynamic_config::boolean(
                o.property_values("frontend.sendRawWorkflowHistory"),
                Some(domain),
                false,
            )
        })
    }
}

/// Go `frontend.disableListVisibilityByFilter` (domain filtered, default false).
struct DynamicVisibilityFilterPolicy(SharedOverlay);

impl crate::handler_workflow::VisibilityFilterPolicy for DynamicVisibilityFilterPolicy {
    fn filters_disabled(&self, domain: &str) -> bool {
        self.0.lock().is_ok_and(|o| {
            cadence_persistence::dynamic_config::boolean(
                o.property_values("frontend.disableListVisibilityByFilter"),
                Some(domain),
                false,
            )
        })
    }
}

/// Go `frontend.emitSignalNameMetricsTag` (domain filtered, default false).
struct DynamicSignalNameMetrics(SharedOverlay);

impl crate::handler_workflow::SignalNameMetricsPolicy for DynamicSignalNameMetrics {
    fn emit_signal_name_tag(&self, domain: &str) -> bool {
        self.0.lock().is_ok_and(|o| {
            cadence_persistence::dynamic_config::boolean(
                o.property_values("frontend.emitSignalNameMetricsTag"),
                Some(domain),
                false,
            )
        })
    }
}

/// Go `frontend.decisionResultCountLimit` (domain filtered, default 0 = off).
struct DynamicDecisionResultLimit(SharedOverlay);

impl crate::handler_workflow::DecisionResultLimitPolicy for DynamicDecisionResultLimit {
    fn decision_result_count_limit(&self, domain: &str) -> i64 {
        overlay_integer(&self.0, "frontend.decisionResultCountLimit", domain, 0)
    }
}

/// Build the production WorkflowService for the Frontend launcher.
pub fn build_workflow_api(
    ctx: cadence_matching::launcher::FrontendHookContext,
) -> anyhow::Result<cadence_service_core::workflow_api::SharedWorkflowApi> {
    let history = service_addr(
        &ctx.config,
        "history",
        "CADENCE_HISTORY_TCHANNEL_ADDR",
        7934,
    );
    let matching = service_addr(
        &ctx.config,
        "matching",
        "CADENCE_MATCHING_TCHANNEL_ADDR",
        7935,
    );
    let grpc_port = |service: &str, env: &str, default: u16| {
        if let Some(p) = std::env::var(env).ok().and_then(|v| v.parse::<u16>().ok()) {
            return p;
        }
        ctx.config
            .services
            .get(service)
            .map(|s| s.rpc.grpc_port)
            .filter(|p| *p != 0)
            .unwrap_or(default)
    };
    let grpc_outbound = crate::grpc_outbound::GrpcOutbound::new(
        {
            let overlay = ctx.state.admin.dynamic_config.clone();
            std::sync::Arc::new(move || {
                overlay
                    .lock()
                    .map_or(crate::grpc_outbound::ENABLE_GRPC_OUTBOUND_DEFAULT, |o| {
                        cadence_persistence::dynamic_config::boolean(
                            o.property_values(crate::grpc_outbound::ENABLE_GRPC_OUTBOUND_KEY),
                            None,
                            crate::grpc_outbound::ENABLE_GRPC_OUTBOUND_DEFAULT,
                        )
                    })
            })
        },
        grpc_port("history", "CADENCE_HISTORY_GRPC_PORT", 7834),
        grpc_port("matching", "CADENCE_MATCHING_GRPC_PORT", 7835),
    );
    println!(
        "Cadence frontend outbound transport to History/Matching: {:?} (system.enableGRPCOutbound)",
        grpc_outbound.transport()
    );
    let lookup: std::sync::Arc<dyn crate::handler_workflow::WorkflowDomainLookup> =
        std::sync::Arc::new(
            crate::handler_workflow::PersistenceWorkflowDomainLookup::new(
                ctx.state.domain_manager.clone(),
            ),
        );
    // Go `getForwardingRules`: dynamic `admin.HeaderForwardingRules` (default:
    // everything except `grpc-*`), falling back to static config when empty.
    let header_rules = {
        let dynamic = {
            let overlay = ctx.state.admin.dynamic_config.clone();
            overlay.lock().map_or(None, |o| {
                cadence_persistence::dynamic_config::json_list(
                    o.property_values("admin.HeaderForwardingRules"),
                )
            })
        };
        let rules = cadence_service_core::header_forwarding::resolve_rules(
            dynamic.as_deref(),
            &ctx.config.header_forwarding_rules,
        )
        .map_err(anyhow::Error::msg)?;
        cadence_service_core::header_forwarding::install_rules(rules.clone());
        rules
    };
    let mut backend = ProductionBackend::new(history, matching)
        .with_grpc_outbound(grpc_outbound)
        .with_header_rules(header_rules)
        .with_domains(lookup.clone())
        .with_history_page_size_policy(std::sync::Arc::new(DynamicHistoryPageSize(
            ctx.state.admin.dynamic_config.clone(),
        )))
        .with_matching_load_balancer(std::sync::Arc::new(
            cadence_common::matching_lb::MatchingLoadBalancer::new(std::sync::Arc::new(
                FrontendLbConfig {
                    overlay: ctx.state.admin.dynamic_config.clone(),
                    domains: lookup.clone(),
                },
            )),
        ))
        .with_history_routing(
            ctx.state.admin.membership.clone(),
            ctx.state.num_history_shards,
        );
    if let Some(store) = ctx.state.history_node_store.clone() {
        backend = backend.with_history_access(crate::workflow_matching::HistoryAccess::new(
            store,
            ctx.config.persistence.num_history_shards,
        ));
    }
    if let Some(store) = ctx.state.visibility_store.clone() {
        backend = backend.with_visibility_store(store);
        let (o1, o2) = (
            ctx.state.admin.dynamic_config.clone(),
            ctx.state.admin.dynamic_config.clone(),
        );
        backend = backend.with_list_sampler(std::sync::Arc::new(
            crate::workflow_visibility::ListSampler::new(
                std::sync::Arc::new(move || {
                    o1.lock().is_ok_and(|o| {
                        cadence_persistence::dynamic_config::boolean(
                            o.property_values("system.enableVisibilitySampling"),
                            None,
                            false,
                        )
                    })
                }),
                std::sync::Arc::new(move |d: &str| {
                    o2.lock().map_or(10, |o| {
                        cadence_persistence::dynamic_config::integer(
                            o.property_values("frontend.visibilityListMaxQPS"),
                            Some(d),
                            10,
                        )
                    })
                }),
            ),
        ));
    }
    let advanced_visibility_limiter = || {
        let rate = ctx.state.admin.dynamic_config.clone();
        let bypass = rate.clone();
        cadence_persistence::rate_limited::PersistenceLimiter::build_with_bypass(
            std::sync::Arc::new(move || {
                rate.lock().map_or(2000, |overlay| {
                    cadence_persistence::dynamic_config::integer(
                        overlay.property_values("frontend.persistenceMaxQPS"),
                        None,
                        2000,
                    )
                })
            }),
            std::sync::Arc::new(|| 0),
            std::sync::Arc::new(|| Err(())),
            Some(std::sync::Arc::new(move || {
                bypass.lock().map_or_else(
                    |_| Vec::new(),
                    |overlay| {
                        cadence_persistence::dynamic_config::string_list_lenient(
                            overlay.property_values("system.rateLimiterBypassCallerTypes"),
                        )
                    },
                )
            })),
        )
    };
    if let Some(cfg) = ctx.config.persistence.pinot_visibility() {
        let state = ctx.state.clone();
        let cols_overlay = ctx.state.admin.dynamic_config.clone();
        let store_overlay = ctx.state.admin.dynamic_config.clone();
        backend = backend.with_pinot_visibility(crate::pinot_visibility::PinotBinding {
            limiter: advanced_visibility_limiter(),
            client: cadence_service_core::pinot::client::PinotClient::from_config(
                &cfg.broker,
                &cfg.table,
                &cfg.service_name,
            ),
            attrs: std::sync::Arc::new(move || {
                cadence_service_core::admin::valid_search_attributes(&state.admin)
            }),
            optimized_columns: std::sync::Arc::new(move || {
                cols_overlay.lock().map_or_else(
                    |_| Default::default(),
                    |o| {
                        cadence_persistence::dynamic_config::map_property(
                            o.property_values("frontend.pinotOptimizedQueryColumns"),
                            Default::default(),
                        )
                        .into_keys()
                        .collect()
                    },
                )
            }),
            read_store: std::sync::Arc::new(move |domain: &str| {
                store_overlay.lock().map_or_else(
                    |_| "es".to_owned(),
                    |o| {
                        cadence_persistence::dynamic_config::string_domain(
                            o.property_values("system.readVisibilityStoreName"),
                            domain,
                            "es",
                        )
                    },
                )
            }),
        });
    }
    match cadence_service_core::es_mapping::search_client_from_persistence(&ctx.config.persistence)
    {
        Ok(Some((client, index))) => {
            let state = ctx.state.clone();
            let overlay = ctx.state.admin.dynamic_config.clone();
            let window = overlay.lock().map_or(10000, |o| {
                cadence_persistence::dynamic_config::integer(
                    o.property_values("frontend.esIndexMaxResultWindow"),
                    None,
                    10000,
                )
            });
            let store_overlay = overlay.clone();
            backend = backend.with_es_visibility(crate::workflow_visibility::EsBinding {
                limiter: advanced_visibility_limiter(),
                store_name: if ctx.config.persistence.advanced_visibility_store == "os-visibility" {
                    "os"
                } else {
                    "es"
                },
                es: std::sync::Arc::new(crate::es_visibility::EsVisibility::new(
                    std::sync::Arc::new(client),
                    index,
                    window,
                )),
                attrs: std::sync::Arc::new(move || {
                    cadence_service_core::admin::valid_search_attributes(&state.admin)
                }),
                read_store: std::sync::Arc::new(move |domain: &str| {
                    store_overlay.lock().map_or_else(
                        |_| "es".to_owned(),
                        |o| {
                            cadence_persistence::dynamic_config::string_domain(
                                o.property_values("system.readVisibilityStoreName"),
                                domain,
                                "es",
                            )
                        },
                    )
                }),
            });
        }
        Ok(None) => {}
        Err(e) => return Err(anyhow::anyhow!(e)),
    }
    let version_check_enabled: std::sync::Arc<dyn Fn() -> bool + Send + Sync> = {
        let overlay = ctx.state.admin.dynamic_config.clone();
        std::sync::Arc::new(move || {
            overlay.lock().is_ok_and(|overlay| {
                cadence_persistence::dynamic_config::boolean(
                    overlay.property_values("frontend.enableClientVersionCheck"),
                    None,
                    false,
                )
            })
        })
    };
    let overlay = ctx.state.admin.dynamic_config.clone();
    let read_rps = |key: &'static str, default: i64, per_domain: bool| {
        let overlay = overlay.clone();
        move |domain: &str| -> f64 {
            let guard = overlay.lock();
            guard.map_or(default as f64, |o| {
                let domain = per_domain.then_some(domain);
                cadence_persistence::dynamic_config::integer(
                    o.property_values(key),
                    domain,
                    default,
                ) as f64
            })
        }
    };
    // Go: NewMultiStageRateLimiter(dynamic(instance rps), perMember(global
    // domain rps, per-instance domain rps), perMember(task list ...)).
    // Member count is the live Frontend ring size (Go `resolver.MemberCount`);
    // lookup errors or an empty ring fall back to the instance limit.
    let member_slot = ctx.state.admin.membership.clone();
    let member_count = move || -> usize {
        member_slot
            .get()
            .and_then(|m| m.members("cadence-frontend").ok())
            .map_or(0, |m| m.len())
    };
    let read_tl_rps = |key: &'static str, default: i64| {
        let overlay = overlay.clone();
        move |domain: &str, task_list: &str| -> f64 {
            let guard = overlay.lock();
            guard.map_or(default as f64, |o| {
                cadence_persistence::dynamic_config::task_list_integer(
                    o.property_values(key),
                    Some(domain),
                    task_list,
                    0,
                    default,
                ) as f64
            })
        }
    };
    let unlimited = crate::wrappers::quota_policy::UNLIMITED_RPS as i64;
    let member_count = std::sync::Arc::new(member_count);
    let aggregators: std::sync::Arc<dyn crate::global_ratelimit::AggregatorClient> =
        std::sync::Arc::new(crate::global_ratelimit::HistoryAggregators::new(
            backend.clone(),
            ctx.state.admin.membership.clone(),
            String::new(),
        ));
    let key_mode: std::sync::Arc<dyn Fn(&str) -> String + Send + Sync> = {
        let overlay = overlay.clone();
        std::sync::Arc::new(move |key: &str| {
            overlay.lock().map_or_else(
                |_| "disabled".to_owned(),
                |o| {
                    cadence_persistence::dynamic_config::string_ratelimit_key(
                        o.property_values("frontend.globalRatelimiterMode"),
                        key,
                        "disabled",
                    )
                },
            )
        })
    };
    let update_interval: std::sync::Arc<dyn Fn() -> std::time::Duration + Send + Sync> = {
        let overlay = overlay.clone();
        std::sync::Arc::new(move || {
            let nanos = overlay.lock().map_or(3_000_000_000, |o| {
                cadence_persistence::dynamic_config::duration(
                    o.property_values("frontend.globalRatelimiterUpdateInterval"),
                    None,
                    3_000_000_000,
                )
            });
            std::time::Duration::from_nanos(nanos.max(1_000_000) as u64)
        })
    };
    let mut collection_handles = Vec::new();
    let mut policy = |global: (&'static str, i64),
                      domain: (&'static str, i64),
                      global_domain: &'static str,
                      tl: Option<(&'static str, &'static str, i64)>,
                      names: (&'static str, &'static str)| {
        use crate::wrappers::quota_policy::per_member;
        let global_rps = read_rps(global.0, global.1, false);
        let domain_rps = std::sync::Arc::new(read_rps(domain.0, domain.1, true));
        let global_domain_rps = std::sync::Arc::new(read_rps(global_domain, unlimited, true));
        let (count_a, count_b, count_c, count_d) = (
            member_count.clone(),
            member_count.clone(),
            member_count.clone(),
            member_count.clone(),
        );
        let (gd_a, gd_b, gd_c) = (
            global_domain_rps.clone(),
            global_domain_rps.clone(),
            global_domain_rps.clone(),
        );
        let (dr_a, dr_b) = (domain_rps.clone(), domain_rps.clone());
        let mut p = crate::wrappers::quota_policy::TokenBucketPolicy::new(
            std::sync::Arc::new(move || global_rps("")),
            std::sync::Arc::new(move |d: &str| per_member((*gd_a)(d), (*dr_a)(d), (*count_a)())),
        );
        let domain_collection = crate::global_ratelimit::Collection::new(
            names.0,
            update_interval.clone(),
            std::sync::Arc::new(move |d: &str| (*gd_b)(d)),
            std::sync::Arc::new(move |d: &str| per_member((*gd_c)(d), (*dr_b)(d), (*count_c)())),
            key_mode.clone(),
            aggregators.clone(),
        );
        let mut tl_collection = None;
        if let Some((instance_key, global_key, default)) = tl {
            let instance = std::sync::Arc::new(read_tl_rps(instance_key, default));
            let shared = std::sync::Arc::new(read_tl_rps(global_key, unlimited));
            let (instance_b, shared_b) = (instance.clone(), shared.clone());
            p = p.with_task_list_rps(std::sync::Arc::new(move |d: &str, t: &str| {
                per_member((*shared)(d, t), (*instance)(d, t), (*count_b)())
            }));
            let split = |key: &str| -> (String, String) {
                key.split_once('/')
                    .map(|(d, t)| (d.to_owned(), t.to_owned()))
                    .unwrap_or_default()
            };
            let shared_c = shared_b.clone();
            tl_collection = Some(crate::global_ratelimit::Collection::new(
                names.1,
                update_interval.clone(),
                std::sync::Arc::new(move |k: &str| {
                    let (d, t) = split(k);
                    (*shared_b)(&d, &t)
                }),
                std::sync::Arc::new(move |k: &str| {
                    let (d, t) = split(k);
                    per_member((*shared_c)(&d, &t), (*instance_b)(&d, &t), (*count_d)())
                }),
                key_mode.clone(),
                aggregators.clone(),
            ));
        }
        collection_handles.extend(domain_collection.start());
        if let Some(c) = &tl_collection {
            collection_handles.extend(c.start());
        }
        p = p.with_global_collections(domain_collection, tl_collection);
        std::sync::Arc::new(p) as std::sync::Arc<dyn crate::wrappers::ratelimited::Policy>
    };
    let max_poll_delay: crate::wrappers::ratelimited::DomainDelaySource = {
        let overlay = overlay.clone();
        std::sync::Arc::new(move |domain: &str| {
            let nanos = overlay.lock().map_or(0, |o| {
                cadence_persistence::dynamic_config::duration(
                    o.property_values("frontend.maxWorkerPollDelay"),
                    Some(domain),
                    0,
                )
            });
            std::time::Duration::from_nanos(nanos.max(0) as u64)
        })
    };
    let rate_limit = crate::wrappers::ratelimited::HandlerRateLimit::new(
        std::sync::Arc::new(crate::wrappers::quota_policy::LookupDomainNames::new(
            lookup.clone(),
        )),
        policy(
            ("frontend.rps", 1200),
            ("frontend.domainrps", 1200),
            "frontend.globalDomainrps",
            Some(("frontend.tasklistrps", "frontend.globalTaskListrps", 1200)),
            ("user", "userTaskList"),
        ),
        policy(
            ("frontend.workerrps", unlimited),
            ("frontend.domainworkerrps", unlimited),
            "frontend.globalDomainWorkerrps",
            Some((
                "frontend.tasklistworkerrps",
                "frontend.globalTaskListWorkerrps",
                unlimited,
            )),
            ("worker", "workerTaskList"),
        ),
        policy(
            ("frontend.visibilityrps", unlimited),
            ("frontend.domainvisibilityrps", unlimited),
            "frontend.globalDomainVisibilityrps",
            None,
            ("visibility", "visibilityTaskList"),
        ),
        policy(
            ("frontend.asyncrps", 10000),
            ("frontend.domainasyncrps", 10000),
            "frontend.globalDomainAsyncrps",
            Some((
                "frontend.tasklistasyncrps",
                "frontend.globalTaskListAsyncrps",
                10000,
            )),
            ("async", "asyncTaskList"),
        ),
        std::sync::Arc::new(crate::wrappers::quota_policy::ConfiguredBypass::new({
            let overlay = overlay.clone();
            std::sync::Arc::new(move || {
                overlay.lock().map_or_else(
                    |_| Vec::new(),
                    |o| {
                        cadence_persistence::dynamic_config::string_list_lenient(
                            o.property_values("system.rateLimiterBypassCallerTypes"),
                        )
                    },
                )
            })
        })),
        max_poll_delay,
    );
    let async_domains: std::sync::Arc<dyn crate::async_publisher::AsyncDomainConfigLookup> =
        std::sync::Arc::new(crate::async_publisher::PersistenceAsyncDomainConfig::new(
            ctx.state.domain_manager.clone(),
        ));
    let probe: std::sync::Arc<dyn crate::archive_readers::ExecutionProbe> =
        std::sync::Arc::new(backend.clone());
    let (archived_history, archived_visibility) =
        build_archive_readers(&ctx, probe).map_err(anyhow::Error::msg)?;
    let selected_authorizer = {
        let manager = ctx.state.domain_manager.clone();
        let domain_data: crate::oauth_authorizer::DomainDataLookup =
            std::sync::Arc::new(move |name: &str| {
                manager
                    .describe(&cadence_api::service_types::DescribeDomainRequest {
                        name: Some(name.to_owned()),
                        ..Default::default()
                    })
                    .map(|d| d.domain_info.and_then(|i| i.data).unwrap_or_default())
                    .map_err(|e| e.to_string())
            });
        match crate::oauth_authorizer::new_authorizer(&ctx.config.authorization, domain_data)
            .map_err(anyhow::Error::msg)?
        {
            Some(oauth) => SelectedAuthorizer::OAuth(oauth),
            None => SelectedAuthorizer::Nop,
        }
    };
    let selected_authorizer = std::sync::Arc::new(selected_authorizer);
    let default_metadata = cadence_common::cluster::GroupMetadata::default();
    let metadata = ctx
        .config
        .cluster_metadata
        .as_ref()
        .unwrap_or(&default_metadata);
    let redirection_policy = {
        let name = metadata
            .cluster_redirection_policy
            .as_ref()
            .map_or("", |p| p.policy.as_str());
        crate::wrappers::clusterredirection::ForwardingPolicy::from_name(name)
            .ok_or_else(|| anyhow::anyhow!("unknown cluster redirection policy {name:?}"))?
    };
    let remote_rules = backend.header_rules();
    let remotes = crate::wrappers::redirection_runtime::RemoteFrontends::from_metadata_with_rules(
        metadata,
        remote_rules,
    );
    let isolation_state = {
        let overlay = ctx.state.admin.dynamic_config.clone();
        let manager = ctx.state.domain_manager.clone();
        let domains = ctx.state.domains.clone();
        crate::production_hooks::DomainIsolationState::new(
            std::sync::Arc::new(move |domain: &str| {
                overlay.lock().is_ok_and(|o| {
                    cadence_persistence::dynamic_config::boolean(
                        o.property_values("system.enableTasklistIsolation"),
                        Some(domain),
                        false,
                    )
                })
            }),
            std::sync::Arc::new(move |domain: &str| {
                manager
                    .describe(&cadence_api::service_types::DescribeDomainRequest {
                        name: Some(domain.to_owned()),
                        ..Default::default()
                    })
                    .map(|d| d.configuration.and_then(|c| c.isolation_groups))
                    .map_err(|e| e.to_string())
            }),
            std::sync::Arc::new(move || domains.global_isolation_groups()),
        )
    };
    let shared_metrics_sink = frontend_metrics_sink(&ctx.config);
    let mut backend = backend.with_current_cluster(metadata.current_cluster_name.clone());
    backend.visibility_query_metrics = Some(
        cadence_service_core::matching_metrics::with_go_metric_tags_and_rollups(
            shared_metrics_sink.clone(),
            crate::workflow_visibility::query_metric_rollup,
        ),
    );
    backend.visibility_manual_latency = ctx
        .config
        .persistence
        .enable_persistence_latency_histogram_metrics;
    let matching_backend = backend.clone();
    let async_history_client = std::sync::Arc::new(backend.clone());
    let forwarding_backend = crate::wrappers::redirection_runtime::ForwardingBackend::new(
        backend,
        metadata.current_cluster_name.clone(),
        remotes.clone(),
    );
    let bad_binary_admission = {
        let manager = ctx.state.domain_manager.clone();
        crate::production_hooks::BadBinaryAdmission::new(
            std::sync::Arc::new(move |domain: &str| {
                let described =
                    manager.describe(&cadence_api::service_types::DescribeDomainRequest {
                        name: Some(domain.to_owned()),
                        ..Default::default()
                    })?;
                Ok(described
                    .configuration
                    .and_then(|c| c.bad_binaries)
                    .and_then(|b| b.binaries)
                    .map(|b| b.into_keys().collect()))
            }),
            std::sync::Arc::new(crate::wrappers::metrics_sink::SinkMetrics::new(
                shared_metrics_sink.clone(),
            )),
        )
    };
    let dynamic_overlay = ctx.state.admin.dynamic_config.clone();
    let validator = crate::request_validator::RequestValidator {
        config: crate::request_validator::ValidationConfig {
            advanced_visibility_store: !ctx.config.persistence.advanced_visibility_store.is_empty(),
            ..Default::default()
        },
        dynamic: None,
        warn_sink: Some(crate::request_validator::WarnSink(
            shared_metrics_sink.clone(),
        )),
    }
    .with_dynamic_config(dynamic_overlay.clone());
    let domain_guard = crate::domain_guard::DomainGuard {
        validator: validator.clone(),
        clusters: std::sync::Arc::new(crate::domain_guard::LiveClusters {
            current: metadata.current_cluster_name.clone(),
            enabled: metadata
                .cluster_group
                .iter()
                .filter(|(_, c)| c.enabled)
                .map(|(name, _)| name.clone())
                .collect(),
            manager: ctx.state.domain_manager.clone(),
            remotes: remotes.clone(),
        }),
        metrics: shared_metrics_sink.clone(),
    };
    let async_publisher = crate::async_publisher::production_publisher(
        async_domains,
        ctx.config.async_workflow_queues.clone(),
        Some(async_history_client),
        ctx.state.num_history_shards,
        shared_metrics_sink.clone(),
    )?;
    let search_attributes = std::sync::Arc::new(ProdSearchAttributes {
        state: ctx.state.clone(),
    });
    let handler = crate::handler_workflow::Handler::with_validator(forwarding_backend, validator)
        .with_async_publisher(async_publisher)
        .with_domain_lookup(lookup)
        .with_poll_admission(std::sync::Arc::new(bad_binary_admission))
        .with_isolation_group_state(std::sync::Arc::new(isolation_state.clone()))
        .with_poll_isolation_waiter(std::sync::Arc::new(isolation_state))
        .with_blob_size_policy(std::sync::Arc::new(DynamicBlobSizePolicy(
            dynamic_overlay.clone(),
        )))
        .with_workflow_query_policy(std::sync::Arc::new(DynamicQueryPolicy(
            dynamic_overlay.clone(),
        )))
        .with_visibility_filter_policy(std::sync::Arc::new(DynamicVisibilityFilterPolicy(
            dynamic_overlay.clone(),
        )))
        .with_signal_name_metrics_policy(std::sync::Arc::new(DynamicSignalNameMetrics(
            dynamic_overlay.clone(),
        )))
        .with_decision_result_limit_policy(std::sync::Arc::new(DynamicDecisionResultLimit(
            dynamic_overlay.clone(),
        )))
        .with_history_page_size_policy(std::sync::Arc::new(DynamicHistoryPageSize(
            dynamic_overlay.clone(),
        )))
        .with_throttled_log(Box::new({
            let overlay = dynamic_overlay.clone();
            move || {
                overlay.lock().map_or(20, |config| {
                    cadence_persistence::dynamic_config::integer(
                        config.property_values("frontend.throttledLogRPS"),
                        None,
                        20,
                    )
                }) as f64
            }
        }))
        .with_raw_history_policy(std::sync::Arc::new(DynamicRawHistory(
            dynamic_overlay.clone(),
        )))
        .with_archived_history_reader(archived_history)
        .with_visibility_query_validator(search_attributes.clone())
        .with_search_attribute_provider(search_attributes)
        .with_archived_visibility_reader(archived_visibility)
        .with_metrics_sink(shared_metrics_sink.clone())
        .with_rate_limit_policies(rate_limit)
        .with_access_control(std::sync::Arc::new(
            crate::wrappers::accesscontrolled::HandlerAuthorization::new(
                SharedAuthorizer(selected_authorizer.clone()),
                NopAuthorizationMetrics,
            ),
        ))
        .with_version_check(
            version_check_enabled,
            std::sync::Arc::new(crate::wrappers::versioncheck::GoVersionChecker),
        );
    let (handler, schedule_redirect) = if !wraps_cluster_redirection(metadata) {
        (handler, None)
    } else {
        let overlay = ctx.state.admin.dynamic_config.clone();
        let config = crate::wrappers::redirection_runtime::FnRuntimeConfig(std::sync::Arc::new(
            move |domain: &str| {
                overlay.lock().map_or(true, |o| {
                    cadence_persistence::dynamic_config::boolean(
                        o.property_values("system.enableDomainNotActiveAutoForwarding"),
                        Some(domain),
                        true,
                    )
                })
            },
        ));
        let redirector =
            std::sync::Arc::new(crate::wrappers::clusterredirection::WorkflowRedirector {
                policy: redirection_policy,
                current_cluster: metadata.current_cluster_name.clone(),
                configured_target: metadata
                    .cluster_redirection_policy
                    .as_ref()
                    .map(|p| p.all_domain_apis_forwarding_target_cluster.clone())
                    .unwrap_or_default(),
                config,
                manager: {
                    let manager =
                        crate::wrappers::redirection_runtime::DomainActiveClusterManager::new(
                            ctx.state.domain_manager.clone(),
                        );
                    match ctx.state.history_node_store.clone() {
                        Some(store) => manager
                            .with_executions(store, ctx.config.persistence.num_history_shards),
                        None => manager,
                    }
                },
                metrics: std::sync::Arc::new(
                    crate::wrappers::redirection_runtime::SinkRedirectMetrics::new(
                        shared_metrics_sink.clone(),
                    ),
                ),
                requests: crate::wrappers::redirection_runtime::DomainCacheResolver::new(
                    ctx.state.domain_manager.clone(),
                )
                .with_cluster_selection_flag({
                    let overlay = ctx.state.admin.dynamic_config.clone();
                    std::sync::Arc::new(move |domain: &str| {
                        overlay.lock().is_ok_and(|o| {
                            cadence_persistence::dynamic_config::boolean(
                                o.property_values(
                                    "frontend.enableActiveClusterSelectionPolicyInStartWorkflow",
                                ),
                                Some(domain),
                                false,
                            )
                        })
                    })
                }),
            });
        let schedule_redirect = crate::wrappers::redirection_runtime::ScheduleRedirect {
            redirector: redirector.clone(),
            remotes,
            timeout: cadence_service_core::frontend_remote::DEFAULT_REMOTE_TIMEOUT,
        };
        (
            handler.with_cluster_redirection(redirector),
            Some(schedule_redirect),
        )
    };
    let visibility_producer = match ctx.config.persistence.advanced_visibility_store.as_str() {
        "es-visibility" | "os-visibility" => Some(("visibility", false)),
        "pinot-visibility" => Some(("pinot-visibility", true)),
        _ => None,
    }
    .map(|(application, pinot)| {
        crate::async_kafka::KafkaQueueConfig::for_visibility(&ctx.config.kafka, application).map(
            |config| {
                (
                    crate::async_kafka::KafkaProducer::new(std::sync::Arc::new(config)),
                    pinot,
                )
            },
        )
    })
    .transpose()
    .map_err(anyhow::Error::msg)?;
    Ok(std::sync::Arc::new(HandlerApi {
        handler,
        matching_backend,
        dynamic_config: ctx.state.admin.dynamic_config.clone(),
        admin_auth: AdminAccessControl(selected_authorizer),
        visibility_producer,
        schedule_redirect,
        domain_guard,
        admin_metrics: crate::wrappers::metrics_sink::SinkAdminMetrics::new(
            shared_metrics_sink.clone(),
        ),
    }))
}

/// Builds the Go `ArchivalMetadata` + archiver provider readers from the
/// service config `archival` section and the dynamic-config overlay.
type ArchiveReaders = (
    std::sync::Arc<dyn crate::handler_workflow::ArchivedHistoryReader>,
    std::sync::Arc<dyn crate::handler_workflow::ArchivedVisibilityReader>,
);

fn build_archive_readers(
    ctx: &cadence_matching::launcher::FrontendHookContext,
    probe: std::sync::Arc<dyn crate::archive_readers::ExecutionProbe>,
) -> Result<ArchiveReaders, String> {
    use crate::archive_readers as ar;
    let section = ar::ArchivalSection::from_yaml(ctx.config.archival.as_ref());
    let overlay = ctx.state.admin.dynamic_config.clone();
    let status = |key: &'static str| {
        let overlay = overlay.clone();
        std::sync::Arc::new(move || {
            overlay.lock().map_or_else(
                |_| "enabled".to_owned(),
                |o| cadence_persistence::dynamic_config::string(o.property_values(key), "enabled"),
            )
        }) as std::sync::Arc<dyn Fn() -> String + Send + Sync>
    };
    let read = |key: &'static str| {
        let overlay = overlay.clone();
        std::sync::Arc::new(move || {
            overlay.lock().map_or(true, |o| {
                cadence_persistence::dynamic_config::boolean(o.property_values(key), None, true)
            })
        }) as std::sync::Arc<dyn Fn() -> bool + Send + Sync>
    };
    let history_cfg = ar::ArchivalConfig::new(
        &section.history_status,
        status("system.historyArchivalStatus"),
        section.history_enable_read,
        read("system.enableReadFromHistoryArchival"),
    )?;
    let visibility_cfg = ar::ArchivalConfig::new(
        &section.visibility_status,
        status("system.visibilityArchivalStatus"),
        section.visibility_enable_read,
        read("system.enableReadFromVisibilityArchival"),
    )?;
    let provider = cadence_common::archiver::ArchiverProvider::new(section.provider_keys.clone())
        .with_cloud(cadence_common::cloud_archiver::CloudBackends::new(
            section.s3.clone(),
            section.gcs.clone(),
            &crate::cloud_store::HttpStoreFactory,
        ));
    let defaults = |kind: &str| {
        let node = ctx
            .config
            .domain_defaults
            .as_ref()
            .and_then(|d| d.get("archival"))
            .and_then(|a| a.get(kind));
        let text = |k: &str| {
            node.and_then(|n| n.get(k))
                .and_then(serde_yaml::Value::as_str)
                .unwrap_or_default()
                .trim()
                .to_lowercase()
        };
        let uri = node
            .and_then(|n| n.get("URI"))
            .and_then(serde_yaml::Value::as_str)
            .unwrap_or_default()
            .to_owned();
        match text("status").as_str() {
            "" | "disabled" => Ok((false, uri)),
            "enabled" => Ok((true, uri)),
            other => Err(format!(
                "invalid archival status of {other} for domain, valid status are: {{\"\", \"disabled\", \"enabled\"}}"
            )),
        }
    };
    let (h_on, h_uri) = defaults("history")?;
    let (v_on, v_uri) = defaults("visibility")?;
    let kind_policy = |cfg: &ar::ArchivalConfig, on: bool, uri: String| {
        let cfg = cfg.clone();
        cadence_common::archival_state::KindPolicy {
            configured: std::sync::Arc::new(move || cfg.cluster_configured_for_archival()),
            default_enabled: on,
            default_uri: uri,
        }
    };
    cadence_common::archival_state::set_domain_archival_policy(
        cadence_common::archival_state::DomainArchivalPolicy {
            history: kind_policy(&history_cfg, h_on, h_uri),
            visibility: kind_policy(&visibility_cfg, v_on, v_uri),
            provider: provider.clone(),
        },
    );
    let domains: std::sync::Arc<dyn ar::ArchivalDomainConfig> = std::sync::Arc::new(
        ar::PersistenceArchivalDomainConfig::new(ctx.state.domain_manager.clone()),
    );
    Ok((
        std::sync::Arc::new(ar::ArchivedHistory::new(
            history_cfg,
            provider.clone(),
            domains.clone(),
            probe,
        )),
        std::sync::Arc::new(ar::ArchivedVisibility::new(
            visibility_cfg,
            provider,
            domains,
        )),
    ))
}

/// Builds the Frontend metrics sink from `services.frontend.metrics` using the
/// shared exporter runtime (StatsD/M3/Prometheus). An absent/empty reporter is
/// a no-op scope like Go. The runtime lives for the process lifetime.
fn frontend_metrics_sink(
    config: &cadence_service_core::config::Config,
) -> std::sync::Arc<dyn cadence_service_core::matching_metrics::MetricSink> {
    use cadence_service_core::matching_metrics_runtime::MatchingMetricsRuntime;
    let Some(service) = config.services.get("frontend") else {
        return std::sync::Arc::new(cadence_service_core::matching_metrics::NoopMetricSink);
    };
    let runtime = MatchingMetricsRuntime::new_for_service(
        &service.metrics,
        Some(&service.pprof),
        cadence_service_core::matching_metrics_migration::MigrationPolicy {
            histograms: config.histograms.clone(),
            gauges: config.gauge_migration.clone(),
            counters: config.counter_migration.clone(),
        },
        "cadence-frontend",
    );
    match runtime {
        Ok(mut runtime) => {
            let sink = runtime.sink();
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    let _ = runtime.start().await;
                    std::future::pending::<()>().await;
                });
            }
            sink
        }
        Err(error) => {
            eprintln!("frontend metrics disabled: {error}");
            std::sync::Arc::new(cadence_service_core::matching_metrics::NoopMetricSink)
        }
    }
}

/// Go's `authorization.NewAuthorizer`: nop unless oauth is enabled.
enum SelectedAuthorizer {
    /// `authorization.NewNopAuthorizer`: allows every request.
    Nop,
    OAuth(crate::oauth_authorizer::OAuthAuthorizer),
}

impl crate::wrappers::accesscontrolled::Authorizer for SelectedAuthorizer {
    type Error = String;

    fn authorize(
        &self,
        attributes: &crate::wrappers::accesscontrolled::Attributes,
    ) -> Result<crate::wrappers::accesscontrolled::Decision, Self::Error> {
        match self {
            Self::Nop => Ok(crate::wrappers::accesscontrolled::Decision::Allow),
            Self::OAuth(oauth) => {
                crate::wrappers::accesscontrolled::Authorizer::authorize(oauth, attributes)
            }
        }
    }
}

struct NopAuthorizationMetrics;

impl crate::wrappers::accesscontrolled::AuthorizationMetrics for NopAuthorizationMetrics {
    fn authorization_latency(&self, _elapsed: std::time::Duration) {}
    fn authorization_failed(&self) {}
    fn unauthorized(&self) {}
}

#[cfg(test)]
mod history_routing_tests {
    use super::*;
    use cadence_service_core::admin::{ClusterMembership, MembershipSlot};
    use std::sync::{Arc, Mutex};

    struct Members(Mutex<Result<Vec<String>, String>>);
    impl ClusterMembership for Members {
        fn who_am_i(&self) -> Result<String, String> {
            Ok("frontend".into())
        }
        fn members(&self, role: &str) -> Result<Vec<String>, String> {
            assert_eq!(role, "cadence-history");
            self.0.lock().unwrap().clone()
        }
    }

    #[test]
    fn routing_reads_live_members_and_only_empty_ring_uses_static_address() {
        let slot = MembershipSlot::default();
        let backend = ProductionBackend::new("fallback:7934".into(), "matching:7935".into())
            .with_history_routing(slot.clone(), 1024);
        assert_eq!(
            backend.history_addr_for_workflow("hello").unwrap(),
            "fallback:7934"
        );
        let members = Arc::new(Members(Mutex::new(Ok(vec![]))));
        slot.set(Some(members.clone()));
        assert_eq!(
            backend.history_addr_for_workflow("hello").unwrap(),
            "fallback:7934"
        );
        *members.0.lock().unwrap() = Ok(vec!["history-a:7934".into(), "history-b:7934".into()]);
        let expected = members.history_owner(870).unwrap().unwrap().address;
        assert_eq!(
            backend.history_addr_for_workflow("hello").unwrap(),
            expected
        );
        *members.0.lock().unwrap() = Ok(vec!["history-c:7934".into()]);
        assert_eq!(
            backend.history_addr_for_workflow("hello").unwrap(),
            "history-c:7934"
        );
        *members.0.lock().unwrap() = Err("ring unavailable".into());
        assert!(backend.history_addr_for_workflow("hello").is_err());
    }

    #[test]
    fn history_routing_extracts_start_execution_and_go_task_token_selectors() {
        let execution = Struct {
            fields: vec![(10, Value::Bytes(b"workflow".to_vec()))],
        };
        let envelope = |inner| Struct {
            fields: vec![(20, Value::Struct(inner))],
        };
        assert_eq!(
            history_workflow_id(
                "StartWorkflowExecution",
                &envelope(Struct {
                    fields: vec![(20, Value::Bytes(b"start".to_vec()))]
                })
            )
            .unwrap(),
            "start"
        );
        assert_eq!(
            history_workflow_id(
                "SignalWorkflowExecution",
                &envelope(Struct {
                    fields: vec![(20, Value::Struct(execution.clone()))]
                })
            )
            .unwrap(),
            "workflow"
        );
        assert_eq!(
            history_workflow_id("ResetStickyTaskList", &envelope(execution)).unwrap(),
            "workflow"
        );
        for method in [
            "RespondDecisionTaskCompleted",
            "RespondActivityTaskFailed",
            "RecordActivityTaskHeartbeat",
        ] {
            assert_eq!(
                history_workflow_id(
                    method,
                    &envelope(Struct {
                        fields: vec![(
                            10,
                            Value::Bytes(br#"{"workflowId":"token-workflow"}"#.to_vec())
                        )]
                    })
                )
                .unwrap(),
                "token-workflow"
            );
        }
        assert!(history_workflow_id(
            "RespondDecisionTaskFailed",
            &envelope(Struct {
                fields: vec![(10, Value::Bytes(b"invalid".to_vec()))]
            })
        )
        .is_err());
    }

    #[test]
    fn shard_hash_matches_go_source_derived_vectors() {
        // Derived without executing Go: util.go's Fingerprint32 % shard count;
        // go-farm 3414d57e47da fp_generic.go, farmhashcc.go (signed int8 short
        // path), farmhashmk.go (5..12 bytes), basics.go (mur/fmix), u32 wrapping.
        for (workflow, hash) in [
            ("", 3_696_677_242_u32),
            ("a", 1_016_544_589),
            ("ab", 1_098_068_221),
            ("test", 1_633_095_781),
            ("é", 1_973_972_843),
            ("�", 4_143_110_158),
            ("hello", 2_039_911_270),
            ("workflow-123", 1_545_591_485),
        ] {
            for count in [1, 4, 1024, 16384] {
                assert_eq!(
                    crate::workflow_matching::workflow_id_to_history_shard(workflow, count),
                    (hash % count as u32) as i32
                );
            }
        }
    }
}

/// Go `common.FrontendRetry`: a ServiceBusy caused by workflow-ID rate
/// limiting is proxied to the caller; otherwise `IsServiceTransientError`.
/// (ShardOwnershipLost never reaches here: the history client follows it.)
pub(crate) fn frontend_retry(err: &CadenceError) -> bool {
    match err {
        CadenceError::ServiceBusy(e) => e.reason.as_deref() != Some(WORKFLOW_ID_RATE_LIMIT_REASON),
        CadenceError::Internal(_) | CadenceError::ShardOwnershipLost(_) => true,
        _ => false,
    }
}

/// Go `ExponentialRetryPolicy.ComputeNextDelay` (coefficient 2, no max
/// attempts). `jitter_sample` is a uniform value used for `rand.Intn`.
pub(crate) fn compute_next_delay(
    initial: Duration,
    max_interval: Duration,
    expiration: Duration,
    elapsed: Duration,
    attempts: u32,
    jitter_sample: u64,
) -> Option<Duration> {
    if elapsed > expiration {
        return None;
    }
    let mut next = initial.as_nanos() as f64 * 2f64.powi(attempts.min(1000) as i32);
    if next <= 0.0 || !next.is_finite() {
        return None;
    }
    next = next.min(max_interval.as_nanos() as f64);
    let remaining = expiration.saturating_sub(elapsed).as_nanos() as f64;
    next = next.min(remaining);
    if (next as u128) < initial.as_nanos() {
        return None;
    }
    let jitter_portion = ((0.2 * next) as u64).max(1);
    let out = next * 0.8 + (jitter_sample % jitter_portion) as f64;
    Some(Duration::from_nanos(out as u64))
}

fn jitter_sample() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| u64::from(d.subsec_nanos()).wrapping_mul(2_654_435_761))
        .unwrap_or(0)
}

/// Go retryable History client (`common.FrontendRetry` + 50ms/10s/30s
/// exponential policy) around the history client's `executeWithRedirect`:
/// ShardOwnershipLost is followed immediately to the owner named in the error
/// (no backoff); other retryable errors back off and re-resolve the owner.
/// `caller_timeout` bounds the whole call like the incoming context deadline.
pub(crate) async fn retry_history_call<R, C, Fut, T>(
    mut resolve: R,
    mut call: C,
    caller_timeout: Duration,
) -> Result<T, CadenceError>
where
    R: FnMut() -> Result<String, CadenceError>,
    C: FnMut(String) -> Fut,
    Fut: std::future::Future<Output = Result<T, CadenceError>>,
{
    let started = tokio::time::Instant::now();
    let mut attempts = 0u32;
    let mut prev_err: Option<CadenceError> = None;
    loop {
        let mut address = resolve()?;
        let result = loop {
            let result = call(address.clone()).await;
            match &result {
                Err(CadenceError::ShardOwnershipLost(lost))
                    if started.elapsed() < caller_timeout =>
                {
                    if lost.owner.is_empty() {
                        break Err(internal(
                            "shard owner is not set in ShardOwnershipLostError",
                        ));
                    }
                    address = lost.owner.clone();
                }
                _ => break result,
            }
        };
        let err = match result {
            Ok(v) => return Ok(v),
            Err(e) => e,
        };
        let prev = prev_err.take();
        if !frontend_retry(&err) {
            return Err(prev.unwrap_or(err));
        }
        let elapsed = started.elapsed();
        let Some(delay) = compute_next_delay(
            HISTORY_RETRY_INITIAL,
            HISTORY_RETRY_MAX_INTERVAL,
            HISTORY_RETRY_EXPIRATION,
            elapsed,
            attempts,
            jitter_sample(),
        ) else {
            return Err(prev.unwrap_or(err));
        };
        attempts += 1;
        if elapsed + delay >= caller_timeout {
            return Err(prev.unwrap_or(err));
        }
        prev_err = Some(err);
        tokio::time::sleep(delay).await;
    }
}

#[cfg(test)]
mod history_retry_tests {
    use super::*;
    use cadence_api::errors::{ServiceBusyError, ShardOwnershipLostError};
    use std::sync::{Arc, Mutex};

    fn lost(owner: &str) -> CadenceError {
        CadenceError::ShardOwnershipLost(ShardOwnershipLostError {
            message: "moved".into(),
            owner: owner.into(),
        })
    }

    fn busy(reason: Option<&str>) -> CadenceError {
        CadenceError::ServiceBusy(ServiceBusyError {
            message: "busy".into(),
            reason: reason.map(str::to_string),
        })
    }

    #[test]
    fn frontend_retry_matches_go_predicate() {
        assert!(frontend_retry(&busy(None)));
        assert!(frontend_retry(&busy(Some("other"))));
        assert!(!frontend_retry(&busy(Some(WORKFLOW_ID_RATE_LIMIT_REASON))));
        assert!(frontend_retry(&internal("x")));
        assert!(!frontend_retry(&CadenceError::BadRequest(
            cadence_api::errors::BadRequestError::new("x")
        )));
    }

    #[test]
    fn backoff_timings_match_go_exponential_policy() {
        let d = |attempt, elapsed_ms, j| {
            compute_next_delay(
                HISTORY_RETRY_INITIAL,
                HISTORY_RETRY_MAX_INTERVAL,
                HISTORY_RETRY_EXPIRATION,
                Duration::from_millis(elapsed_ms),
                attempt,
                j,
            )
        };
        // 50ms*0.8 + [0, 10ms) jitter.
        assert_eq!(d(0, 0, 0), Some(Duration::from_millis(40)));
        assert_eq!(d(1, 0, 0), Some(Duration::from_millis(80)));
        assert_eq!(d(3, 0, 0), Some(Duration::from_millis(320)));
        // capped at 10s -> 8s base.
        assert_eq!(d(20, 0, 0), Some(Duration::from_secs(8)));
        // expiration clamps to the remaining time; below initial => stop.
        assert_eq!(d(20, 25_000, 0), Some(Duration::from_secs(4)));
        assert_eq!(d(20, 29_980, 0), None);
        assert_eq!(d(0, 30_001, 0), None);
    }

    #[tokio::test(start_paused = true)]
    async fn follows_owner_from_error_immediately_without_backoff() {
        let called = Arc::new(Mutex::new(Vec::new()));
        let c = called.clone();
        let t0 = tokio::time::Instant::now();
        let result = retry_history_call(
            || Ok("h1:1".to_string()),
            move |addr| {
                let c = c.clone();
                async move {
                    let mut c = c.lock().unwrap();
                    c.push(addr);
                    match c.len() {
                        1 => Err(lost("h2:1")),
                        2 => Err(lost("h3:1")),
                        _ => Ok(Struct::default()),
                    }
                }
            },
            HISTORY_TIMEOUT,
        )
        .await;
        assert!(result.is_ok());
        assert_eq!(called.lock().unwrap().as_slice(), ["h1:1", "h2:1", "h3:1"]);
        assert_eq!(t0.elapsed(), Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn retries_service_busy_and_internal_then_succeeds() {
        let n = Arc::new(Mutex::new(0));
        let n2 = n.clone();
        let result = retry_history_call(
            || Ok("h:1".into()),
            move |_| {
                let n = n2.clone();
                async move {
                    let mut n = n.lock().unwrap();
                    *n += 1;
                    match *n {
                        1 => Err(busy(None)),
                        2 => Err(internal("transient")),
                        _ => Ok(Struct::default()),
                    }
                }
            },
            HISTORY_TIMEOUT,
        )
        .await;
        assert!(result.is_ok());
        assert_eq!(*n.lock().unwrap(), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn workflow_id_rate_limit_busy_is_not_retried() {
        let n = Arc::new(Mutex::new(0));
        let n2 = n.clone();
        let result = retry_history_call(
            || Ok("h:1".into()),
            move |_| {
                let n = n2.clone();
                async move {
                    *n.lock().unwrap() += 1;
                    Err::<(), _>(busy(Some(WORKFLOW_ID_RATE_LIMIT_REASON)))
                }
            },
            HISTORY_TIMEOUT,
        )
        .await;
        assert!(matches!(result, Err(CadenceError::ServiceBusy(_))));
        assert_eq!(*n.lock().unwrap(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn stops_at_expiration_and_propagates_resolver_errors() {
        let n = Arc::new(Mutex::new(0u32));
        let n2 = n.clone();
        let result = retry_history_call(
            || Ok("h:1".into()),
            move |_| {
                let n = n2.clone();
                async move {
                    *n.lock().unwrap() += 1;
                    Err::<(), _>(internal("down"))
                }
            },
            Duration::from_secs(300),
        )
        .await;
        assert!(matches!(result, Err(CadenceError::Internal(_))));
        let attempts = *n.lock().unwrap();
        assert!((6..=14).contains(&attempts), "attempts={attempts}");

        let result = retry_history_call(
            || Err(internal("no owner")),
            |_| async { Ok(Struct::default()) },
            Duration::from_secs(1),
        )
        .await;
        assert!(matches!(result, Err(CadenceError::Internal(_))));
    }

    #[tokio::test(start_paused = true)]
    async fn caller_deadline_bounds_retries() {
        let n = Arc::new(Mutex::new(0u32));
        let n2 = n.clone();
        let t0 = tokio::time::Instant::now();
        let result = retry_history_call(
            || Ok("h:1".into()),
            move |_| {
                let n = n2.clone();
                async move {
                    *n.lock().unwrap() += 1;
                    Err::<(), _>(internal("down"))
                }
            },
            Duration::from_millis(200),
        )
        .await;
        assert!(result.is_err());
        assert!(t0.elapsed() < Duration::from_millis(200));
    }
}

#[cfg(test)]
mod async_publisher_install_tests {
    use super::*;
    use cadence_api::types::AsyncWorkflowConfiguration;
    use std::sync::Arc;

    struct NoDomains;
    impl crate::async_publisher::AsyncDomainConfigLookup for NoDomains {
        fn async_config(
            &self,
            _: &str,
        ) -> Result<AsyncWorkflowConfiguration, cadence_api::errors::CadenceError> {
            Ok(AsyncWorkflowConfiguration::default())
        }
    }

    #[test]
    fn production_install_sets_async_publisher() {
        let plain = crate::handler_workflow::Handler::new(ProductionBackend::new(
            "127.0.0.1:1".into(),
            "127.0.0.1:2".into(),
        ));
        assert!(!plain.has_async_publisher());
        let publisher = crate::async_publisher::production_publisher(
            Arc::new(NoDomains),
            Default::default(),
            None,
            0,
            Arc::new(cadence_service_core::matching_metrics::NoopMetricSink),
        )
        .unwrap();
        let installed = plain.with_async_publisher(publisher);
        assert!(installed.has_async_publisher());
    }
}

/// Go `service.go:158`: the redirection wrapper is installed whenever a
/// policy is configured, including an explicit `noop`, so its task-token and
/// domain validation still runs before dispatch.
fn wraps_cluster_redirection(metadata: &cadence_common::cluster::GroupMetadata) -> bool {
    metadata.cluster_redirection_policy.is_some()
}

#[cfg(test)]
mod redirection_wrap_tests {
    use super::wraps_cluster_redirection;

    #[test]
    fn wraps_only_when_policy_configured_even_if_noop() {
        let mut metadata = cadence_common::cluster::GroupMetadata::default();
        assert!(!wraps_cluster_redirection(&metadata));
        metadata.cluster_redirection_policy =
            Some(cadence_common::cluster::ClusterRedirectionPolicy {
                policy: "noop".into(),
                ..Default::default()
            });
        assert!(wraps_cluster_redirection(&metadata));
    }
}
