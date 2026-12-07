//! Parent-close-policy system workflow wire names from Go `parentclosepolicy`.
use std::{sync::Arc, time::Duration};

use cadence_matching::{
    matching_history::ownership_lost_owner,
    matching_history_peer_resolver::MatchingHistoryPeerResolver,
};
use cadence_proto::history::history_api_client::HistoryApiClient;
use tonic::{transport::Channel, Request as GrpcRequest, Status};

pub const TASK_LIST: &str = "cadence-sys-processor-parent-close-policy";
pub const WORKFLOW_TYPE: &str = "cadence-sys-parent-close-policy-workflow";
pub const ACTIVITY_TYPE: &str = "cadence-sys-parent-close-policy-activity";
pub const SIGNAL_NAME: &str = "ParentClosePolicyProcessorChannelName";
pub const POLICY_ABANDON: i32 = 0;
pub const POLICY_REQUEST_CANCEL: i32 = 1;
pub const POLICY_TERMINATE: i32 = 2;
pub const TERMINATE_REASON: &str = "by parent close policy";
pub const SIGNAL_TIMEOUT_MILLIS: u64 = 400;
pub const WORKFLOW_ID_PREFIX: &str = "parent-close-policy-workflow";
pub const WORKFLOW_EXECUTION_TIMEOUT_SECONDS: i32 = 20 * 365 * 24 * 60 * 60;
pub const WORKFLOW_TASK_TIMEOUT_SECONDS: i32 = 60;
pub const REMOTE_WORKFLOW_IDENTITY: &str = "cadence-worker";
pub const ACTIVITY_SCHEDULE_TO_START_TIMEOUT_SECONDS: u64 = 60;
pub const ACTIVITY_START_TO_CLOSE_TIMEOUT_SECONDS: u64 = 5 * 60;
pub const ACTIVITY_RETRY_INITIAL_INTERVAL_SECONDS: u64 = 10;
pub const ACTIVITY_RETRY_BACKOFF_COEFFICIENT_MILLI: u64 = 1_700;
pub const ACTIVITY_RETRY_MAXIMUM_INTERVAL_SECONDS: u64 = 5 * 60;
pub const ACTIVITY_RETRY_EXPIRATION_SECONDS: u64 = 20 * 365 * 24 * 60 * 60;

/// Go's History client factory timeout covers the original call and redirects.
const HISTORY_RPC_TIMEOUT: Duration = Duration::from_secs(30);

pub fn workflow_id(shard: usize) -> String {
    format!("{WORKFLOW_ID_PREFIX}-{shard}")
}

/// Internal History RPC adapter used by Go's parent-close processor activity.
/// This preserves the resolved domain UUID and parent-child validation fields
/// that are absent from the public Frontend cancel/terminate APIs.
#[derive(Clone)]
pub enum HistoryClient {
    Static(Channel),
    Routed(Arc<MatchingHistoryPeerResolver>),
}

impl HistoryClient {
    pub fn new(channel: Channel) -> Self {
        Self::Static(channel)
    }

    // Match generated tonic client RPC methods, which return Status directly.
    #[allow(clippy::result_large_err)]
    pub async fn apply(&self, operation: &Operation) -> Result<(), Status> {
        let deadline = tokio::time::Instant::now() + HISTORY_RPC_TIMEOUT;
        tokio::time::timeout_at(deadline, async {
            let mut channel = match self {
                Self::Static(channel) => channel.clone(),
                Self::Routed(resolver) => {
                    history_channel(resolver.workflow(&operation.workflow_id))?
                }
            };
            loop {
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    return Err(Status::deadline_exceeded(
                        "History operation deadline exceeded.",
                    ));
                }
                let result = apply_once(HistoryApiClient::new(channel), operation, remaining).await;
                match (self, &result) {
                    (Self::Routed(resolver), Err(error)) => {
                        let Some(owner) = ownership_lost_owner(error) else {
                            return result;
                        };
                        channel = history_channel(resolver.host_address(&owner))?;
                    }
                    _ => return result,
                }
            }
        })
        .await
        .map_err(|_| Status::deadline_exceeded("History operation deadline exceeded."))?
    }
}

#[allow(clippy::result_large_err)]
fn history_channel(peer: Result<String, Status>) -> Result<Channel, Status> {
    let peer = peer?;
    cadence_service_core::grpc_tls::endpoint_channel(&peer, None)
        .map_err(|error| Status::unavailable(format!("Invalid resolved History endpoint: {error}")))
}

#[allow(clippy::result_large_err)]
async fn apply_once(
    mut client: HistoryApiClient<Channel>,
    operation: &Operation,
    timeout: Duration,
) -> Result<(), Status> {
    use cadence_proto::{api, history};

    let execution = api::WorkflowExecution {
        workflow_id: operation.workflow_id.clone(),
        run_id: String::new(),
    };
    match operation.action {
        Action::Terminate => {
            let request = history::TerminateWorkflowExecutionRequest {
                request: Some(api::TerminateWorkflowExecutionRequest {
                    domain: operation.domain_name.clone(),
                    workflow_execution: Some(execution),
                    reason: operation.reason.unwrap_or_default().to_owned(),
                    details: None,
                    identity: operation.identity.to_owned(),
                    first_execution_run_id: operation.first_execution_run_id.clone(),
                }),
                domain_id: operation.domain_id.clone(),
                external_workflow_execution: operation
                    .external_workflow_execution
                    .as_ref()
                    .map(|parent| api::WorkflowExecution {
                        workflow_id: parent.workflow_id.clone(),
                        run_id: parent.run_id.clone(),
                    }),
                child_workflow_only: operation.child_workflow_only,
            };
            let request = history_request(request, timeout);
            client.terminate_workflow_execution(request).await?;
        }
        Action::RequestCancel => {
            let request = history::RequestCancelWorkflowExecutionRequest {
                domain_id: operation.domain_id.clone(),
                cancel_request: Some(api::RequestCancelWorkflowExecutionRequest {
                    domain: operation.domain_name.clone(),
                    workflow_execution: Some(execution),
                    identity: operation.identity.to_owned(),
                    request_id: String::new(),
                    cause: String::new(),
                    first_execution_run_id: operation.first_execution_run_id.clone(),
                }),
                external_execution_info: operation.external_workflow_execution.as_ref().map(
                    |parent| api::ExternalExecutionInfo {
                        workflow_execution: Some(api::WorkflowExecution {
                            workflow_id: parent.workflow_id.clone(),
                            run_id: parent.run_id.clone(),
                        }),
                        initiated_id: 0,
                    },
                ),
                child_workflow_only: operation.child_workflow_only,
            };
            let request = history_request(request, timeout);
            client.request_cancel_workflow_execution(request).await?;
        }
    }
    Ok(())
}

fn history_request<T>(payload: T, timeout: Duration) -> GrpcRequest<T> {
    let mut request = GrpcRequest::new(payload);
    let metadata = request.metadata_mut();
    for (key, value) in [
        ("rpc-service", "cadence-history"),
        ("rpc-caller", "cadence-worker"),
        ("rpc-encoding", "proto"),
    ] {
        metadata.insert(key, tonic::metadata::MetadataValue::from_static(value));
    }
    cadence_service_core::header_forwarding::apply_caller_type(metadata);
    request.set_timeout(timeout);
    request
}

/// Go's `types.WorkflowExecution` uses lower camel case with `omitempty`.
#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(default)]
pub struct WorkflowExecution {
    #[serde(
        rename = "workflowId",
        alias = "WorkflowID",
        skip_serializing_if = "String::is_empty"
    )]
    pub workflow_id: String,
    #[serde(rename = "runId", alias = "RunID", skip_serializing_if = "String::is_empty")]
    pub run_id: String,
}

/// A child execution and the policy inherited from its parent workflow.
#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(default)]
pub struct RequestDetail {
    #[serde(rename = "DomainID")]
    pub domain_id: String,
    #[serde(rename = "DomainName")]
    pub domain_name: String,
    #[serde(rename = "WorkflowID")]
    pub workflow_id: String,
    #[serde(rename = "RunID")]
    pub run_id: String,
    #[serde(rename = "Policy", with = "policy_json")]
    pub policy: i32,
}

mod policy_json {
    use serde::{Deserialize, Deserializer, Serializer};

    use super::{POLICY_ABANDON, POLICY_REQUEST_CANCEL, POLICY_TERMINATE};

    pub fn serialize<S: Serializer>(policy: &i32, serializer: S) -> Result<S::Ok, S::Error> {
        match *policy {
            POLICY_ABANDON => serializer.serialize_str("ABANDON"),
            POLICY_REQUEST_CANCEL => serializer.serialize_str("REQUEST_CANCEL"),
            POLICY_TERMINATE => serializer.serialize_str("TERMINATE"),
            other => serializer.collect_str(&format_args!("ParentClosePolicy({other})")),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<i32, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Policy {
            Text(String),
            LegacyInteger(i32),
        }

        match Policy::deserialize(deserializer)? {
            Policy::Text(text) => match text.to_ascii_uppercase().as_str() {
                "ABANDON" => Ok(POLICY_ABANDON),
                "REQUEST_CANCEL" => Ok(POLICY_REQUEST_CANCEL),
                "TERMINATE" => Ok(POLICY_TERMINATE),
                _ => text.parse().map_err(serde::de::Error::custom),
            },
            Policy::LegacyInteger(policy) => Ok(policy),
        }
    }
}

/// Signal payload consumed by the parent-close-policy system workflow.
#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(default)]
pub struct Request {
    #[serde(rename = "ParentExecution")]
    pub parent_execution: WorkflowExecution,
    #[serde(rename = "Executions")]
    pub executions: Vec<RequestDetail>,
    /// Deprecated Go field retained for old payloads that omit per-execution domains.
    #[serde(rename = "DomainName")]
    pub domain_name: String,
}

/// Build Go's remote SignalWithStartWorkflowExecution envelope. The caller
/// supplies the random request ID and shard selected by the Go client so this
/// function remains deterministic and testable.
pub fn remote_signal_request(
    shard: usize,
    request_id: impl Into<String>,
    request: &Request,
) -> anyhow::Result<cadence_proto::api::SignalWithStartWorkflowExecutionRequest> {
    use cadence_proto::api::{
        Payload, SignalWithStartWorkflowExecutionRequest, StartWorkflowExecutionRequest, TaskList,
        TaskListKind, WorkflowType,
    };

    let input = crate::sdk::converter::encode(request)?;
    Ok(SignalWithStartWorkflowExecutionRequest {
        start_request: Some(StartWorkflowExecutionRequest {
            domain: crate::workercommon::SYSTEM_DOMAIN.to_owned(),
            workflow_id: workflow_id(shard),
            workflow_type: Some(WorkflowType {
                name: WORKFLOW_TYPE.to_owned(),
            }),
            task_list: Some(TaskList {
                name: TASK_LIST.to_owned(),
                kind: TaskListKind::Normal as i32,
                base_name: String::new(),
            }),
            execution_start_to_close_timeout: Some(prost_types::Duration {
                seconds: WORKFLOW_EXECUTION_TIMEOUT_SECONDS as i64,
                nanos: 0,
            }),
            task_start_to_close_timeout: Some(prost_types::Duration {
                seconds: WORKFLOW_TASK_TIMEOUT_SECONDS as i64,
                nanos: 0,
            }),
            identity: REMOTE_WORKFLOW_IDENTITY.to_owned(),
            request_id: request_id.into(),
            workflow_id_reuse_policy: 2,
            ..Default::default()
        }),
        signal_name: SIGNAL_NAME.to_owned(),
        signal_input: Some(Payload { data: input }),
        control: Vec::new(),
    })
}

/// Build one remote SignalWithStart envelope per active cluster. Go uses one
/// request ID and random processor shard per cluster; `select_identity`
/// supplies those values so tests stay deterministic while production can use
/// UUID/random-compatible sources.
pub fn remote_signal_requests<F>(
    parent_execution: &WorkflowExecution,
    batches: Vec<RemoteBatch>,
    mut select_identity: F,
) -> anyhow::Result<
    Vec<(
        String,
        cadence_proto::api::SignalWithStartWorkflowExecutionRequest,
    )>,
>
where
    F: FnMut() -> (usize, String),
{
    batches
        .into_iter()
        .map(|batch| {
            let request = Request {
                parent_execution: parent_execution.clone(),
                executions: batch.executions,
                domain_name: String::new(),
            };
            let (shard, request_id) = select_identity();
            remote_signal_request(shard, request_id, &request).map(|rpc| (batch.cluster, rpc))
        })
        .collect()
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Action {
    RequestCancel,
    Terminate,
}

/// History operation produced by the Go ProcessorActivity semantics.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Operation {
    pub action: Action,
    pub domain_id: String,
    pub domain_name: String,
    pub workflow_id: String,
    pub first_execution_run_id: String,
    pub identity: &'static str,
    pub reason: Option<&'static str>,
    pub child_workflow_only: bool,
    pub external_workflow_execution: Option<WorkflowExecution>,
}

/// Errors returned by the History calls made by Go's processor activity.
/// The Cadence Go client exposes these as concrete error types; keeping the
/// cases explicit avoids converting terminal races into retryable failures.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum HistoryError {
    EntityNotExists,
    WorkflowAlreadyCompleted,
    CancellationAlreadyRequested,
    DomainNotActive,
    Other(String),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RemoteBatch {
    pub cluster: String,
    pub executions: Vec<RequestDetail>,
}

/// Run the ordered History portion of Go's `ProcessorActivity` and collect
/// executions that must be forwarded to their domain's active cluster.
/// Terminal workflow races count as success; a domain-not-active response is
/// forwarded only after resolving that domain's current active cluster.
pub fn process_history_outcomes<R, H, C, E>(
    request: &Request,
    mut resolve_domain_id: R,
    mut apply_history: H,
    mut active_cluster_for_domain: C,
) -> Result<Vec<RemoteBatch>, String>
where
    R: FnMut(&str) -> Result<String, DomainLookupError>,
    H: FnMut(&Operation) -> Result<(), HistoryError>,
    C: FnMut(&str) -> Result<String, E>,
    E: std::fmt::Display,
{
    let mut batches: std::collections::BTreeMap<String, Vec<RequestDetail>> =
        std::collections::BTreeMap::new();

    let child_workflow_only = !request.parent_execution.workflow_id.is_empty()
        && !request.parent_execution.run_id.is_empty();
    for execution in &request.executions {
        let domain_name = if execution.domain_name.is_empty() {
            request.domain_name.as_str()
        } else {
            execution.domain_name.as_str()
        };
        let domain_id = if execution.domain_id.is_empty() {
            match resolve_domain_id(domain_name) {
                Ok(domain_id) => domain_id,
                Err(DomainLookupError::EntityNotExists) => continue,
                Err(DomainLookupError::Other(error)) => return Err(error),
            }
        } else {
            execution.domain_id.clone()
        };
        let action = match execution.policy {
            POLICY_ABANDON => continue,
            POLICY_REQUEST_CANCEL => Action::RequestCancel,
            POLICY_TERMINATE => Action::Terminate,
            policy => return Err(format!("unknown parent close policy: {policy}")),
        };
        let operation = Operation {
            action,
            domain_id,
            domain_name: domain_name.to_owned(),
            workflow_id: execution.workflow_id.clone(),
            first_execution_run_id: execution.run_id.clone(),
            identity: WORKFLOW_TYPE,
            reason: (action == Action::Terminate).then_some(TERMINATE_REASON),
            child_workflow_only,
            external_workflow_execution: child_workflow_only
                .then(|| request.parent_execution.clone()),
        };
        match apply_history(&operation) {
            Ok(())
            | Err(HistoryError::EntityNotExists)
            | Err(HistoryError::WorkflowAlreadyCompleted)
            | Err(HistoryError::CancellationAlreadyRequested) => {}
            Err(HistoryError::DomainNotActive) => {
                let cluster = active_cluster_for_domain(&operation.domain_id)
                    .map_err(|error| error.to_string())?;
                batches.entry(cluster).or_default().push(execution.clone());
            }
            Err(HistoryError::Other(error)) => return Err(error),
        }
    }

    Ok(batches
        .into_iter()
        .map(|(cluster, executions)| RemoteBatch {
            cluster,
            executions,
        })
        .collect())
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DomainLookupError {
    EntityNotExists,
    Other(String),
}

/// Convert a signal payload into the ordered History calls used by the Go
/// activity. Missing per-child domain names fall back to the legacy request
/// field; Abandon entries are intentionally omitted.
pub fn operations(request: &Request) -> Result<Vec<Operation>, String> {
    operations_with_domain_resolution(request, |_| {
        Err(DomainLookupError::Other(
            "domain ID is absent and no domain cache resolver was provided".to_owned(),
        ))
    })
}

/// Apply Go's domain-cache lookup ordering before interpreting the policy.
/// Missing domains are successful skips; other lookup errors stop processing.
pub fn operations_with_domain_resolution<F>(
    request: &Request,
    mut resolve_domain_id: F,
) -> Result<Vec<Operation>, String>
where
    F: FnMut(&str) -> Result<String, DomainLookupError>,
{
    let child_workflow_only = !request.parent_execution.workflow_id.is_empty()
        && !request.parent_execution.run_id.is_empty();
    let mut operations = Vec::with_capacity(request.executions.len());
    for execution in &request.executions {
        let domain_name = if execution.domain_name.is_empty() {
            request.domain_name.as_str()
        } else {
            execution.domain_name.as_str()
        };
        let domain_id = if execution.domain_id.is_empty() {
            match resolve_domain_id(domain_name) {
                Ok(domain_id) => domain_id,
                Err(DomainLookupError::EntityNotExists) => continue,
                Err(DomainLookupError::Other(error)) => return Err(error),
            }
        } else {
            execution.domain_id.clone()
        };
        let action = match execution.policy {
            POLICY_ABANDON => continue,
            POLICY_REQUEST_CANCEL => Action::RequestCancel,
            POLICY_TERMINATE => Action::Terminate,
            policy => return Err(format!("unknown parent close policy: {policy}")),
        };
        operations.push(Operation {
            action,
            domain_id,
            domain_name: domain_name.to_owned(),
            workflow_id: execution.workflow_id.clone(),
            first_execution_run_id: execution.run_id.clone(),
            identity: WORKFLOW_TYPE,
            reason: (action == Action::Terminate).then_some(TERMINATE_REASON),
            child_workflow_only,
            external_workflow_execution: child_workflow_only
                .then(|| request.parent_execution.clone()),
        });
    }
    Ok(operations)
}

/// Go `activityOptions` of the processor workflow.
pub fn activity_options() -> crate::sdk::core::ActivityOptions {
    use std::time::Duration;
    crate::sdk::core::ActivityOptions {
        schedule_to_start: Duration::from_secs(ACTIVITY_SCHEDULE_TO_START_TIMEOUT_SECONDS),
        start_to_close: Duration::from_secs(ACTIVITY_START_TO_CLOSE_TIMEOUT_SECONDS),
        retry_policy: Some(crate::sdk::core::RetryPolicy {
            initial_interval: Duration::from_secs(ACTIVITY_RETRY_INITIAL_INTERVAL_SECONDS),
            backoff_coefficient: ACTIVITY_RETRY_BACKOFF_COEFFICIENT_MILLI as f64 / 1000.0,
            maximum_interval: Duration::from_secs(ACTIVITY_RETRY_MAXIMUM_INTERVAL_SECONDS),
            maximum_attempts: 0,
            expiration_interval: Duration::from_secs(ACTIVITY_RETRY_EXPIRATION_SECONDS),
            non_retriable_error_reasons: Vec::new(),
        }),
        ..Default::default()
    }
}

/// Port of Go `ProcessorWorkflow`: drain buffered signals, running the
/// processor activity for each request and ignoring the activity error.
/// The activity itself (`ACTIVITY_TYPE`) needs the history/domain-cache
/// clients and is not part of this runtime port.
pub async fn processor_workflow(
    ctx: crate::sdk::core::WorkflowContext,
    _input: Vec<u8>,
) -> crate::sdk::core::WorkflowResult {
    let channel = ctx.signal_channel(SIGNAL_NAME);
    let options = activity_options();
    while let Some(request) = channel.receive_async::<Request>() {
        let _ = ctx
            .execute_activity(ACTIVITY_TYPE, &options, &request)
            .await;
    }
    Ok(None)
}

/// Registers the workflow with the SDK runtime under the Go type name.
pub fn register_sdk(registry: &mut crate::sdk::registry::Registry) {
    registry.register_workflow(WORKFLOW_TYPE, processor_workflow);
}

pub fn registration() -> crate::runtime::WorkflowRegistration {
    crate::runtime::WorkflowRegistration {
        workflow_type: WORKFLOW_TYPE,
        task_list: TASK_LIST,
        activities: &[ACTIVITY_TYPE],
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex, RwLock};

    use cadence_common::membership::Host;
    use cadence_matching::matching_history_peer_resolver::{
        HistoryMembership, MatchingHistoryPeerResolver, NamedPort,
    };
    use cadence_proto::{history, shared::ShardOwnershipLostError};
    use prost::Message;
    use tonic::{
        codegen::tokio_stream::wrappers::TcpListenerStream,
        transport::Server,
        Code, Request, Response, Status,
    };

    use super::{Action, HistoryClient, Operation};

    #[derive(Default)]
    struct HistoryPeers(RwLock<Vec<Host>>);

    impl HistoryMembership for HistoryPeers {
        #[allow(clippy::result_large_err)]
        fn hosts(&self) -> Result<Vec<Host>, Status> {
            Ok(self.0.read().unwrap().clone())
        }

        #[allow(clippy::result_large_err)]
        fn named_address(&self, host: &Host, port: NamedPort) -> Result<String, Status> {
            Ok(match port {
                NamedPort::Grpc => host.grpc_address.clone(),
                NamedPort::Tchannel => tchannel_address(host),
            })
        }
    }

    fn tchannel_address(host: &Host) -> String {
        format!("{}:7933", host.address.rsplit_once(':').unwrap().0)
    }

    type RecordedCall = (Action, String, String);

    #[derive(Clone, Default)]
    struct HistoryPeer {
        calls: Arc<Mutex<Vec<RecordedCall>>>,
        error: Option<Status>,
    }

    #[tonic::async_trait]
    impl history::history_api_server::HistoryApi for HistoryPeer {
        async fn terminate_workflow_execution(
            &self,
            request: Request<history::TerminateWorkflowExecutionRequest>,
        ) -> Result<Response<history::TerminateWorkflowExecutionResponse>, Status> {
            assert_history_metadata(&request);
            let payload = request.into_inner().request.unwrap();
            self.calls.lock().unwrap().push((
                Action::Terminate,
                payload.workflow_execution.unwrap().workflow_id,
                payload.first_execution_run_id,
            ));
            match &self.error {
                Some(error) => Err(error.clone()),
                None => Ok(Response::new(Default::default())),
            }
        }

        async fn request_cancel_workflow_execution(
            &self,
            request: Request<history::RequestCancelWorkflowExecutionRequest>,
        ) -> Result<Response<history::RequestCancelWorkflowExecutionResponse>, Status> {
            assert_history_metadata(&request);
            let payload = request.into_inner().cancel_request.unwrap();
            self.calls.lock().unwrap().push((
                Action::RequestCancel,
                payload.workflow_execution.unwrap().workflow_id,
                payload.first_execution_run_id,
            ));
            match &self.error {
                Some(error) => Err(error.clone()),
                None => Ok(Response::new(Default::default())),
            }
        }
    }

    fn assert_history_metadata<T>(request: &Request<T>) {
        let metadata = request.metadata();
        assert_eq!(metadata.get("rpc-service").unwrap(), "cadence-history");
        assert_eq!(metadata.get("rpc-caller").unwrap(), "cadence-worker");
        assert_eq!(metadata.get("rpc-encoding").unwrap(), "proto");
        assert!(metadata.contains_key("grpc-timeout"));
    }

    async fn serve_history(address: &str, peer: HistoryPeer) -> Host {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let grpc_address = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            Server::builder()
                .add_service(history::history_api_server::HistoryApiServer::new(peer))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .unwrap();
        });
        Host {
            address: address.to_owned(),
            identity: address.to_owned(),
            grpc_address,
        }
    }

    fn ownership_lost(owner: &str) -> Status {
        #[derive(Clone, PartialEq, Message)]
        struct StatusDetails {
            #[prost(int32, tag = "1")]
            code: i32,
            #[prost(message, repeated, tag = "3")]
            details: Vec<prost_types::Any>,
        }

        let details = StatusDetails {
            code: Code::Aborted as i32,
            details: vec![prost_types::Any {
                type_url: "type.googleapis.com/uber.cadence.shared.v1.ShardOwnershipLostError"
                    .to_owned(),
                value: ShardOwnershipLostError {
                    owner: owner.to_owned(),
                }
                .encode_to_vec(),
            }],
        };
        Status::with_details(
            Code::Aborted,
            "ownership lost",
            details.encode_to_vec().into(),
        )
    }

    fn operation(action: Action, workflow_id: &str) -> Operation {
        Operation {
            action,
            domain_id: "domain-id".to_owned(),
            domain_name: "domain".to_owned(),
            workflow_id: workflow_id.to_owned(),
            first_execution_run_id: "child-run".to_owned(),
            identity: super::WORKFLOW_TYPE,
            reason: Some(super::TERMINATE_REASON),
            child_workflow_only: true,
            external_workflow_execution: None,
        }
    }

    #[tokio::test]
    async fn cancel_and_terminate_route_by_child_workflow_and_follow_current_owner() {
        let current = HistoryPeer::default();
        let current_host = serve_history("history-b:7934", current.clone()).await;
        let stale = HistoryPeer {
            // Go History advertises its named TChannel address even to gRPC callers.
            error: Some(ownership_lost(&tchannel_address(&current_host))),
            ..Default::default()
        };
        let stale_host = serve_history("history-a:7934", stale.clone()).await;
        let peers = Arc::new(HistoryPeers(RwLock::new(vec![
            stale_host.clone(),
            current_host.clone(),
        ])));
        let resolver = Arc::new(
            MatchingHistoryPeerResolver::new(1024, NamedPort::Grpc, peers.clone()).unwrap(),
        );
        let child = (0..1024)
            .map(|id| format!("child-{id}"))
            .find(|id| resolver.workflow(id).unwrap() == stale_host.grpc_address)
            .unwrap();
        let client = HistoryClient::Routed(resolver);

        for action in [Action::RequestCancel, Action::Terminate] {
            client.apply(&operation(action, &child)).await.unwrap();
        }
        let expected = [
            (Action::RequestCancel, child.clone(), "child-run".to_owned()),
            (Action::Terminate, child.clone(), "child-run".to_owned()),
        ];
        assert_eq!(stale.calls.lock().unwrap().as_slice(), &expected);
        assert_eq!(current.calls.lock().unwrap().as_slice(), &expected);

        *peers.0.write().unwrap() = vec![stale_host];
        let error = client
            .apply(&operation(Action::Terminate, &child))
            .await
            .unwrap_err();
        assert_eq!(error.code(), Code::Unavailable);
        assert_eq!(stale.calls.lock().unwrap().len(), 3);
        assert_eq!(current.calls.lock().unwrap().len(), 2);

        *peers.0.write().unwrap() = vec![current_host];
        client
            .apply(&operation(Action::Terminate, &child))
            .await
            .unwrap();
        assert_eq!(stale.calls.lock().unwrap().len(), 3);
        assert_eq!(current.calls.lock().unwrap().len(), 3);
    }

    #[tokio::test]
    async fn ordinary_abort_is_returned_without_retry_in_discovery_and_static_modes() {
        let peer = HistoryPeer {
            error: Some(Status::aborted("ordinary abort")),
            ..Default::default()
        };
        let host = serve_history("history-a:7934", peer.clone()).await;
        let channel = super::history_channel(Ok(host.grpc_address.clone())).unwrap();
        let peers = Arc::new(HistoryPeers(RwLock::new(vec![host])));
        let resolver = MatchingHistoryPeerResolver::new(1, NamedPort::Grpc, peers).unwrap();
        for client in [
            HistoryClient::Routed(Arc::new(resolver)),
            HistoryClient::new(channel),
        ] {
            let error = client
                .apply(&operation(Action::Terminate, "child"))
                .await
                .unwrap_err();
            assert_eq!(error.code(), Code::Aborted);
            assert_eq!(error.message(), "ordinary abort");
        }
        assert_eq!(peer.calls.lock().unwrap().len(), 2);
    }

    #[test]
    fn go_registration_names_are_preserved() {
        assert_eq!(
            super::TASK_LIST,
            "cadence-sys-processor-parent-close-policy"
        );
        assert_eq!(
            super::WORKFLOW_TYPE,
            "cadence-sys-parent-close-policy-workflow"
        );
        assert_eq!(
            super::ACTIVITY_TYPE,
            "cadence-sys-parent-close-policy-activity"
        );
        assert_eq!(super::SIGNAL_NAME, "ParentClosePolicyProcessorChannelName");
        assert_eq!(super::workflow_id(7), "parent-close-policy-workflow-7");
        assert_eq!(super::SIGNAL_TIMEOUT_MILLIS, 400);
        assert_eq!(super::WORKFLOW_EXECUTION_TIMEOUT_SECONDS, 630_720_000);
        assert_eq!(super::WORKFLOW_TASK_TIMEOUT_SECONDS, 60);
        assert_eq!(super::REMOTE_WORKFLOW_IDENTITY, "cadence-worker");
        assert_eq!(super::ACTIVITY_SCHEDULE_TO_START_TIMEOUT_SECONDS, 60);
        assert_eq!(super::ACTIVITY_START_TO_CLOSE_TIMEOUT_SECONDS, 300);
        assert_eq!(super::ACTIVITY_RETRY_INITIAL_INTERVAL_SECONDS, 10);
        assert_eq!(super::ACTIVITY_RETRY_BACKOFF_COEFFICIENT_MILLI, 1_700);
        assert_eq!(super::ACTIVITY_RETRY_MAXIMUM_INTERVAL_SECONDS, 300);
        assert_eq!(super::ACTIVITY_RETRY_EXPIRATION_SECONDS, 630_720_000);
    }

    #[test]
    fn request_json_field_names_and_order_match_go_structs() {
        let request = super::Request {
            parent_execution: super::WorkflowExecution {
                workflow_id: "parent".to_owned(),
                run_id: "parent-run".to_owned(),
            },
            executions: vec![super::RequestDetail {
                domain_id: "domain-id".to_owned(),
                domain_name: "domain".to_owned(),
                workflow_id: "child".to_owned(),
                run_id: "child-run".to_owned(),
                policy: 1,
            }],
            domain_name: String::new(),
        };
        assert_eq!(
            serde_json::to_string(&request).unwrap(),
            r#"{"ParentExecution":{"workflowId":"parent","runId":"parent-run"},"Executions":[{"DomainID":"domain-id","DomainName":"domain","WorkflowID":"child","RunID":"child-run","Policy":"REQUEST_CANCEL"}],"DomainName":""}"#
        );
        let legacy = r#"{"ParentExecution":{"WorkflowID":"parent","RunID":"parent-run"},"Executions":[{"DomainID":"domain-id","DomainName":"domain","WorkflowID":"child","RunID":"child-run","Policy":1}],"DomainName":""}"#;
        assert_eq!(
            serde_json::from_str::<super::Request>(legacy).unwrap(),
            request
        );
    }

    #[test]
    fn remote_signal_with_start_envelope_matches_go_fields() {
        let request = super::Request {
            executions: vec![super::RequestDetail {
                domain_id: "domain-id".to_owned(),
                domain_name: "domain".to_owned(),
                workflow_id: "child".to_owned(),
                run_id: "run".to_owned(),
                policy: super::POLICY_REQUEST_CANCEL,
            }],
            ..Default::default()
        };
        let rpc = super::remote_signal_request(3, "request-id", &request).unwrap();
        let start = rpc.start_request.unwrap();
        assert_eq!(start.domain, "cadence-system");
        assert_eq!(start.workflow_id, "parent-close-policy-workflow-3");
        assert_eq!(start.workflow_type.unwrap().name, super::WORKFLOW_TYPE);
        assert_eq!(start.task_list.unwrap().name, super::TASK_LIST);
        assert_eq!(
            start.execution_start_to_close_timeout.unwrap().seconds,
            630_720_000
        );
        assert_eq!(start.task_start_to_close_timeout.unwrap().seconds, 60);
        assert_eq!(start.identity, "cadence-worker");
        assert_eq!(start.request_id, "request-id");
        assert_eq!(start.workflow_id_reuse_policy, 2);
        assert_eq!(rpc.signal_name, super::SIGNAL_NAME);
        assert_eq!(
            rpc.signal_input.unwrap().data,
            concat!(
                r#"{"ParentExecution":{},"Executions":[{"DomainID":"domain-id","DomainName":"domain","WorkflowID":"child","RunID":"run","Policy":"REQUEST_CANCEL"}],"DomainName":""}"#,
                "\n"
            )
            .as_bytes()
        );
    }

    #[test]
    fn inactive_domain_batches_become_remote_signal_with_start_envelopes() {
        let parent = super::WorkflowExecution {
            workflow_id: "parent".into(),
            run_id: "parent-run".into(),
        };
        let batches = vec![super::RemoteBatch {
            cluster: "cluster-b".into(),
            executions: vec![super::RequestDetail {
                domain_id: "domain-b".into(),
                domain_name: "domain".into(),
                workflow_id: "child".into(),
                run_id: "child-run".into(),
                policy: super::POLICY_TERMINATE,
            }],
        }];
        let expected_executions = batches[0].executions.clone();
        let mut identity_calls = 0;
        let signals = super::remote_signal_requests(&parent, batches, || {
            identity_calls += 1;
            (4, "uuid-4".into())
        })
        .unwrap();
        assert_eq!(identity_calls, 1);
        assert_eq!(signals.len(), 1);
        assert_eq!(signals[0].0, "cluster-b");
        let signal = &signals[0].1;
        assert_eq!(signal.start_request.as_ref().unwrap().request_id, "uuid-4");
        let payload: super::Request =
            crate::workercommon::decode_json(&signal.signal_input.as_ref().unwrap().data).unwrap();
        assert_eq!(payload.parent_execution, parent);
        assert_eq!(payload.executions, expected_executions);
        assert!(payload.domain_name.is_empty());
    }

    #[test]
    fn processor_preserves_domain_fallback_child_scope_and_abandon_noop() {
        let request = super::Request {
            parent_execution: super::WorkflowExecution {
                workflow_id: "parent".to_owned(),
                run_id: "parent-run".to_owned(),
            },
            executions: vec![
                super::RequestDetail {
                    domain_id: "id-1".to_owned(),
                    domain_name: String::new(),
                    workflow_id: "abandoned".to_owned(),
                    run_id: "run-0".to_owned(),
                    policy: super::POLICY_ABANDON,
                },
                super::RequestDetail {
                    domain_id: "id-2".to_owned(),
                    domain_name: String::new(),
                    workflow_id: "child".to_owned(),
                    run_id: "run-1".to_owned(),
                    policy: super::POLICY_TERMINATE,
                },
            ],
            domain_name: "legacy-domain".to_owned(),
        };
        let operations = super::operations(&request).unwrap();
        assert_eq!(operations.len(), 1);
        let operation = &operations[0];
        assert_eq!(operation.action, super::Action::Terminate);
        assert_eq!(operation.domain_name, "legacy-domain");
        assert_eq!(operation.reason, Some("by parent close policy"));
        assert_eq!(operation.first_execution_run_id, "run-1");
        assert!(operation.child_workflow_only);
        assert_eq!(
            operation.external_workflow_execution,
            Some(request.parent_execution)
        );
    }

    #[test]
    fn processor_resolves_domain_before_abandon_and_skips_missing_domains() {
        let request = super::Request {
            domain_name: "legacy-domain".to_owned(),
            executions: vec![super::RequestDetail {
                policy: super::POLICY_ABANDON,
                ..Default::default()
            }],
            ..Default::default()
        };
        let mut requested_domain = String::new();
        let operations = super::operations_with_domain_resolution(&request, |domain| {
            requested_domain = domain.to_owned();
            Err(super::DomainLookupError::EntityNotExists)
        })
        .unwrap();
        assert_eq!(requested_domain, "legacy-domain");
        assert!(operations.is_empty());
    }

    #[test]
    fn processor_activity_suppresses_terminal_races_and_routes_inactive_domains() {
        let request = super::Request {
            parent_execution: super::WorkflowExecution {
                workflow_id: "parent".into(),
                run_id: "parent-run".into(),
            },
            executions: vec![
                super::RequestDetail {
                    domain_id: "local-domain-id".into(),
                    domain_name: "local-domain".into(),
                    workflow_id: "already-gone".into(),
                    policy: super::POLICY_REQUEST_CANCEL,
                    ..Default::default()
                },
                super::RequestDetail {
                    domain_id: "remote-domain-id".into(),
                    domain_name: "remote-domain".into(),
                    workflow_id: "remote-child".into(),
                    policy: super::POLICY_TERMINATE,
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let mut applied = Vec::new();
        let routed = super::process_history_outcomes(
            &request,
            |_| unreachable!("both domain IDs are present"),
            |operation| {
                applied.push(operation.workflow_id.clone());
                if operation.workflow_id == "already-gone" {
                    Err(super::HistoryError::WorkflowAlreadyCompleted)
                } else {
                    assert_eq!(operation.action, super::Action::Terminate);
                    assert!(operation.child_workflow_only);
                    Err(super::HistoryError::DomainNotActive)
                }
            },
            |domain_id| {
                assert_eq!(domain_id, "remote-domain-id");
                Ok::<_, &'static str>("cluster-b".into())
            },
        )
        .unwrap();
        assert_eq!(applied, ["already-gone", "remote-child"]);
        assert_eq!(routed.len(), 1);
        assert_eq!(routed[0].cluster, "cluster-b");
        assert_eq!(routed[0].executions, [request.executions[1].clone()]);
    }

    #[test]
    fn processor_activity_retries_unclassified_history_errors() {
        let request = super::Request {
            executions: vec![super::RequestDetail {
                domain_id: "domain-id".into(),
                policy: super::POLICY_REQUEST_CANCEL,
                ..Default::default()
            }],
            ..Default::default()
        };
        let error = super::process_history_outcomes(
            &request,
            |_| unreachable!("domain ID is present"),
            |_| Err(super::HistoryError::Other("history unavailable".into())),
            |_| Ok::<_, &'static str>("cluster-a".into()),
        )
        .unwrap_err();
        assert_eq!(error, "history unavailable");
    }
}
