//! Outbound Cadence WorkerAPI client used by internal workflow workers.

// tonic RPC calls intentionally return `Status` directly, matching generated
// service signatures and the other Cadence service crates.
#![allow(clippy::result_large_err)]

use cadence_proto::api::domain_api_client::DomainApiClient;
use cadence_proto::api::visibility_api_client::VisibilityApiClient;
use cadence_proto::api::worker_api_client::WorkerApiClient;
use cadence_proto::api::workflow_api_client::WorkflowApiClient;
use cadence_proto::api::{
    Payload, PollForActivityTaskRequest, PollForActivityTaskResponse, PollForDecisionTaskRequest,
    PollForDecisionTaskResponse, RecordActivityTaskHeartbeatRequest,
    RecordActivityTaskHeartbeatResponse, RespondActivityTaskCompletedRequest,
    RespondActivityTaskCompletedResponse, RespondActivityTaskFailedRequest,
    RespondActivityTaskFailedResponse, RespondDecisionTaskCompletedRequest,
    RespondDecisionTaskCompletedResponse, TaskList, TaskListKind,
};
use tonic::metadata::MetadataValue;
use tonic::service::interceptor::InterceptedService;
use tonic::service::Interceptor;
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};

/// Go client default RPC timeout (non-poll calls).
const RPC_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
/// Go client long-poll timeout.
const LONG_POLL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(150);

// The pinned YARPC transport's product token. Tonic appends its own version.
const YARPC_USER_AGENT: &str = "yarpc-go/1.0.0-dev";

pub type FrontendTransport = InterceptedService<Channel, FrontendMetadata>;

#[derive(Clone, Copy)]
pub enum FrontendMetadata {
    Sdk,
    ClientBean,
}

impl Interceptor for FrontendMetadata {
    fn call(
        &mut self,
        mut request: tonic::Request<()>,
    ) -> Result<tonic::Request<()>, tonic::Status> {
        let (caller, caller_type) = match self {
            Self::Sdk => ("cadence-worker", "sdk"),
            Self::ClientBean => ("cadence-xdc-client", "internal"),
        };
        if !request.metadata().contains_key("grpc-timeout") {
            request.set_timeout(RPC_TIMEOUT);
        }
        let metadata = request.metadata_mut();
        for (key, value) in [
            ("rpc-service", "cadence-frontend"),
            ("rpc-caller", caller),
            ("rpc-encoding", "proto"),
        ] {
            metadata.insert(key, MetadataValue::from_static(value));
        }
        // The client bean forwards application headers from queued async calls.
        // Go's caller middleware sets a type only if the caller did not send one.
        if !metadata.contains_key("cadence-caller-type") {
            metadata.insert(
                "cadence-caller-type",
                MetadataValue::from_static(caller_type),
            );
        }
        if matches!(self, Self::Sdk) {
            // System workers use the pinned Go SDK's default wire capabilities.
            for (key, value) in [
                ("cadence-client-name", "uber-go"),
                ("cadence-client-library-version", "1.3.0"),
                ("cadence-client-feature-version", "1.7.0"),
                ("cadence-client-feature-flags", "{}"),
            ] {
                if !metadata.contains_key(key) {
                    metadata.insert(key, MetadataValue::from_static(value));
                }
            }
        }
        Ok(request)
    }
}

pub(crate) fn endpoint_with_user_agent(
    endpoint: &str,
) -> Result<Endpoint, tonic::transport::Error> {
    Endpoint::from_shared(endpoint.to_owned())?.user_agent(YARPC_USER_AGENT)
}

fn req<T>(msg: T) -> tonic::Request<T> {
    req_with_timeout(msg, RPC_TIMEOUT)
}

pub(crate) fn req_with_timeout<T>(msg: T, remaining: std::time::Duration) -> tonic::Request<T> {
    let mut r = tonic::Request::new(msg);
    r.set_timeout(remaining.min(RPC_TIMEOUT));
    r
}

fn req_long<T>(msg: T) -> tonic::Request<T> {
    let mut r = tonic::Request::new(msg);
    r.set_timeout(LONG_POLL_TIMEOUT);
    r
}

#[derive(Clone)]
pub struct CadenceClient {
    inner: WorkerApiClient<FrontendTransport>,
    frontend: WorkflowApiClient<FrontendTransport>,
    domain: DomainApiClient<FrontendTransport>,
    visibility: VisibilityApiClient<FrontendTransport>,
    client_bean_workflow: WorkflowApiClient<FrontendTransport>,
}

impl CadenceClient {
    /// Connect to the configured public Frontend gRPC endpoint.
    pub async fn connect(endpoint: impl AsRef<str>) -> anyhow::Result<Self> {
        let endpoint = endpoint_with_user_agent(endpoint.as_ref())?;
        let channel = endpoint.connect().await?;
        Ok(Self::from_channel(channel))
    }

    /// Connect with the same TLS settings used by generated Cadence clients.
    pub async fn connect_tls(
        endpoint: impl AsRef<str>,
        tls: ClientTlsConfig,
    ) -> anyhow::Result<Self> {
        let endpoint = endpoint_with_user_agent(endpoint.as_ref())?.tls_config(tls)?;
        let channel = endpoint.connect().await?;
        Ok(Self::from_channel(channel))
    }

    /// Build a client that connects on first use (remote clusters).
    pub fn connect_lazy(endpoint: impl AsRef<str>) -> anyhow::Result<Self> {
        let endpoint = endpoint_with_user_agent(endpoint.as_ref())?;
        Ok(Self::from_channel(endpoint.connect_lazy()))
    }

    pub fn from_channel(channel: Channel) -> Self {
        Self {
            inner: WorkerApiClient::with_interceptor(channel.clone(), FrontendMetadata::Sdk),
            domain: DomainApiClient::with_interceptor(channel.clone(), FrontendMetadata::Sdk),
            visibility: VisibilityApiClient::with_interceptor(
                channel.clone(),
                FrontendMetadata::Sdk,
            ),
            frontend: WorkflowApiClient::with_interceptor(channel.clone(), FrontendMetadata::Sdk),
            client_bean_workflow: WorkflowApiClient::with_interceptor(
                channel,
                FrontendMetadata::ClientBean,
            ),
        }
    }

    /// Obtain an owned generated client for poller calls.
    pub fn worker_api(&self) -> WorkerApiClient<FrontendTransport> {
        self.inner.clone()
    }

    pub fn domain_api(&self) -> DomainApiClient<FrontendTransport> {
        self.domain.clone()
    }

    pub fn visibility_api(&self) -> VisibilityApiClient<FrontendTransport> {
        self.visibility.clone()
    }

    pub fn workflow_api(&self) -> WorkflowApiClient<FrontendTransport> {
        self.frontend.clone()
    }

    pub(crate) fn client_bean_workflow_api(&self) -> WorkflowApiClient<FrontendTransport> {
        self.client_bean_workflow.clone()
    }

    /// Signal a system workflow, starting it with the supplied compatible
    /// Frontend request if it is not already running.
    pub async fn signal_with_start(
        &mut self,
        request: cadence_proto::api::SignalWithStartWorkflowExecutionRequest,
    ) -> Result<cadence_proto::api::SignalWithStartWorkflowExecutionResponse, tonic::Status> {
        let response = self
            .frontend
            .signal_with_start_workflow_execution(req(request))
            .await?;
        Ok(response.into_inner())
    }

    /// Start an internal system workflow over the public Frontend WorkflowAPI.
    pub async fn start_workflow(
        &mut self,
        request: cadence_proto::api::StartWorkflowExecutionRequest,
    ) -> Result<cadence_proto::api::StartWorkflowExecutionResponse, tonic::Status> {
        let response = self.frontend.start_workflow_execution(req(request)).await?;
        Ok(response.into_inner())
    }

    /// Poll one decision task from the public WorkerAPI.
    pub async fn poll_decision_task(
        &mut self,
        domain: impl Into<String>,
        task_list: impl Into<String>,
        identity: impl Into<String>,
        binary_checksum: impl Into<String>,
    ) -> Result<PollForDecisionTaskResponse, tonic::Status> {
        let response = self
            .inner
            .poll_for_decision_task(req_long(PollForDecisionTaskRequest {
                domain: domain.into(),
                task_list: Some(TaskList {
                    name: task_list.into(),
                    kind: TaskListKind::Normal as i32,
                    base_name: String::new(),
                }),
                identity: identity.into(),
                binary_checksum: binary_checksum.into(),
            }))
            .await?;
        Ok(response.into_inner())
    }

    /// Poll one activity task from the public WorkerAPI.
    pub async fn poll_activity_task(
        &mut self,
        domain: impl Into<String>,
        task_list: impl Into<String>,
        identity: impl Into<String>,
    ) -> Result<PollForActivityTaskResponse, tonic::Status> {
        let response = self
            .inner
            .poll_for_activity_task(req_long(PollForActivityTaskRequest {
                domain: domain.into(),
                task_list: Some(TaskList {
                    name: task_list.into(),
                    kind: TaskListKind::Normal as i32,
                    base_name: String::new(),
                }),
                identity: identity.into(),
                task_list_metadata: None,
            }))
            .await?;
        Ok(response.into_inner())
    }

    /// Acknowledge an activity task with the public WorkerAPI. Payload bytes
    /// are already encoded by the registered activity's Go-compatible data
    /// converter.
    pub async fn complete_activity_task(
        &mut self,
        task_token: Vec<u8>,
        result: Option<Payload>,
        identity: impl Into<String>,
    ) -> Result<RespondActivityTaskCompletedResponse, tonic::Status> {
        let response = self
            .inner
            .respond_activity_task_completed(req(RespondActivityTaskCompletedRequest {
                task_token,
                result,
                identity: identity.into(),
            }))
            .await?;
        Ok(response.into_inner())
    }

    /// Fail an activity task while preserving the public API's encoded
    /// failure and heartbeat-detail payloads.
    pub async fn fail_activity_task(
        &mut self,
        task_token: Vec<u8>,
        failure: Option<cadence_proto::api::Failure>,
        heartbeat_details: Option<Payload>,
        identity: impl Into<String>,
    ) -> Result<RespondActivityTaskFailedResponse, tonic::Status> {
        let response = self
            .inner
            .respond_activity_task_failed(req(RespondActivityTaskFailedRequest {
                task_token,
                failure,
                identity: identity.into(),
                heartbeat_details,
            }))
            .await?;
        Ok(response.into_inner())
    }

    /// Send an activity heartbeat. The returned flag is the server's
    /// cancellation request and must be observed by activity execution.
    pub async fn heartbeat_activity_task(
        &mut self,
        task_token: Vec<u8>,
        details: Option<Payload>,
        identity: impl Into<String>,
    ) -> Result<RecordActivityTaskHeartbeatResponse, tonic::Status> {
        let response = self
            .inner
            .record_activity_task_heartbeat(req(RecordActivityTaskHeartbeatRequest {
                task_token,
                details,
                identity: identity.into(),
            }))
            .await?;
        Ok(response.into_inner())
    }

    /// Complete a decision task emitted by a workflow implementation. This
    /// transport method does not decide the workflow history; it only sends
    /// the SDK-compatible decisions produced by that executor.
    pub async fn complete_decision_task(
        &mut self,
        task_token: Vec<u8>,
        decisions: Vec<cadence_proto::api::Decision>,
        identity: impl Into<String>,
        binary_checksum: impl Into<String>,
    ) -> Result<RespondDecisionTaskCompletedResponse, tonic::Status> {
        let response = self
            .inner
            .respond_decision_task_completed(req(RespondDecisionTaskCompletedRequest {
                task_token,
                decisions,
                execution_context: Vec::new(),
                identity: identity.into(),
                sticky_attributes: None,
                return_new_decision_task: false,
                force_create_new_decision_task: false,
                binary_checksum: binary_checksum.into(),
                query_results: std::collections::HashMap::new(),
            }))
            .await?;
        Ok(response.into_inner())
    }
    /// Fetch the next history page of a decision task (non-sticky tasks carry
    /// the history in pages).
    pub async fn get_history_page(
        &mut self,
        domain: impl Into<String>,
        execution: cadence_proto::api::WorkflowExecution,
        next_page_token: Vec<u8>,
    ) -> Result<cadence_proto::api::GetWorkflowExecutionHistoryResponse, tonic::Status> {
        self.get_workflow_history_page(domain.into(), Some(execution), next_page_token, RPC_TIMEOUT)
            .await
    }

    pub(crate) async fn get_workflow_history_page(
        &mut self,
        domain: String,
        execution: Option<cadence_proto::api::WorkflowExecution>,
        next_page_token: Vec<u8>,
        timeout: std::time::Duration,
    ) -> Result<cadence_proto::api::GetWorkflowExecutionHistoryResponse, tonic::Status> {
        let request = req_with_timeout(
            cadence_proto::api::GetWorkflowExecutionHistoryRequest {
                domain,
                workflow_execution: execution,
                page_size: 1000,
                next_page_token,
                wait_for_new_event: false,
                history_event_filter_type: 1,
                skip_archival: true,
                query_consistency_level: 0,
            },
            timeout,
        );
        let response = self
            .frontend
            .get_workflow_execution_history(request)
            .await?;
        Ok(response.into_inner())
    }

    /// Complete a decision task, optionally answering consistent queries.
    pub async fn respond_decision_task_completed(
        &mut self,
        request: RespondDecisionTaskCompletedRequest,
    ) -> Result<RespondDecisionTaskCompletedResponse, tonic::Status> {
        let response = self
            .inner
            .respond_decision_task_completed(req(request))
            .await?;
        Ok(response.into_inner())
    }

    pub async fn fail_decision_task(
        &mut self,
        task_token: Vec<u8>,
        cause: i32,
        details: Vec<u8>,
        identity: impl Into<String>,
        binary_checksum: impl Into<String>,
    ) -> Result<(), tonic::Status> {
        self.inner
            .respond_decision_task_failed(req(
                cadence_proto::api::RespondDecisionTaskFailedRequest {
                    task_token,
                    cause,
                    details: Some(Payload { data: details }),
                    identity: identity.into(),
                    binary_checksum: binary_checksum.into(),
                },
            ))
            .await?;
        Ok(())
    }

    /// Answer a legacy (non-consistent) query task.
    pub async fn complete_query_task(
        &mut self,
        task_token: Vec<u8>,
        result: cadence_proto::api::WorkflowQueryResult,
    ) -> Result<(), tonic::Status> {
        self.inner
            .respond_query_task_completed(req(
                cadence_proto::api::RespondQueryTaskCompletedRequest {
                    task_token,
                    result: Some(result),
                    worker_version_info: None,
                },
            ))
            .await?;
        Ok(())
    }

    pub async fn cancel_activity_task(
        &mut self,
        task_token: Vec<u8>,
        details: Option<Payload>,
        identity: impl Into<String>,
    ) -> Result<(), tonic::Status> {
        self.inner
            .respond_activity_task_canceled(req(
                cadence_proto::api::RespondActivityTaskCanceledRequest {
                    task_token,
                    details,
                    identity: identity.into(),
                },
            ))
            .await?;
        Ok(())
    }
}

#[cfg(test)]
mod metadata_tests {
    use super::*;

    #[test]
    fn activity_rpc_timeout_is_capped_by_the_remaining_budget() {
        use std::time::Duration;

        let short = req_with_timeout((), Duration::from_millis(125));
        let intercepted = FrontendMetadata::Sdk.call(short).unwrap();
        assert_eq!(
            intercepted.metadata().get("grpc-timeout").unwrap(),
            "125000u"
        );
        let long = req_with_timeout((), Duration::from_secs(20));
        assert_eq!(
            long.metadata().get("grpc-timeout"),
            req(()).metadata().get("grpc-timeout")
        );
    }

    #[test]
    fn sdk_metadata_supplies_yarpc_and_cadence_headers() {
        let request = FrontendMetadata::Sdk.call(tonic::Request::new(())).unwrap();
        let metadata = request.metadata();
        for (key, expected) in [
            ("rpc-service", "cadence-frontend"),
            ("rpc-caller", "cadence-worker"),
            ("rpc-encoding", "proto"),
            ("cadence-caller-type", "sdk"),
            ("cadence-client-name", "uber-go"),
            ("cadence-client-library-version", "1.3.0"),
            ("cadence-client-feature-version", "1.7.0"),
            ("cadence-client-feature-flags", "{}"),
            ("grpc-timeout", "10000000u"),
        ] {
            assert_eq!(metadata.get(key).unwrap(), expected, "{key}");
        }

        let long_poll = req_long(());
        let timeout = long_poll.metadata().get("grpc-timeout").unwrap().clone();
        let intercepted = FrontendMetadata::Sdk.call(long_poll).unwrap();
        assert_eq!(intercepted.metadata().get("grpc-timeout"), Some(&timeout));
    }

    #[test]
    fn client_bean_preserves_async_application_headers_and_timeout() {
        let mut request = tonic::Request::new(());
        request.set_timeout(std::time::Duration::from_secs(3));
        let metadata = request.metadata_mut();
        for (key, value) in [
            ("rpc-caller", "enqueue-caller"),
            ("rpc-service", "enqueue-service"),
            ("rpc-encoding", "thrift"),
            ("cadence-client-name", "custom-sdk"),
            ("cadence-caller-type", "cli"),
            ("cadence-authorization", "test-token"),
        ] {
            metadata.insert(key, MetadataValue::from_static(value));
        }

        let request = FrontendMetadata::ClientBean.call(request).unwrap();
        let metadata = request.metadata();
        for (key, expected) in [
            ("rpc-service", "cadence-frontend"),
            ("rpc-caller", "cadence-xdc-client"),
            ("rpc-encoding", "proto"),
            ("cadence-client-name", "custom-sdk"),
            ("cadence-caller-type", "cli"),
            ("cadence-authorization", "test-token"),
            ("grpc-timeout", "3000000u"),
        ] {
            assert_eq!(metadata.get(key).unwrap(), expected, "{key}");
        }
        assert!(!metadata.contains_key("cadence-client-feature-version"));

        let request = FrontendMetadata::ClientBean
            .call(tonic::Request::new(()))
            .unwrap();
        assert_eq!(
            request.metadata().get("cadence-caller-type").unwrap(),
            "internal"
        );
        assert!(!request.metadata().contains_key("cadence-client-name"));
    }
}
