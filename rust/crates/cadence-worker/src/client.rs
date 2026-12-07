//! Outbound Cadence WorkerAPI client used by internal workflow workers.

// tonic RPC calls intentionally return `Status` directly, matching generated
// service signatures and the other Cadence service crates.
#![allow(clippy::result_large_err)]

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
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};

/// Go client default RPC timeout (non-poll calls).
const RPC_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
/// Go client long-poll timeout.
const LONG_POLL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(150);

fn req<T>(msg: T) -> tonic::Request<T> {
    let mut r = tonic::Request::new(msg);
    r.set_timeout(RPC_TIMEOUT);
    r
}

fn req_long<T>(msg: T) -> tonic::Request<T> {
    let mut r = tonic::Request::new(msg);
    r.set_timeout(LONG_POLL_TIMEOUT);
    r
}

#[derive(Clone)]
pub struct CadenceClient {
    inner: WorkerApiClient<Channel>,
    frontend: WorkflowApiClient<Channel>,
    domain: cadence_proto::api::domain_api_client::DomainApiClient<Channel>,
    visibility: cadence_proto::api::visibility_api_client::VisibilityApiClient<Channel>,
}

impl CadenceClient {
    /// Connect to the configured public Frontend gRPC endpoint.
    pub async fn connect(endpoint: impl AsRef<str>) -> anyhow::Result<Self> {
        let endpoint = Endpoint::from_shared(endpoint.as_ref().to_owned())?;
        let channel = endpoint.connect().await?;
        Ok(Self::from_channel(channel))
    }

    /// Connect with the same TLS settings used by generated Cadence clients.
    pub async fn connect_tls(
        endpoint: impl AsRef<str>,
        tls: ClientTlsConfig,
    ) -> anyhow::Result<Self> {
        let endpoint = Endpoint::from_shared(endpoint.as_ref().to_owned())?.tls_config(tls)?;
        let channel = endpoint.connect().await?;
        Ok(Self::from_channel(channel))
    }

    /// Build a client that connects on first use (remote clusters).
    pub fn connect_lazy(endpoint: impl AsRef<str>) -> anyhow::Result<Self> {
        let endpoint = Endpoint::from_shared(endpoint.as_ref().to_owned())?;
        Ok(Self::from_channel(endpoint.connect_lazy()))
    }

    pub fn from_channel(channel: Channel) -> Self {
        Self {
            inner: WorkerApiClient::new(channel.clone()),
            domain: cadence_proto::api::domain_api_client::DomainApiClient::new(channel.clone()),
            visibility: cadence_proto::api::visibility_api_client::VisibilityApiClient::new(channel.clone()),
            frontend: WorkflowApiClient::new(channel),
        }
    }

    /// Obtain an owned generated client for poller calls.
    pub fn worker_api(&self) -> WorkerApiClient<Channel> {
        self.inner.clone()
    }

    pub fn domain_api(&self) -> cadence_proto::api::domain_api_client::DomainApiClient<Channel> {
        self.domain.clone()
    }

    pub fn visibility_api(&self) -> cadence_proto::api::visibility_api_client::VisibilityApiClient<Channel> {
        self.visibility.clone()
    }

    pub fn workflow_api(&self) -> WorkflowApiClient<Channel> {
        self.frontend.clone()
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
        let response = self
            .frontend
            .start_workflow_execution(req(request))
            .await?;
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
            .respond_activity_task_completed(req(
                RespondActivityTaskCompletedRequest {
                    task_token,
                    result,
                    identity: identity.into(),
                },
            ))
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
            .record_activity_task_heartbeat(req(
                RecordActivityTaskHeartbeatRequest {
                    task_token,
                    details,
                    identity: identity.into(),
                },
            ))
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
            .respond_decision_task_completed(req(
                RespondDecisionTaskCompletedRequest {
                    task_token,
                    decisions,
                    execution_context: Vec::new(),
                    identity: identity.into(),
                    sticky_attributes: None,
                    return_new_decision_task: false,
                    force_create_new_decision_task: false,
                    binary_checksum: binary_checksum.into(),
                    query_results: std::collections::HashMap::new(),
                },
            ))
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
        self.get_workflow_history_page(domain.into(), Some(execution), next_page_token)
            .await
    }

    pub(crate) async fn get_workflow_history_page(
        &mut self,
        domain: String,
        execution: Option<cadence_proto::api::WorkflowExecution>,
        next_page_token: Vec<u8>,
    ) -> Result<cadence_proto::api::GetWorkflowExecutionHistoryResponse, tonic::Status> {
        let response = self
            .frontend
            .get_workflow_execution_history(req(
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
            ))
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
