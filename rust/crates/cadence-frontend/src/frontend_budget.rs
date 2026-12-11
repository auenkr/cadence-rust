//! Hosted-only Frontend envelope diagnostic. No fixture is linked into the service.
use std::{
    any::Any,
    collections::HashMap,
    sync::{
        atomic::{AtomicUsize, Ordering::Relaxed},
        Arc, OnceLock,
    },
    time::{Duration, Instant},
};

use base64::{engine::general_purpose::STANDARD, Engine};
use cadence_api::{service_types as st, tasks as tk, types as ty};
use cadence_persistence::history_reader::{HistoryNodeRow, HistoryNodeStore};
use cadence_proto::{admin, convert as cv, history as h, matching as m, shared};
use cadence_service_core::handlers::AppState;
use cadence_service_core::tchannel_json_client::{call_thrift, JsonCallError, ThriftResponse};
use cadence_thrift::{
    protocol::{Reader, Writer},
    value::{read_struct, write_struct, Struct, ToThrift, Value},
};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use tonic::{Request, Response, Status};

const DOMAIN: &str = "frontend-budget";
const DOMAIN_ID: &str = "8312c604-efb5-4bc8-b59d-8af45f96e229";
const CALLER: &str = "cadence-benchmark";
const STAGE: &str = "frontend-budget-stage";
const PRIMARY_PORT: u16 = 17933;
const PEER_PORT: u16 = 17834;

type Replies = HashMap<&'static str, Box<dyn Any + Send + Sync>>;
type Responses = HashMap<String, Replies>;

struct Fixture {
    responses: Responses,
    direct: bool,
    completion_requests: HashMap<String, h::RespondDecisionTaskCompletedRequest>,
    verified_completions: AtomicUsize,
    calls: AtomicUsize,
    pending_polls: AtomicUsize,
    cancelled_polls: AtomicUsize,
    stalled: std::sync::Mutex<Option<m::PollForDecisionTaskRequest>>,
}

static FIXTURE: OnceLock<Arc<Fixture>> = OnceLock::new();

pub(super) async fn direct_peer<A: Sync + 'static, B: Clone + Send + Sync + 'static>(
    method: &str,
    request: &Request<A>,
) -> Option<Result<Response<B>, Status>> {
    let fixture = FIXTURE.get().filter(|f| f.direct)?;
    Some(fixture.reply(method, request).await)
}

impl Fixture {
    #[allow(clippy::result_large_err)] // Match the generated tonic peer interface.
    async fn reply<A: Sync + 'static, B: Clone + Send + Sync + 'static>(
        &self,
        method: &str,
        request: &Request<A>,
    ) -> Result<Response<B>, Status> {
        let metadata = request.metadata();
        assert_eq!(metadata.get("rpc-caller").unwrap(), "cadence-frontend");
        assert_eq!(metadata.get("rpc-encoding").unwrap(), "proto");
        assert!(metadata.get("grpc-timeout").is_some());
        if method == "CancelOutstandingPoll" {
            let request = (request.get_ref() as &dyn Any)
                .downcast_ref::<m::CancelOutstandingPollRequest>()
                .unwrap();
            let stalled = self.stalled.lock().unwrap();
            let expected = stalled.as_ref().expect("cancel without a stalled poll");
            assert_eq!(request.poller_id, expected.poller_id);
            assert_eq!(request.domain_id, expected.domain_id);
            assert_eq!(
                request.task_list.as_ref().unwrap().name,
                expected
                    .request
                    .as_ref()
                    .unwrap()
                    .task_list
                    .as_ref()
                    .unwrap()
                    .name
            );
            self.calls.fetch_add(1, Relaxed);
            self.cancelled_polls.fetch_add(1, Relaxed);
            return Ok(Response::new(
                (Box::new(m::CancelOutstandingPollResponse {}) as Box<dyn Any>)
                    .downcast::<B>()
                    .map(|value| *value)
                    .unwrap(),
            ));
        }
        let sdk_stage;
        let stage = if let Some(value) = metadata.get(STAGE) {
            value.to_str().unwrap()
        } else {
            let body = request.get_ref() as &dyn Any;
            let workflow = match method {
                "StartWorkflowExecution" => {
                    let start = body
                        .downcast_ref::<h::StartWorkflowExecutionRequest>()
                        .unwrap()
                        .request
                        .as_ref()
                        .unwrap();
                    assert_eq!(start.workflow_type.as_ref().unwrap().name, "main.flow");
                    assert_eq!(
                        start
                            .execution_start_to_close_timeout
                            .as_ref()
                            .unwrap()
                            .seconds,
                        60
                    );
                    assert_eq!(
                        start.task_start_to_close_timeout.as_ref().unwrap().seconds,
                        10
                    );
                    assert_eq!(
                        serde_json::from_slice::<String>(&start.input.as_ref().unwrap().data)
                            .unwrap(),
                        "x".repeat(1024)
                    );
                    &start.workflow_id
                }
                "PollMutableState" => {
                    &body
                        .downcast_ref::<h::PollMutableStateRequest>()
                        .unwrap()
                        .workflow_execution
                        .as_ref()
                        .unwrap()
                        .workflow_id
                }
                _ => panic!("unexpected untagged RPC {method}"),
            };
            sdk_stage = format!("sdk-{workflow}");
            &sdk_stage
        };
        self.calls.fetch_add(1, Relaxed);
        if !self.completion_requests.is_empty() && method == "RespondDecisionTaskCompleted" {
            let actual = (request.get_ref() as &dyn Any)
                .downcast_ref::<h::RespondDecisionTaskCompletedRequest>()
                .unwrap();
            assert_eq!(&self.completion_requests[stage], actual, "{stage}");
            assert_eq!(
                crate::workflow_backend::FIXTURE_COMPLETION
                    .try_with(|_| ())
                    .is_ok(),
                uses_typed_completion()
            );
            self.verified_completions.fetch_add(1, Relaxed);
        }
        if method == "PollForDecisionTask" && stage == "stall" {
            let poll = (request.get_ref() as &dyn Any)
                .downcast_ref::<m::PollForDecisionTaskRequest>()
                .unwrap();
            assert_eq!(poll.request.as_ref().unwrap().identity, "fixture");
            assert_eq!(poll.domain_id, DOMAIN_ID);
            assert!(uuid::Uuid::parse_str(&poll.poller_id).is_ok());
            *self.stalled.lock().unwrap() = Some(poll.clone());
            struct Pending<'a>(&'a AtomicUsize);
            impl Drop for Pending<'_> {
                fn drop(&mut self) {
                    self.0.fetch_sub(1, Relaxed);
                }
            }
            self.pending_polls.fetch_add(1, Relaxed);
            let _pending = Pending(&self.pending_polls);
            return std::future::pending().await;
        }
        let response = self
            .responses
            .get(stage)
            .and_then(|replies| replies.get(method))
            .and_then(|value| value.downcast_ref::<B>())
            .unwrap_or_else(|| panic!("unexpected peer call {stage}/{method}"));
        Ok(Response::new(response.clone()))
    }
}

#[derive(Clone)]
struct Peer(Arc<Fixture>);

macro_rules! peer_impl {
    ($api:path, $($name:ident, $method:literal, $input:ty, $output:ty);+ $(;)?) => {
        #[tonic::async_trait]
        impl $api for Peer {
            $(
                async fn $name(
                    &self,
                    request: Request<$input>,
                ) -> Result<Response<$output>, Status> {
                    self.0.reply($method, &request).await
                }
            )+
        }
    };
}

peer_impl!(
    h::history_api_server::HistoryApi,
    start_workflow_execution, "StartWorkflowExecution", h::StartWorkflowExecutionRequest, h::StartWorkflowExecutionResponse;
    respond_decision_task_completed, "RespondDecisionTaskCompleted", h::RespondDecisionTaskCompletedRequest, h::RespondDecisionTaskCompletedResponse;
    respond_activity_task_completed, "RespondActivityTaskCompleted", h::RespondActivityTaskCompletedRequest, h::RespondActivityTaskCompletedResponse;
    poll_mutable_state, "PollMutableState", h::PollMutableStateRequest, h::PollMutableStateResponse;
);

peer_impl!(
    m::matching_api_server::MatchingApi,
    poll_for_decision_task, "PollForDecisionTask", m::PollForDecisionTaskRequest, m::PollForDecisionTaskResponse;
    poll_for_activity_task, "PollForActivityTask", m::PollForActivityTaskRequest, m::PollForActivityTaskResponse;
    cancel_outstanding_poll, "CancelOutstandingPoll", m::CancelOutstandingPollRequest, m::CancelOutstandingPollResponse;
);

#[derive(Deserialize)]
struct CapturedNode {
    id: i64,
    encoding: String,
    data: String,
}

#[derive(Deserialize)]
struct Capture {
    workflow_id: String,
    run_id: String,
    nodes: Vec<CapturedNode>,
    sdk_history: Vec<serde_json::Value>,
}

#[derive(Debug)]
struct CapturedStore(HashMap<[u8; 16], Vec<HistoryNodeRow>>);

impl HistoryNodeStore for CapturedStore {
    fn select_nodes(
        &self,
        _shard_id: i32,
        tree_id: [u8; 16],
        branch_id: [u8; 16],
        min_node: i64,
        max_node: i64,
        limit: i64,
    ) -> Result<Vec<HistoryNodeRow>, cadence_persistence::history_reader::HistoryReadError> {
        assert_eq!(tree_id, branch_id);
        Ok(self.0[&tree_id]
            .iter()
            .filter(|row| (min_node..max_node).contains(&row.node_id))
            .take(limit as usize)
            .cloned()
            .collect())
    }
}

#[derive(Clone, serde::Serialize)]
struct Call {
    method: &'static str,
    stage: String,
    timeout_ms: u64,
    #[serde(serialize_with = "cadence_api::b64::serialize_bytes")]
    request: Vec<u8>,
}

impl Call {
    fn new<T: ToThrift>(method: &'static str, stage: String, request: &T) -> Self {
        let mut writer = Writer::new();
        write_struct(
            &mut writer,
            &Struct {
                fields: vec![(1, Value::Struct(request.to_thrift()))],
            },
        );
        let timeout_ms = match method {
            "PollForDecisionTask" | "PollForActivityTask" => 150_000,
            "StartWorkflowExecution" => 5_000,
            "GetWorkflowExecutionHistory" if stage.ends_with("-close") => 25_000,
            "GetWorkflowExecutionHistory" => 5_000,
            _ => 10_000,
        };
        Self {
            method,
            stage,
            timeout_ms,
            request: writer.into_bytes(),
        }
    }

    fn headers(&self) -> Vec<(String, String)> {
        vec![
            (STAGE.into(), self.stage.clone()),
            ("cadence-client-name".into(), "uber-go".into()),
            ("cadence-client-library-version".into(), "1.3.0".into()),
            ("cadence-client-feature-version".into(), "1.7.0".into()),
            ("cadence-caller-type".into(), "sdk".into()),
            ("cadence-client-feature-flags".into(), "{}".into()),
        ]
    }

    async fn socket_reply(&self) -> Result<ThriftResponse, JsonCallError> {
        call_thrift(
            &format!("127.0.0.1:{PRIMARY_PORT}"),
            "cadence-frontend",
            &format!("WorkflowService::{}", self.method),
            CALLER,
            &self.headers(),
            &self.request,
            Duration::from_millis(self.timeout_ms),
        )
        .await
    }

    async fn via_socket(&self) -> (Struct, bool) {
        let reply = self.socket_reply().await.unwrap();
        (
            read_struct(&mut Reader::new(&reply.body)).unwrap(),
            reply.application_error,
        )
    }

    async fn dispatch(&self, state: &AppState) -> (Vec<u8>, bool) {
        let headers = self
            .headers()
            .into_iter()
            .chain([("cn".into(), CALLER.into()), ("as".into(), "thrift".into())])
            .collect();
        let request = read_struct(&mut Reader::new(&self.request)).unwrap();
        let deadline = Instant::now() + Duration::from_millis(self.timeout_ms);
        let (result, error) = tokio::time::timeout_at(
            deadline.into(),
            cadence_service_core::yarpc::dispatch_with_headers(
                state,
                self.method,
                &request,
                deadline,
                headers,
            ),
        )
        .await
        .unwrap()
        .unwrap();
        let mut writer = Writer::new();
        write_struct(&mut writer, &result);
        (writer.into_bytes(), error.is_some())
    }
}

struct Echo {
    calls: Vec<Call>,
    events: Vec<serde_json::Value>,
    payload: Vec<u8>,
}

fn returned_completion(echo: &Echo) -> tk::RespondDecisionTaskCompletedRequest {
    let call = echo
        .calls
        .iter()
        .find(|call| call.stage == "local-schedule")
        .unwrap();
    let mut request = read_struct(&mut Reader::new(&call.request))
        .unwrap()
        .opt_struct::<tk::RespondDecisionTaskCompletedRequest>(1)
        .unwrap()
        .unwrap();
    request.execution_context = vec![0, 255, 128];
    request.force_create_new_decision_task = true;
    request.sticky_attributes = Some(ty::StickyExecutionAttributes {
        worker_task_list: Some(ty::TaskList {
            name: "sticky".into(),
            ..Default::default()
        }),
        schedule_to_start_timeout_seconds: Some(12),
    });
    request.query_results = Some(HashMap::from([
        (
            "first".into(),
            tk::WorkflowQueryResult {
                answer: vec![1, 255],
                ..Default::default()
            },
        ),
        (
            "second".into(),
            tk::WorkflowQueryResult {
                error_message: "fixture query error".into(),
                ..Default::default()
            },
        ),
    ]));
    request
}

fn expected_completion_requests(
    echoes: &[Echo],
) -> HashMap<String, h::RespondDecisionTaskCompletedRequest> {
    let mut expected: HashMap<_, _> = echoes
        .iter()
        .flat_map(|echo| &echo.calls)
        .filter(|call| call.method == "RespondDecisionTaskCompleted")
        .map(|call| {
            let request = read_struct(&mut Reader::new(&call.request))
                .unwrap()
                .opt_struct::<tk::RespondDecisionTaskCompletedRequest>(1)
                .unwrap()
                .unwrap();
            (call.stage.clone(), decision_completion_envelope(request))
        })
        .collect();
    expected.insert(
        "local-returned".into(),
        decision_completion_envelope(returned_completion(&echoes[0])),
    );
    expected
}

fn decision_completion_envelope(
    request: tk::RespondDecisionTaskCompletedRequest,
) -> h::RespondDecisionTaskCompletedRequest {
    h::RespondDecisionTaskCompletedRequest {
        domain_id: DOMAIN_ID.into(),
        request: Some(cv::client::respond_decision_completed_request_out(request).unwrap()),
    }
}

fn load(direct: bool) -> (Arc<Fixture>, CapturedStore, Vec<Echo>) {
    let capture: HashMap<String, Capture> =
        serde_json::from_str(include_str!("../tests/fixtures/echo-history.json")).unwrap();
    let mut responses: Responses = HashMap::new();
    let mut rows = HashMap::new();
    let mut echoes = Vec::new();
    for route in ["local", "matching"] {
        let case = &capture[route];
        let stage = |name| format!("{route}-{name}");
        let execution = ty::WorkflowExecution {
            workflow_id: case.workflow_id.clone(),
            run_id: case.run_id.clone(),
        };
        let branch = cadence_persistence::history_branch::new_token(&case.run_id, &case.run_id);
        rows.insert(
            *uuid::Uuid::parse_str(&case.run_id).unwrap().as_bytes(),
            case.nodes
                .iter()
                .map(|node| HistoryNodeRow {
                    node_id: node.id,
                    txn_id: 1,
                    data: STANDARD.decode(&node.data).unwrap(),
                    encoding: node.encoding.clone(),
                })
                .collect(),
        );
        let events = &case.sdk_history;
        let start = &events[0]["workflowExecutionStartedEventAttributes"];
        let activity = &events[4]["activityTaskScheduledEventAttributes"];
        let completed = &events[3]["decisionTaskCompletedEventAttributes"];
        let payload = STANDARD
            .decode(
                events[10]["workflowExecutionCompletedEventAttributes"]["result"]
                    .as_str()
                    .unwrap(),
            )
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<String>(&payload).unwrap(),
            "x".repeat(1024)
        );
        let identity = completed["identity"].as_str().unwrap().to_owned();
        let checksum = completed["binaryChecksum"].as_str().unwrap().to_owned();
        let list: ty::TaskList = serde_json::from_value(start["taskList"].clone()).unwrap();
        let workflow_type = cadence_proto::api::WorkflowType {
            name: "main.flow".into(),
        };
        let token = |schedule_id| {
            cadence_api::tasktoken::JsonTaskTokenSerializer::serialize(
                &cadence_api::tasktoken::TaskToken {
                    domain_id: DOMAIN_ID.into(),
                    workflow_id: case.workflow_id.clone(),
                    run_id: case.run_id.clone(),
                    schedule_id,
                    workflow_type: if schedule_id == 5 {
                        "main.flow".into()
                    } else {
                        String::new()
                    },
                    activity_id: if schedule_id == 5 {
                        "0".into()
                    } else {
                        String::new()
                    },
                    activity_type: if schedule_id == 5 {
                        "main.echo".into()
                    } else {
                        String::new()
                    },
                    ..Default::default()
                },
            )
            .unwrap()
        };
        let timestamp = |i: usize| cv::timestamp_nanos(events[i]["timestamp"].as_i64().unwrap());
        let mut schedule: tk::ScheduleActivityTaskDecisionAttributes =
            serde_json::from_value(activity.clone()).unwrap();
        schedule.request_local_dispatch = true;

        macro_rules! response {
            ($stage:expr, $method:literal, $response:expr) => {
                assert!(responses
                    .entry($stage)
                    .or_default()
                    .insert($method, Box::new($response))
                    .is_none());
            };
        }
        let start_reply = h::StartWorkflowExecutionResponse {
            run_id: case.run_id.clone(),
        };
        let history = h::PollMutableStateResponse {
            workflow_execution: Some(cv::execution_out(execution.clone())),
            workflow_type: Some(workflow_type.clone()),
            next_event_id: 12,
            previous_started_event_id: Some(9),
            last_first_event_id: 10,
            task_list: Some(cv::task_list_out(list.clone())),
            current_branch_token: branch.clone(),
            version_histories: Some(shared::VersionHistories {
                current_version_history_index: 0,
                histories: vec![admin::VersionHistory {
                    branch_token: branch.clone(),
                    items: vec![admin::VersionHistoryItem {
                        event_id: 11,
                        version: events[10]["version"].as_i64().unwrap_or(-24),
                    }],
                }],
            }),
            workflow_state: shared::WorkflowState::Completed as i32,
            workflow_close_state: cadence_proto::api::WorkflowExecutionCloseStatus::Completed
                as i32,
            ..Default::default()
        };
        response!(
            stage("start"),
            "StartWorkflowExecution",
            start_reply.clone()
        );
        response!(
            format!("sdk-{}", case.workflow_id),
            "StartWorkflowExecution",
            start_reply
        );
        response!(stage("close"), "PollMutableState", history.clone());
        response!(stage("history"), "PollMutableState", history.clone());
        response!(
            format!("sdk-{}", case.workflow_id),
            "PollMutableState",
            history
        );
        response!(
            stage("empty"),
            "PollForDecisionTask",
            m::PollForDecisionTaskResponse::default()
        );
        response!(
            stage("hint"),
            "PollForDecisionTask",
            m::PollForDecisionTaskResponse {
                auto_config_hint: Some(cv::auto_config_hint_out(ty::AutoConfigHint {
                    enable_auto_config: true,
                    poller_wait_time_in_ms: 37,
                })),
                ..Default::default()
            }
        );
        for (name, scheduled, started, previous) in
            [("first", 2, 3, None), ("second", 8, 9, Some(3))]
        {
            response!(
                stage(name),
                "PollForDecisionTask",
                m::PollForDecisionTaskResponse {
                    task_token: token(scheduled),
                    workflow_execution: Some(cv::execution_out(execution.clone())),
                    workflow_type: Some(workflow_type.clone()),
                    previous_started_event_id: previous,
                    started_event_id: started,
                    next_event_id: started + 1,
                    workflow_execution_task_list: Some(cv::task_list_out(list.clone())),
                    event_store_version: 2,
                    branch_token: branch.clone(),
                    scheduled_time: Some(timestamp((scheduled - 1) as usize)),
                    started_time: Some(timestamp((started - 1) as usize)),
                    total_history_bytes: case
                        .nodes
                        .iter()
                        .filter(|node| node.id <= started)
                        .map(|node| STANDARD.decode(&node.data).unwrap().len() as i64)
                        .sum(),
                    ..Default::default()
                }
            );
        }
        let mut dispatched = HashMap::new();
        if route == "local" {
            dispatched.insert(
                "0".into(),
                cadence_proto::api::ActivityLocalDispatchInfo {
                    activity_id: "0".into(),
                    scheduled_time: Some(timestamp(4)),
                    started_time: Some(timestamp(5)),
                    scheduled_time_of_this_attempt: Some(timestamp(4)),
                    task_token: token(5),
                },
            );
        }
        response!(
            stage("schedule"),
            "RespondDecisionTaskCompleted",
            h::RespondDecisionTaskCompletedResponse {
                activities_to_dispatch_locally: dispatched,
                ..Default::default()
            }
        );
        response!(
            stage("returned"),
            "RespondDecisionTaskCompleted",
            h::RespondDecisionTaskCompletedResponse {
                started_response: Some(h::RecordDecisionTaskStartedResponse {
                    workflow_type: Some(workflow_type.clone()),
                    previous_started_event_id: Some(3),
                    scheduled_event_id: 8,
                    started_event_id: 9,
                    next_event_id: 10,
                    attempt: 2,
                    sticky_execution_enabled: true,
                    workflow_execution_task_list: Some(cv::task_list_out(list.clone())),
                    event_store_version: 2,
                    branch_token: branch.clone(),
                    scheduled_time: Some(timestamp(7)),
                    started_time: Some(timestamp(8)),
                    ..Default::default()
                }),
                ..Default::default()
            }
        );
        response!(
            stage("complete"),
            "RespondDecisionTaskCompleted",
            h::RespondDecisionTaskCompletedResponse::default()
        );
        response!(
            stage("activity"),
            "PollForActivityTask",
            m::PollForActivityTaskResponse {
                task_token: token(5),
                workflow_execution: Some(cv::execution_out(execution.clone())),
                activity_id: "0".into(),
                activity_type: Some(cadence_proto::api::ActivityType {
                    name: "main.echo".into()
                }),
                input: cv::payload(schedule.input.clone()),
                scheduled_time: Some(timestamp(4)),
                started_time: Some(timestamp(5)),
                scheduled_time_of_this_attempt: Some(timestamp(4)),
                schedule_to_close_timeout: Some(cv::duration(60)),
                start_to_close_timeout: Some(cv::duration(60)),
                workflow_type: Some(workflow_type),
                workflow_domain: DOMAIN.into(),
                ..Default::default()
            }
        );
        response!(
            stage("activity-complete"),
            "RespondActivityTaskCompleted",
            h::RespondActivityTaskCompletedResponse::default()
        );
        let start_request = ty::StartWorkflowExecutionRequest {
            domain: DOMAIN.into(),
            workflow_id: case.workflow_id.clone(),
            workflow_type: serde_json::from_value(start["workflowType"].clone()).unwrap(),
            task_list: Some(list.clone()),
            input: STANDARD.decode(start["input"].as_str().unwrap()).unwrap(),
            execution_start_to_close_timeout_seconds: Some(60),
            task_start_to_close_timeout_seconds: Some(10),
            identity: start["identity"].as_str().unwrap().into(),
            request_id: start["requestId"].as_str().unwrap().into(),
            workflow_id_reuse_policy: Some(
                cadence_api::enums::WorkflowIDReusePolicy::AllowDuplicateFailedOnly,
            ),
            header: Some(ty::Header::default()),
            ..Default::default()
        };
        let poll = tk::PollForDecisionTaskRequest {
            domain: DOMAIN.into(),
            task_list: Some(list.clone()),
            identity: identity.clone(),
            binary_checksum: checksum.clone(),
        };
        let decision = |schedule, value| tk::RespondDecisionTaskCompletedRequest {
            task_token: token(schedule),
            decisions: vec![value],
            identity: identity.clone(),
            binary_checksum: checksum.clone(),
            return_new_decision_task: true,
            ..Default::default()
        };
        let mut calls = vec![
            Call::new("StartWorkflowExecution", stage("start"), &start_request),
            Call::new("PollForDecisionTask", stage("first"), &poll),
            Call::new(
                "RespondDecisionTaskCompleted",
                stage("schedule"),
                &decision(
                    2,
                    tk::Decision {
                        decision_type: Some(cadence_api::enums::DecisionType::ScheduleActivityTask),
                        schedule_activity_task_decision_attributes: Some(schedule),
                        ..Default::default()
                    },
                ),
            ),
        ];
        if route == "matching" {
            calls.push(Call::new(
                "PollForActivityTask",
                stage("activity"),
                &tk::PollForActivityTaskRequest {
                    domain: DOMAIN.into(),
                    task_list: Some(list.clone()),
                    identity: identity.clone(),
                    task_list_metadata: Some(ty::TaskListMetadata {
                        max_tasks_per_second: Some(100_000.0),
                    }),
                },
            ));
        }
        calls.extend([
            Call::new(
                "RespondActivityTaskCompleted",
                stage("activity-complete"),
                &tk::RespondActivityTaskCompletedRequest {
                    task_token: token(5),
                    result: payload.clone(),
                    identity: identity.clone(),
                },
            ),
            Call::new("PollForDecisionTask", stage("second"), &poll),
            Call::new(
                "RespondDecisionTaskCompleted",
                stage("complete"),
                &decision(
                    8,
                    tk::Decision {
                        decision_type: Some(
                            cadence_api::enums::DecisionType::CompleteWorkflowExecution,
                        ),
                        complete_workflow_execution_decision_attributes: Some(
                            tk::CompleteWorkflowExecutionDecisionAttributes {
                                result: payload.clone(),
                            },
                        ),
                        ..Default::default()
                    },
                ),
            ),
            Call::new(
                "GetWorkflowExecutionHistory",
                stage("close"),
                &st::GetWorkflowExecutionHistoryRequest {
                    domain: DOMAIN.into(),
                    execution: Some(execution.clone()),
                    wait_for_new_event: true,
                    skip_archival: true,
                    history_event_filter_type: Some(
                        cadence_api::HistoryEventFilterType::CloseEvent,
                    ),
                    ..Default::default()
                },
            ),
            Call::new(
                "GetWorkflowExecutionHistory",
                stage("history"),
                &st::GetWorkflowExecutionHistoryRequest {
                    domain: DOMAIN.into(),
                    execution: Some(execution),
                    ..Default::default()
                },
            ),
        ]);
        echoes.push(Echo {
            calls,
            events: events.clone(),
            payload,
        });
    }
    (
        Arc::new(Fixture {
            responses,
            direct,
            completion_requests: if std::env::var_os("FRONTEND_BUDGET_VERIFY_COMPLETION").is_some()
            {
                assert!(direct, "request verification requires the inline peer");
                expected_completion_requests(&echoes)
            } else {
                HashMap::new()
            },
            verified_completions: AtomicUsize::new(0),
            calls: AtomicUsize::new(0),
            pending_polls: AtomicUsize::new(0),
            cancelled_polls: AtomicUsize::new(0),
            stalled: std::sync::Mutex::new(None),
        }),
        CapturedStore(rows),
        echoes,
    )
}

async fn serve_peer(fixture: Arc<Fixture>) {
    tonic::transport::Server::builder()
        .add_service(h::history_api_server::HistoryApiServer::new(Peer(
            fixture.clone(),
        )))
        .add_service(m::matching_api_server::MatchingApiServer::new(Peer(
            fixture,
        )))
        .serve(([127, 0, 0, 1], PEER_PORT).into())
        .await
        .unwrap();
}

pub(crate) fn uses_typed_reply(operation: &str) -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    matches!(
        operation,
        "PollForDecisionTask" | "RespondDecisionTaskCompleted" | "GetWorkflowExecutionHistory"
    ) && *ENABLED.get_or_init(|| {
        FIXTURE.get().is_some()
            && matches!(
                std::env::var("FRONTEND_BUDGET_HANDLER").as_deref(),
                Ok("typed" | "typed-request")
            )
    })
}

pub(crate) fn uses_typed_completion() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| {
        FIXTURE.get().is_some_and(|fixture| fixture.direct)
            && std::env::var("FRONTEND_BUDGET_HANDLER").as_deref() == Ok("typed-request")
    })
}

fn frontend(store: CapturedStore) -> AppState {
    use cadence_service_core::config::{Config, RpcConfig, ServiceConfig};

    let config = Config {
        services: ["history", "matching"]
            .into_iter()
            .map(|role| {
                (
                    role.into(),
                    ServiceConfig {
                        rpc: RpcConfig {
                            grpc_port: PEER_PORT,
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                )
            })
            .collect(),
        persistence: cadence_service_core::config::PersistenceConfig {
            num_history_shards: 4,
            ..Default::default()
        },
        ..Default::default()
    };
    let mut state = AppState {
        history_node_store: Some(Arc::new(store)),
        ..Default::default()
    };
    state
        .domains
        .create(
            ty::DomainInfo {
                name: DOMAIN.into(),
                status: Some(cadence_api::enums::DomainStatus::Registered),
                uuid: DOMAIN_ID.into(),
                ..Default::default()
            },
            ty::DomainConfiguration::default(),
            ty::DomainReplicationConfiguration {
                active_cluster_name: "cluster0".into(),
                ..Default::default()
            },
            false,
        )
        .unwrap();
    // Keep the admission path active while preventing fixture load from
    // consuming the production default token bucket between timing blocks.
    for key in ["frontend.rps", "frontend.domainrps", "frontend.tasklistrps"] {
        state.admin.dynamic_config.lock().unwrap().update(
            false,
            key,
            vec![cadence_api::admin::DynamicConfigValue {
                value: Some(ty::DataBlob {
                    data: b"1000000".to_vec(),
                    encoding_type: Some(cadence_api::enums::EncodingType::JSON),
                    ..Default::default()
                }),
                filters: Vec::new(),
            }],
        );
    }
    state.admin.dynamic_config.lock().unwrap().update(
        false,
        "frontend.decisionResultCountLimit",
        vec![cadence_api::admin::DynamicConfigValue {
            value: Some(ty::DataBlob {
                data: b"1".to_vec(),
                encoding_type: Some(cadence_api::enums::EncodingType::JSON),
                ..Default::default()
            }),
            filters: Vec::new(),
        }],
    );
    state.workflow_api = Some(
        crate::workflow_backend::build_workflow_api(
            cadence_matching::launcher::FrontendHookContext {
                state: state.clone(),
                config,
            },
        )
        .unwrap(),
    );
    state
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "hosted fixture server"]
async fn frontend_budget_server() {
    let direct = std::env::var("FRONTEND_BUDGET_PEER").unwrap() == "direct";
    let (fixture, rows, _) = load(direct);
    FIXTURE.set(fixture.clone()).ok().unwrap();
    if !direct {
        tokio::spawn(serve_peer(fixture.clone()));
    }
    let observed = fixture.clone();
    std::thread::spawn(move || {
        for line in std::io::stdin().lines() {
            let path = line.unwrap();
            std::fs::write(
                path,
                serde_json::to_vec(&serde_json::json!({
                    "calls": observed.calls.load(Relaxed),
                    "verified_completions": observed.verified_completions.load(Relaxed),
                    "pending_polls": observed.pending_polls.load(Relaxed),
                    "cancelled_polls": observed.cancelled_polls.load(Relaxed),
                }))
                .unwrap(),
            )
            .unwrap();
        }
    });
    cadence_matching::tchannel::serve(([127, 0, 0, 1], PRIMARY_PORT).into(), frontend(rows))
        .await
        .unwrap();
}

fn measured_echo(index: usize, echoes: &[Echo]) -> &Echo {
    // Exact census proportions in each 1,000 workflows, evenly interleaved.
    let matching = (index % 1000 + 1) * 78 / 1000 != (index % 1000) * 78 / 1000;
    &echoes[usize::from(matching)]
}

async fn run_dispatch(
    state: Arc<AppState>,
    echoes: Arc<Vec<Echo>>,
    count: usize,
    concurrency: usize,
) {
    let index = Arc::new(AtomicUsize::new(0));
    let mut workers = tokio::task::JoinSet::new();
    for _ in 0..concurrency {
        let (state, echoes, index) = (state.clone(), echoes.clone(), index.clone());
        workers.spawn(async move {
            loop {
                let offset = index.fetch_add(1, Relaxed);
                if offset >= count {
                    break;
                }
                let calls = &measured_echo(offset, &echoes).calls;
                // The original timing driver only asks for close events.
                for call in &calls[..calls.len() - 1] {
                    let (reply, error) = call.dispatch(&state).await;
                    assert!(!error, "{} {}", call.method, call.stage);
                    std::hint::black_box(reply);
                }
            }
        });
    }
    while let Some(thread) = workers.join_next().await {
        thread.unwrap();
    }
}

fn verify_event_list(history: &st::History, events: &[serde_json::Value]) {
    assert_eq!(history.events.len(), events.len());
    for (observed, expected) in history.events.iter().zip(events) {
        assert_eq!(observed.event_id, expected["eventId"].as_i64().unwrap());
        assert_eq!(
            observed.event_type.unwrap().to_string(),
            expected["eventType"].as_str().unwrap()
        );
        assert_eq!(observed.timestamp, expected["timestamp"].as_i64());
    }
}

type WireCases = Vec<(String, bool, String)>;

fn record_wire(cases: &mut WireCases, label: &str, reply: &Struct, error: bool) {
    let mut writer = Writer::new();
    write_struct(&mut writer, reply);
    cases.push((
        label.to_owned(),
        error,
        format!("{:x}", Sha256::digest(writer.into_bytes())),
    ));
}

async fn verify(state: Option<&AppState>, echoes: &[Echo]) -> WireCases {
    let mut cases = WireCases::new();
    for echo in echoes {
        for call in &echo.calls {
            let (result, error) = if let Some(state) = state {
                let (bytes, error) = call.dispatch(state).await;
                (read_struct(&mut Reader::new(&bytes)).unwrap(), error)
            } else {
                call.via_socket().await
            };
            assert!(!error, "{} {} {result:?}", call.method, call.stage);
            record_wire(&mut cases, &call.stage, &result, error);
            match call.method {
                "PollForDecisionTask" => {
                    let reply = result
                        .opt_struct::<tk::PollForDecisionTaskResponse>(0)
                        .unwrap()
                        .unwrap();
                    assert!(!reply.task_token.is_empty());
                    let end = if call.stage.ends_with("-first") { 3 } else { 9 };
                    verify_event_list(&reply.history.unwrap(), &echo.events[..end]);
                }
                "RespondDecisionTaskCompleted" => {
                    let reply = result
                        .opt_struct::<tk::RespondDecisionTaskCompletedResponse>(0)
                        .unwrap()
                        .unwrap();
                    assert!(reply.decision_task.is_none());
                    let expected_local = call.stage == "local-schedule";
                    assert_eq!(
                        reply.activities_to_dispatch_locally.len(),
                        usize::from(expected_local)
                    );
                    if expected_local {
                        assert!(!reply.activities_to_dispatch_locally["0"]
                            .task_token
                            .is_empty());
                    }
                }
                "PollForActivityTask" => {
                    let reply = result
                        .opt_struct::<tk::PollForActivityTaskResponse>(0)
                        .unwrap()
                        .unwrap();
                    assert_eq!(reply.input, echo.payload);
                    assert_eq!(reply.activity_id, "0");
                }
                "GetWorkflowExecutionHistory" => {
                    let reply = result
                        .opt_struct::<st::GetWorkflowExecutionHistoryResponse>(0)
                        .unwrap()
                        .unwrap();
                    assert!(reply.next_page_token.is_empty());
                    let history = reply.history.unwrap();
                    let expected = if call.stage.ends_with("-close") {
                        &echo.events[10..]
                    } else {
                        &echo.events
                    };
                    verify_event_list(&history, expected);
                    assert_eq!(
                        history
                            .events
                            .last()
                            .unwrap()
                            .workflow_execution_completed_event_attributes
                            .as_ref()
                            .unwrap()
                            .result,
                        echo.payload
                    );
                }
                _ => {}
            }
        }
    }
    cases
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "hosted dispatch budget"]
async fn frontend_budget_dispatch() {
    let direct = std::env::var("FRONTEND_BUDGET_PEER").unwrap() == "direct";
    let root = std::path::PathBuf::from(std::env::var_os("FRONTEND_BUDGET_OUT").unwrap());
    let count = std::env::var("FRONTEND_BUDGET_COUNT")
        .unwrap()
        .parse::<usize>()
        .unwrap();
    let concurrency = std::env::var("FRONTEND_BUDGET_CONCURRENCY")
        .unwrap()
        .parse()
        .unwrap();
    let (fixture, rows, echoes) = load(direct);
    FIXTURE.set(fixture.clone()).ok().unwrap();
    if !direct {
        tokio::spawn(serve_peer(fixture.clone()));
        await_peer().await;
    }
    let state = Arc::new(frontend(rows));
    verify(Some(&state), &echoes).await;
    let echoes = Arc::new(echoes);
    run_dispatch(state.clone(), echoes.clone(), 1000, concurrency).await;
    std::fs::write(root.join("ready"), "").unwrap();
    while !root.join("go").exists() {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let before = fixture.calls.load(Relaxed);
    run_dispatch(state, echoes, count, concurrency).await;
    let calls = fixture.calls.load(Relaxed) - before;
    std::fs::write(root.join("result"), format!("{calls}\n")).unwrap();
    while !root.join("stop").exists() {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

async fn await_peer() {
    let deadline = Instant::now() + Duration::from_secs(5);
    while tokio::net::TcpStream::connect(("127.0.0.1", PEER_PORT))
        .await
        .is_err()
    {
        assert!(Instant::now() < deadline, "peer failed to bind");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
#[ignore = "hosted public wire oracle"]
async fn frontend_budget_verify_socket() {
    let (_, _, echoes) = load(false);
    let mut cases = verify(None, &echoes).await;
    let bad_poll = tk::PollForDecisionTaskRequest {
        domain: DOMAIN.into(),
        task_list: Some(ty::TaskList {
            name: "fixture".into(),
            ..Default::default()
        }),
        identity: "x".repeat(1001),
        binary_checksum: String::new(),
    };
    let call = Call::new("PollForDecisionTask", "policy".into(), &bad_poll);
    let (error, application_error) = call.via_socket().await;
    assert!(application_error && exception_message(&error) == "Identity length exceeds limit.");
    record_wire(&mut cases, "poll-identity", &error, application_error);
    let poll = Call::new(
        "PollForDecisionTask",
        "stall".into(),
        &tk::PollForDecisionTaskRequest {
            identity: "fixture".into(),
            ..bad_poll
        },
    );
    let addr = format!("127.0.0.1:{PRIMARY_PORT}");
    let headers = poll.headers();
    let short = cadence_service_core::tchannel_json_client::call_thrift(
        &addr,
        "cadence-frontend",
        "WorkflowService::PollForDecisionTask",
        CALLER,
        &headers,
        &poll.request,
        Duration::from_secs(1),
    )
    .await
    .unwrap();
    assert!(short.application_error);
    let error = read_struct(&mut Reader::new(&short.body)).unwrap();
    assert!(exception_message(&error) == "Context timeout is too short.");
    record_wire(&mut cases, "poll-deadline", &error, short.application_error);

    let echo = &echoes[0];
    let decode = |call: &Call| read_struct(&mut Reader::new(&call.request)).unwrap();
    let find = |stage: &str| echo.calls.iter().find(|call| call.stage == stage).unwrap();
    let poll = decode(find("local-first"))
        .opt_struct::<tk::PollForDecisionTaskRequest>(1)
        .unwrap()
        .unwrap();
    for (stage, with_hint) in [("local-empty", false), ("local-hint", true)] {
        let (wire, error) = Call::new("PollForDecisionTask", stage.into(), &poll)
            .via_socket()
            .await;
        assert!(!error);
        let task = wire
            .opt_struct::<tk::PollForDecisionTaskResponse>(0)
            .unwrap()
            .unwrap();
        assert!(task.workflow_execution.is_none());
        assert_eq!(
            task.auto_config_hint
                .map(|hint| hint.poller_wait_time_in_ms),
            with_hint.then_some(37)
        );
        record_wire(&mut cases, stage, &wire, error);
    }

    let mut completion = returned_completion(echo);
    let (wire, error) = Call::new(
        "RespondDecisionTaskCompleted",
        "local-returned".into(),
        &completion,
    )
    .via_socket()
    .await;
    assert!(!error);
    let task = wire
        .opt_struct::<tk::RespondDecisionTaskCompletedResponse>(0)
        .unwrap()
        .unwrap()
        .decision_task
        .unwrap();
    assert_eq!(task.attempt, 2);
    verify_event_list(&task.history.unwrap(), &echo.events[3..9]);
    record_wire(&mut cases, "returned-decision", &wire, error);

    completion.identity = "x".repeat(1001);
    let (wire, error) = Call::new("RespondDecisionTaskCompleted", "policy".into(), &completion)
        .via_socket()
        .await;
    assert!(error && exception_message(&wire) == "Identity length exceeds limit.");
    record_wire(&mut cases, "completion-identity", &wire, error);
    completion.identity = "fixture".into();
    completion.decisions.push(completion.decisions[0].clone());
    let (wire, error) = Call::new("RespondDecisionTaskCompleted", "policy".into(), &completion)
        .via_socket()
        .await;
    assert!(error && exception_message(&wire) == "Decision result count exceeds limit.");
    record_wire(&mut cases, "completion-decision-limit", &wire, error);
    completion.identity = "x".repeat(1001);
    completion.task_token = b"invalid-task-token".to_vec();
    let error = Call::new("RespondDecisionTaskCompleted", "policy".into(), &completion)
        .socket_reply()
        .await
        .unwrap_err();
    let JsonCallError::Transport(error) = error else {
        panic!("expected a TChannel transport error for the malformed token");
    };
    let error = error.to_string();
    assert!(error.contains("TChannel error 5: cadence internal uncategorized error"));
    assert!(error.contains("expected value at line 1 column 1"));
    cases.push(("completion-token-before-identity".into(), true, error));

    let mut history = decode(find("local-history"))
        .opt_struct::<st::GetWorkflowExecutionHistoryRequest>(1)
        .unwrap()
        .unwrap();
    history.maximum_page_size = 1;
    let mut seen = Vec::new();
    for page in 0..echo.events.len() {
        let (wire, error) = Call::new(
            "GetWorkflowExecutionHistory",
            "local-history".into(),
            &history,
        )
        .via_socket()
        .await;
        assert!(!error);
        record_wire(&mut cases, &format!("history-page-{page}"), &wire, error);
        let response = wire
            .opt_struct::<st::GetWorkflowExecutionHistoryResponse>(0)
            .unwrap()
            .unwrap();
        seen.extend(response.history.unwrap().events);
        history.next_page_token = response.next_page_token;
        if history.next_page_token.is_empty() {
            break;
        }
        let token =
            crate::handler_workflow_history::deserialize_history_token(&history.next_page_token)
                .unwrap();
        let run_id = &history.execution.as_ref().unwrap().run_id;
        assert_eq!(&token.run_id, run_id);
        assert_eq!(
            token.branch_token.unwrap(),
            cadence_persistence::history_branch::new_token(run_id, run_id)
        );
        assert!(token.version_history_item.is_some());
    }
    assert!(history.next_page_token.is_empty());
    verify_event_list(&st::History { events: seen }, &echo.events);
    history.next_page_token = b"invalid-page-token".to_vec();
    let (wire, error) = Call::new("GetWorkflowExecutionHistory", "policy".into(), &history)
        .via_socket()
        .await;
    assert!(error && exception_message(&wire) == "Invalid NextPageToken.");
    record_wire(&mut cases, "history-invalid-token", &wire, error);

    let path = std::env::var_os("FRONTEND_BUDGET_WIRE").unwrap();
    std::fs::write(path, serde_json::to_vec_pretty(&cases).unwrap()).unwrap();
}

fn exception_message(reply: &Struct) -> String {
    match &reply.fields[0].1 {
        Value::Struct(error) => error.opt_string(1).unwrap().unwrap(),
        _ => panic!("missing Thrift exception"),
    }
}

#[tokio::test]
#[ignore = "hosted cancellation oracle"]
async fn frontend_budget_cancel_poll() {
    let poll = Call::new(
        "PollForDecisionTask",
        "stall".into(),
        &tk::PollForDecisionTaskRequest {
            domain: DOMAIN.into(),
            task_list: Some(ty::TaskList {
                name: "fixture".into(),
                ..Default::default()
            }),
            identity: "fixture".into(),
            binary_checksum: String::new(),
        },
    );
    let task = tokio::spawn(async move { poll.via_socket().await });
    let root = std::path::PathBuf::from(std::env::var_os("FRONTEND_BUDGET_OUT").unwrap());
    let deadline = Instant::now() + Duration::from_secs(10);
    while !root.join("cancel").exists() {
        assert!(Instant::now() < deadline, "pending poll was not observed");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
}

#[test]
#[ignore = "hosted plan export"]
fn frontend_budget_export_plan() {
    let (_, _, echoes) = load(false);
    let cases: Vec<_> = echoes
        .iter()
        .map(|echo| {
            serde_json::json!({
                "calls": &echo.calls[..echo.calls.len() - 1],
                "headers": echo.calls[0].headers().into_iter().skip(1).collect::<HashMap<_, _>>(),
            })
        })
        .collect();
    std::fs::write(
        std::env::var_os("FRONTEND_BUDGET_PLAN").unwrap(),
        serde_json::to_vec(&cases).unwrap(),
    )
    .unwrap();
}
