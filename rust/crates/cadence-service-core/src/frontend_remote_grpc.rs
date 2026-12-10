//! gRPC transport for the remote Frontend client (Go `rpc.NewCrossDCOutbounds`
//! with `rpcTransport: grpc`, TLS from the cluster's `tls` block).
//!
//! The Rust Frontend forwards JSON-shaped API requests. This module converts
//! them to the Cadence proto API and back. Operations without a request
//! converter fail with a clear error instead of being served locally.
#![allow(clippy::result_large_err)]

use std::time::Duration;

use cadence_api::errors::{
    BadRequestError, CadenceError, DomainNotActiveError, EntityNotExistsError, InternalServiceError,
};
use cadence_api::{service_types as st, tasks as tk, types as t};
use cadence_proto::api as p;
use cadence_proto::convert as cv;
use cv::client as c;
use prost::Message;
use serde_json::Value;
use tonic::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder, ProstCodec};
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::Channel;

use crate::frontend_remote::AUTOFORWARDING_CLUSTER_HEADER;

/// google.rpc.Status carried in `grpc-status-details-bin`.
#[derive(Clone, PartialEq, Message)]
struct RpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
    #[prost(message, repeated, tag = "3")]
    details: Vec<prost_types::Any>,
}

pub use cv::client::{
    cancel_request_out, signal_request_out, start_request_out, terminate_request_out,
};

/// Go `proto.ToError`: typed details first, then the status code.
pub fn error_from_status(status: &tonic::Status) -> CadenceError {
    if let Ok(rpc) = RpcStatus::decode(status.details()) {
        for any in rpc.details {
            if any.type_url.ends_with(".EntityNotExistsError") {
                if let Ok(d) = p::EntityNotExistsError::decode(any.value.as_slice()) {
                    return CadenceError::EntityNotExists(EntityNotExistsError {
                        message: status.message().to_owned(),
                        current_cluster: d.current_cluster,
                        active_cluster: d.active_cluster,
                        active_clusters: d.active_clusters,
                    });
                }
            }
            if any.type_url.ends_with(".DomainNotActiveError") {
                if let Ok(d) = p::DomainNotActiveError::decode(any.value.as_slice()) {
                    return CadenceError::DomainNotActive(DomainNotActiveError {
                        message: status.message().to_owned(),
                        domain_name: d.domain,
                        current_cluster: d.current_cluster,
                        active_cluster: d.active_cluster,
                        active_clusters: d.active_clusters,
                    });
                }
            }
        }
    }
    let message = status.message().to_owned();
    match status.code() {
        tonic::Code::NotFound => CadenceError::EntityNotExists(EntityNotExistsError {
            message,
            ..Default::default()
        }),
        tonic::Code::InvalidArgument => CadenceError::BadRequest(BadRequestError::new(message)),
        _ => CadenceError::Internal(InternalServiceError::new(message)),
    }
}

#[derive(Clone, PartialEq, Message)]
struct StartedDetail {
    #[prost(string, tag = "1")]
    start_request_id: String,
    #[prost(string, tag = "2")]
    run_id: String,
}

#[derive(Clone, PartialEq, Message)]
struct ClientVersionDetail {
    #[prost(string, tag = "1")]
    feature_version: String,
    #[prost(string, tag = "2")]
    client_impl: String,
    #[prost(string, tag = "3")]
    supported_versions: String,
}

#[derive(Clone, PartialEq, Message)]
struct ReasonDetail {
    #[prost(string, tag = "1")]
    reason: String,
}

#[derive(Clone, PartialEq, Message)]
struct OwnerDetail {
    #[prost(string, tag = "1")]
    owner: String,
}

/// Go `proto.ToError` for History/Matching peers: typed detail first (matched
/// by the `Any` type name), then the status code. Falls back to
/// [`error_from_status`] for anything not typed.
pub fn error_from_status_typed(status: &tonic::Status) -> CadenceError {
    use cadence_api::errors as e;
    let message = status.message().to_owned();
    if let Ok(rpc) = RpcStatus::decode(status.details()) {
        for any in rpc.details {
            let name = any.type_url.rsplit(['/', '.']).next().unwrap_or("");
            let v = any.value.as_slice();
            match name {
                "WorkflowExecutionAlreadyStartedError" => {
                    if let Ok(d) = StartedDetail::decode(v) {
                        return CadenceError::WorkflowAlreadyStarted(
                            e::WorkflowExecutionAlreadyStartedError {
                                message,
                                start_request_id: d.start_request_id,
                                run_id: d.run_id,
                            },
                        );
                    }
                }
                "ShardOwnershipLostError" => {
                    let owner = OwnerDetail::decode(v).map(|d| d.owner).unwrap_or_default();
                    return CadenceError::ShardOwnershipLost(e::ShardOwnershipLostError {
                        message,
                        owner,
                    });
                }
                "ServiceBusyError" => {
                    let reason = ReasonDetail::decode(v)
                        .map(|d| d.reason)
                        .unwrap_or_default();
                    return CadenceError::ServiceBusy(e::ServiceBusyError {
                        message,
                        reason: Some(reason),
                    });
                }
                "LimitExceededError" => {
                    return CadenceError::LimitExceeded(e::LimitExceededError::new(message))
                }
                "WorkflowExecutionAlreadyCompletedError" => {
                    return CadenceError::WorkflowAlreadyCompleted(
                        e::WorkflowExecutionAlreadyCompletedError::new(message),
                    )
                }
                "QueryFailedError" => {
                    return CadenceError::QueryFailed(e::QueryFailedError::new(message))
                }
                "CancellationAlreadyRequestedError" => {
                    return CadenceError::CancellationAlreadyRequested(
                        e::CancellationAlreadyRequestedError::new(message),
                    )
                }
                "DomainAlreadyExistsError" => {
                    return CadenceError::DomainAlreadyExists(e::DomainAlreadyExistsError::new(
                        message,
                    ))
                }
                "ClientVersionNotSupportedError" => {
                    let d = ClientVersionDetail::decode(v).unwrap_or_default();
                    return CadenceError::ClientVersionNotSupported(
                        e::ClientVersionNotSupportedError {
                            feature_version: d.feature_version,
                            client_impl: d.client_impl,
                            supported_versions: d.supported_versions,
                        },
                    );
                }
                _ => {}
            }
        }
    }
    match status.code() {
        tonic::Code::PermissionDenied => {
            CadenceError::AccessDenied(e::AccessDeniedError::new(message))
        }
        tonic::Code::ResourceExhausted => CadenceError::ServiceBusy(e::ServiceBusyError {
            message,
            reason: None,
        }),
        _ => error_from_status(status),
    }
}

fn bad(error: serde_json::Error) -> CadenceError {
    CadenceError::BadRequest(BadRequestError::new(error.to_string()))
}

fn decorate<M>(
    message: M,
    service: &str,
    caller: &str,
    forwarding_cluster: &str,
    authorization: Option<&str>,
    extra: &[(String, String)],
    timeout: Duration,
) -> tonic::Request<M> {
    let mut request = tonic::Request::new(message);
    request.set_timeout(timeout);
    for (key, value) in [
        ("rpc-service", service),
        ("rpc-caller", caller),
        ("rpc-encoding", "proto"),
        (AUTOFORWARDING_CLUSTER_HEADER, forwarding_cluster),
    ] {
        if let Ok(value) = tonic::metadata::MetadataValue::try_from(value) {
            request.metadata_mut().insert(key, value);
        }
    }
    // Go `authOutboundMiddleware`: `cadence-authorization` JWT header.
    if let Some(token) = authorization {
        if let Ok(value) = tonic::metadata::MetadataValue::try_from(token) {
            request
                .metadata_mut()
                .insert(crate::outbound_auth::AUTHORIZATION_HEADER, value);
        }
    }
    // Go `HeaderForwardingMiddleware`: forwarded inbound headers (never overwrite).
    for (key, value) in extra {
        if let (Ok(key), Ok(value)) = (
            tonic::metadata::MetadataKey::from_bytes(key.to_ascii_lowercase().as_bytes()),
            tonic::metadata::MetadataValue::try_from(value.as_str()),
        ) {
            if !request.metadata().contains_key(&key) {
                request.metadata_mut().insert(key, value);
            }
        }
    }
    request
}

fn internal(status: tonic::Status) -> CadenceError {
    CadenceError::Internal(InternalServiceError::new(status.message().to_owned()))
}

// Keep one tonic unary state machine for all forwarded operations. The enums
// carry typed messages inline, so the shared codec can use tonic's Prost
// encoder and decoder without boxing messages or staging wire bytes.
macro_rules! forwarded_operations {
    ($(
        $method:ident @ $service:ident: $model:ty => $req:ident, $res:ident;
        $out:path $(, $request_kind:ident)? => $response:tt;
    )+) => {
        #[derive(Clone, Copy)]
        enum Operation {
            $($method),+
        }

        #[allow(clippy::large_enum_variant)]
        enum ForwardRequest {
            $($method(p::$req)),+
        }

        #[allow(clippy::large_enum_variant)]
        enum ForwardResponse {
            $($method(p::$res)),+
        }

        #[cfg(test)]
        const ROUTES: &[(Operation, &str, &str)] = &[
            $((Operation::$method, stringify!($req), stringify!($res))),+
        ];

        impl Operation {
            fn from_name(name: &str) -> Result<Self, CadenceError> {
                match name {
                    $(stringify!($method) => Ok(Self::$method),)+
                    other => Err(CadenceError::Internal(InternalServiceError::new(format!(
                        "operation {other} is not supported over the gRPC remote Frontend transport"
                    )))),
                }
            }

            fn route(self) -> (&'static str, &'static str, PathAndQuery) {
                match self {
                    $(Self::$method => (
                        concat!("uber.cadence.api.v1.", stringify!($service)),
                        stringify!($method),
                        PathAndQuery::from_static(concat!(
                            "/uber.cadence.api.v1.", stringify!($service), "/", stringify!($method)
                        )),
                    ),)+
                }
            }

            fn request(self, request: Value) -> Result<ForwardRequest, CadenceError> {
                match self {
                    $(Self::$method => {
                        let typed: $model = serde_json::from_value(request).map_err(bad)?;
                        let proto = forwarded_operations!(@request $out, typed $(, $request_kind)?);
                        Ok(ForwardRequest::$method(proto))
                    },)+
                }
            }
        }

        impl Codec for Operation {
            type Encode = ForwardRequest;
            type Decode = ForwardResponse;
            type Encoder = ForwardEncoder;
            type Decoder = Self;

            fn encoder(&mut self) -> Self::Encoder {
                ForwardEncoder
            }

            fn decoder(&mut self) -> Self::Decoder {
                *self
            }
        }

        struct ForwardEncoder;

        impl Encoder for ForwardEncoder {
            type Item = ForwardRequest;
            type Error = tonic::Status;

            fn encode(&mut self, item: Self::Item, buf: &mut EncodeBuf<'_>) -> Result<(), Self::Error> {
                match item {
                    $(ForwardRequest::$method(message) =>
                        ProstCodec::<p::$req, ()>::raw_encoder(Default::default()).encode(message, buf),)+
                }
            }
        }

        impl Decoder for Operation {
            type Item = ForwardResponse;
            type Error = tonic::Status;

            fn decode(&mut self, buf: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Self::Error> {
                match self {
                    $(Self::$method => ProstCodec::<(), p::$res>::raw_decoder(Default::default())
                        .decode(buf)
                        .map(|message| message.map(ForwardResponse::$method)),)+
                }
            }
        }

        impl ForwardResponse {
            fn into_json(self) -> Result<Value, CadenceError> {
                match self {
                    $(Self::$method(message) => forwarded_operations!(@response message, $response),)+
                }
            }
        }
    };
    (@request $out:path, $typed:ident) => { $out($typed) };
    (@request $out:path, $typed:ident, fallible) => { $out($typed).map_err(internal)? };
    (@response $message:ident, void) => {{
        let _ = $message;
        Ok(Value::Null)
    }};
    (@response $message:ident, ($convert:expr)) => {{
        let converted = ($convert)($message).map_err(internal)?;
        serde_json::to_value(converted).map_err(bad)
    }};
}

forwarded_operations! {
    StartWorkflowExecution @ WorkflowAPI: t::StartWorkflowExecutionRequest
        => StartWorkflowExecutionRequest, StartWorkflowExecutionResponse;
        start_request_out => (|r: p::StartWorkflowExecutionResponse| Ok::<_, tonic::Status>(
            t::StartWorkflowExecutionResponse { run_id: r.run_id }
        ));
    StartWorkflowExecutionAsync @ WorkflowAPI: t::StartWorkflowExecutionAsyncRequest
        => StartWorkflowExecutionAsyncRequest, StartWorkflowExecutionAsyncResponse;
        c::start_async_request_out => (|_r: p::StartWorkflowExecutionAsyncResponse| Ok::<_, tonic::Status>(
            t::StartWorkflowExecutionAsyncResponse::default()
        ));
    SignalWorkflowExecution @ WorkflowAPI: t::SignalWorkflowExecutionRequest
        => SignalWorkflowExecutionRequest, SignalWorkflowExecutionResponse;
        signal_request_out => void;
    SignalWithStartWorkflowExecution @ WorkflowAPI: st::SignalWithStartWorkflowExecutionRequest
        => SignalWithStartWorkflowExecutionRequest, SignalWithStartWorkflowExecutionResponse;
        c::signal_with_start_request_out => (|r: p::SignalWithStartWorkflowExecutionResponse| Ok::<_, tonic::Status>(
            t::StartWorkflowExecutionResponse { run_id: r.run_id }
        ));
    SignalWithStartWorkflowExecutionAsync @ WorkflowAPI: st::SignalWithStartWorkflowExecutionAsyncRequest
        => SignalWithStartWorkflowExecutionAsyncRequest, SignalWithStartWorkflowExecutionAsyncResponse;
        c::signal_with_start_async_request_out => (|_r: p::SignalWithStartWorkflowExecutionAsyncResponse| Ok::<_, tonic::Status>(
            st::SignalWithStartWorkflowExecutionAsyncResponse::default()
        ));
    TerminateWorkflowExecution @ WorkflowAPI: t::TerminateWorkflowExecutionRequest
        => TerminateWorkflowExecutionRequest, TerminateWorkflowExecutionResponse;
        terminate_request_out => void;
    RequestCancelWorkflowExecution @ WorkflowAPI: st::RequestCancelWorkflowExecutionRequest
        => RequestCancelWorkflowExecutionRequest, RequestCancelWorkflowExecutionResponse;
        cancel_request_out => void;
    ResetWorkflowExecution @ WorkflowAPI: t::ResetWorkflowExecutionRequest
        => ResetWorkflowExecutionRequest, ResetWorkflowExecutionResponse;
        c::reset_request_out => (|r: p::ResetWorkflowExecutionResponse| Ok::<_, tonic::Status>(
            t::ResetWorkflowExecutionResponse { run_id: r.run_id }
        ));
    RestartWorkflowExecution @ WorkflowAPI: t::RestartWorkflowExecutionRequest
        => RestartWorkflowExecutionRequest, RestartWorkflowExecutionResponse;
        c::restart_request_out => (|r: p::RestartWorkflowExecutionResponse| Ok::<_, tonic::Status>(
            t::RestartWorkflowExecutionResponse { run_id: r.run_id }
        ));
    DiagnoseWorkflowExecution @ WorkflowAPI: t::DiagnoseWorkflowExecutionRequest
        => DiagnoseWorkflowExecutionRequest, DiagnoseWorkflowExecutionResponse;
        c::diagnose_request_out => (|r: p::DiagnoseWorkflowExecutionResponse| Ok::<_, tonic::Status>(
            c::diagnose_response_in(r)
        ));
    DescribeWorkflowExecution @ WorkflowAPI: st::DescribeWorkflowExecutionRequest
        => DescribeWorkflowExecutionRequest, DescribeWorkflowExecutionResponse;
        c::describe_request_out => (c::describe_response_in);
    QueryWorkflow @ WorkflowAPI: tk::QueryWorkflowRequest
        => QueryWorkflowRequest, QueryWorkflowResponse;
        c::query_request_out => (c::query_response_in);
    ResetStickyTaskList @ WorkerAPI: st::ResetStickyTaskListRequest
        => ResetStickyTaskListRequest, ResetStickyTaskListResponse;
        c::reset_sticky_request_out => (|_r: p::ResetStickyTaskListResponse| Ok::<_, tonic::Status>(
            st::ResetStickyTaskListResponse::default()
        ));
    RefreshWorkflowTasks @ WorkflowAPI: t::RefreshWorkflowTasksRequest
        => RefreshWorkflowTasksRequest, RefreshWorkflowTasksResponse;
        c::refresh_request_out => void;
    GetWorkflowExecutionHistory @ WorkflowAPI: st::GetWorkflowExecutionHistoryRequest
        => GetWorkflowExecutionHistoryRequest, GetWorkflowExecutionHistoryResponse;
        c::history_request_out => (c::history_response_in);
    ExportWorkflowExecution @ WorkflowAPI: t::ExportWorkflowExecutionRequest
        => ExportWorkflowExecutionRequest, ExportWorkflowExecutionResponse;
        c::export_request_out => (c::export_response_in);
    ListOpenWorkflowExecutions @ VisibilityAPI: st::ListOpenWorkflowExecutionsRequest
        => ListOpenWorkflowExecutionsRequest, ListOpenWorkflowExecutionsResponse;
        c::list_open_request_out => (c::list_open_response_in);
    ListClosedWorkflowExecutions @ VisibilityAPI: st::ListClosedWorkflowExecutionsRequest
        => ListClosedWorkflowExecutionsRequest, ListClosedWorkflowExecutionsResponse;
        c::list_closed_request_out => (c::list_closed_response_in);
    ListWorkflowExecutions @ VisibilityAPI: st::ListWorkflowExecutionsRequest
        => ListWorkflowExecutionsRequest, ListWorkflowExecutionsResponse;
        c::list_request_out => (c::list_response_in);
    ScanWorkflowExecutions @ VisibilityAPI: st::ListWorkflowExecutionsRequest
        => ScanWorkflowExecutionsRequest, ScanWorkflowExecutionsResponse;
        c::scan_request_out => (c::scan_response_in);
    ListArchivedWorkflowExecutions @ VisibilityAPI: st::ListArchivedWorkflowExecutionsRequest
        => ListArchivedWorkflowExecutionsRequest, ListArchivedWorkflowExecutionsResponse;
        c::list_archived_request_out => (c::list_archived_response_in);
    CountWorkflowExecutions @ VisibilityAPI: st::CountWorkflowExecutionsRequest
        => CountWorkflowExecutionsRequest, CountWorkflowExecutionsResponse;
        c::count_request_out => (|r: p::CountWorkflowExecutionsResponse| Ok::<_, tonic::Status>(
            st::CountWorkflowExecutionsResponse { count: r.count }
        ));
    DescribeTaskList @ WorkflowAPI: tk::DescribeTaskListRequest
        => DescribeTaskListRequest, DescribeTaskListResponse;
        cv::describe_task_list_request_out => (cv::describe_task_list_in);
    ListTaskListPartitions @ WorkflowAPI: tk::ListTaskListPartitionsRequest
        => ListTaskListPartitionsRequest, ListTaskListPartitionsResponse;
        c::partitions_request_out => (c::partitions_response_in);
    PollForDecisionTask @ WorkerAPI: tk::PollForDecisionTaskRequest
        => PollForDecisionTaskRequest, PollForDecisionTaskResponse;
        cv::poll_for_decision_task_request_out => (c::poll_decision_response_in);
    PollForActivityTask @ WorkerAPI: tk::PollForActivityTaskRequest
        => PollForActivityTaskRequest, PollForActivityTaskResponse;
        cv::poll_for_activity_task_request_out => (c::poll_activity_response_in);
    RespondDecisionTaskCompleted @ WorkerAPI: tk::RespondDecisionTaskCompletedRequest
        => RespondDecisionTaskCompletedRequest, RespondDecisionTaskCompletedResponse;
        c::respond_decision_completed_request_out, fallible => (c::respond_decision_completed_response_in);
    RespondDecisionTaskFailed @ WorkerAPI: tk::RespondDecisionTaskFailedRequest
        => RespondDecisionTaskFailedRequest, RespondDecisionTaskFailedResponse;
        c::respond_decision_failed_request_out => void;
    RespondActivityTaskCompleted @ WorkerAPI: tk::RespondActivityTaskCompletedRequest
        => RespondActivityTaskCompletedRequest, RespondActivityTaskCompletedResponse;
        c::respond_activity_completed_request_out => void;
    RespondActivityTaskCompletedByID @ WorkerAPI: tk::RespondActivityTaskCompletedByIDRequest
        => RespondActivityTaskCompletedByIdRequest, RespondActivityTaskCompletedByIdResponse;
        c::respond_activity_completed_by_id_request_out => void;
    RespondActivityTaskFailed @ WorkerAPI: tk::RespondActivityTaskFailedRequest
        => RespondActivityTaskFailedRequest, RespondActivityTaskFailedResponse;
        c::respond_activity_failed_request_out => void;
    RespondActivityTaskFailedByID @ WorkerAPI: tk::RespondActivityTaskFailedByIDRequest
        => RespondActivityTaskFailedByIdRequest, RespondActivityTaskFailedByIdResponse;
        c::respond_activity_failed_by_id_request_out => void;
    RespondActivityTaskCanceled @ WorkerAPI: tk::RespondActivityTaskCanceledRequest
        => RespondActivityTaskCanceledRequest, RespondActivityTaskCanceledResponse;
        c::respond_activity_canceled_request_out => void;
    RespondActivityTaskCanceledByID @ WorkerAPI: tk::RespondActivityTaskCanceledByIDRequest
        => RespondActivityTaskCanceledByIdRequest, RespondActivityTaskCanceledByIdResponse;
        c::respond_activity_canceled_by_id_request_out => void;
    RespondQueryTaskCompleted @ WorkerAPI: tk::RespondQueryTaskCompletedRequest
        => RespondQueryTaskCompletedRequest, RespondQueryTaskCompletedResponse;
        cv::query_completed_out => void;
    RecordActivityTaskHeartbeat @ WorkerAPI: tk::RecordActivityTaskHeartbeatRequest
        => RecordActivityTaskHeartbeatRequest, RecordActivityTaskHeartbeatResponse;
        c::heartbeat_request_out => (|r: p::RecordActivityTaskHeartbeatResponse| Ok::<_, tonic::Status>(
            tk::RecordActivityTaskHeartbeatResponse {
                cancel_requested: r.cancel_requested
            }
        ));
    RecordActivityTaskHeartbeatByID @ WorkerAPI: tk::RecordActivityTaskHeartbeatByIDRequest
        => RecordActivityTaskHeartbeatByIdRequest, RecordActivityTaskHeartbeatByIdResponse;
        c::heartbeat_by_id_request_out => (|r: p::RecordActivityTaskHeartbeatByIdResponse| Ok::<_, tonic::Status>(
            tk::RecordActivityTaskHeartbeatResponse {
                cancel_requested: r.cancel_requested
            }
        ));
    CreateSchedule @ ScheduleAPI: cadence_api::schedule::CreateScheduleRequest
        => CreateScheduleRequest, CreateScheduleResponse;
        c::create_schedule_request_out => (c::create_schedule_response_in);
    DescribeSchedule @ ScheduleAPI: cadence_api::schedule::DescribeScheduleRequest
        => DescribeScheduleRequest, DescribeScheduleResponse;
        c::describe_schedule_request_out => (c::describe_schedule_response_in);
    ListSchedules @ ScheduleAPI: cadence_api::schedule::ListSchedulesRequest
        => ListSchedulesRequest, ListSchedulesResponse;
        c::list_schedules_request_out => (c::list_schedules_response_in);
    DeleteSchedule @ ScheduleAPI: cadence_api::schedule::DeleteScheduleRequest
        => DeleteScheduleRequest, DeleteScheduleResponse;
        c::delete_schedule_request_out => void;
    PauseSchedule @ ScheduleAPI: cadence_api::schedule::PauseScheduleRequest
        => PauseScheduleRequest, PauseScheduleResponse;
        c::pause_schedule_request_out => void;
    UnpauseSchedule @ ScheduleAPI: cadence_api::schedule::UnpauseScheduleRequest
        => UnpauseScheduleRequest, UnpauseScheduleResponse;
        c::unpause_schedule_request_out => void;
    BackfillSchedule @ ScheduleAPI: cadence_api::schedule::BackfillScheduleRequest
        => BackfillScheduleRequest, BackfillScheduleResponse;
        c::backfill_schedule_request_out => void;
    UpdateSchedule @ ScheduleAPI: cadence_api::schedule::UpdateScheduleRequest
        => UpdateScheduleRequest, UpdateScheduleResponse;
        c::update_schedule_request_out => void;
}

/// Forward one call over gRPC and return the JSON response.
#[allow(clippy::too_many_arguments)]
pub async fn call(
    channel: Channel,
    service: &str,
    caller: &str,
    forwarding_cluster: &str,
    authorization: Option<&str>,
    extra: &[(String, String)],
    operation: &str,
    request: Value,
    timeout: Duration,
) -> Result<Value, CadenceError> {
    let operation = Operation::from_name(operation)?;
    let mut request = decorate(
        operation.request(request)?,
        service,
        caller,
        forwarding_cluster,
        authorization,
        extra,
        timeout,
    );

    // Match the generated tonic clients' readiness error and request extensions.
    let mut client = tonic::client::Grpc::new(channel);
    client.ready().await.map_err(|error| {
        error_from_status(&tonic::Status::unknown(format!(
            "Service was not ready: {error}"
        )))
    })?;
    let (service, method, path) = operation.route();
    request
        .extensions_mut()
        .insert(tonic::GrpcMethod::new(service, method));
    client
        .unary(request, path, operation)
        .await
        .map_err(|status| error_from_status(&status))?
        .into_inner()
        .into_json()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn forwarded_routes_match_the_proto_descriptor() {
        let descriptors =
            prost_types::FileDescriptorSet::decode(cadence_proto::FILE_DESCRIPTOR_SET).unwrap();
        for &(operation, request, response) in ROUTES {
            let (service, method, path) = operation.route();
            let (package, service_name) = service.rsplit_once('.').unwrap();
            assert_eq!(path.as_str(), format!("/{service}/{method}"));
            let descriptor = descriptors
                .file
                .iter()
                .filter(|file| file.package() == package)
                .flat_map(|file| &file.service)
                .find(|candidate| candidate.name() == service_name)
                .unwrap()
                .method
                .iter()
                .find(|candidate| candidate.name() == method)
                .unwrap();
            assert_eq!(
                descriptor.input_type(),
                format!(".{package}.{}", request.replace("ById", "ByID"))
            );
            assert_eq!(
                descriptor.output_type(),
                format!(".{package}.{}", response.replace("ById", "ByID"))
            );
        }
    }

    fn typed_status(code: tonic::Code, name: &str, value: Vec<u8>) -> tonic::Status {
        let rpc = RpcStatus {
            code: code as i32,
            message: "m".into(),
            details: vec![prost_types::Any {
                type_url: format!("type.googleapis.com/uber.cadence.api.v1.{name}"),
                value,
            }],
        };
        tonic::Status::with_details(code, "m", rpc.encode_to_vec().into())
    }

    #[test]
    fn typed_decoder_maps_details_like_go_to_error() {
        let st = typed_status(
            tonic::Code::AlreadyExists,
            "WorkflowExecutionAlreadyStartedError",
            StartedDetail {
                start_request_id: "s".into(),
                run_id: "r".into(),
            }
            .encode_to_vec(),
        );
        match error_from_status_typed(&st) {
            CadenceError::WorkflowAlreadyStarted(e) => {
                assert_eq!((e.start_request_id.as_str(), e.run_id.as_str()), ("s", "r"));
            }
            other => panic!("{other:?}"),
        }
        let st = typed_status(
            tonic::Code::Aborted,
            "ShardOwnershipLostError",
            OwnerDetail { owner: "o".into() }.encode_to_vec(),
        );
        assert!(matches!(
            error_from_status_typed(&st),
            CadenceError::ShardOwnershipLost(e) if e.owner == "o"
        ));
        let st = typed_status(
            tonic::Code::ResourceExhausted,
            "ServiceBusyError",
            ReasonDetail { reason: "r".into() }.encode_to_vec(),
        );
        assert!(matches!(
            error_from_status_typed(&st),
            CadenceError::ServiceBusy(_)
        ));
        let st = typed_status(
            tonic::Code::NotFound,
            "WorkflowExecutionAlreadyCompletedError",
            vec![],
        );
        assert!(matches!(
            error_from_status_typed(&st),
            CadenceError::WorkflowAlreadyCompleted(_)
        ));
        assert!(matches!(
            error_from_status_typed(&tonic::Status::new(tonic::Code::PermissionDenied, "x")),
            CadenceError::AccessDenied(_)
        ));
        assert!(matches!(
            error_from_status_typed(&tonic::Status::new(tonic::Code::NotFound, "x")),
            CadenceError::EntityNotExists(_)
        ));
    }

    #[test]
    fn signal_request_maps_to_proto() {
        let out = signal_request_out(t::SignalWorkflowExecutionRequest {
            domain: "d".into(),
            workflow_execution: Some(t::WorkflowExecution {
                workflow_id: "w".into(),
                run_id: "r".into(),
            }),
            signal_name: "s".into(),
            input: b"in".to_vec(),
            identity: "i".into(),
            request_id: "q".into(),
            control: b"c".to_vec(),
        });
        assert_eq!(out.signal_name, "s");
        assert_eq!(out.signal_input.unwrap().data, b"in");
        assert_eq!(out.workflow_execution.unwrap().run_id, "r");
        assert_eq!(out.control, b"c");
    }

    #[test]
    fn start_request_maps_durations_and_enums() {
        let out = start_request_out(t::StartWorkflowExecutionRequest {
            domain: "d".into(),
            workflow_id: "w".into(),
            workflow_type: Some(t::WorkflowType { name: "T".into() }),
            execution_start_to_close_timeout_seconds: Some(60),
            workflow_id_reuse_policy: Some(
                cadence_api::enums::WorkflowIDReusePolicy::AllowDuplicate,
            ),
            ..Default::default()
        });
        assert_eq!(out.execution_start_to_close_timeout.unwrap().seconds, 60);
        assert_eq!(out.workflow_id_reuse_policy, 2);
        assert_eq!(out.workflow_type.unwrap().name, "T");
        assert!(out.task_start_to_close_timeout.is_none());
    }

    #[test]
    fn domain_not_active_detail_is_decoded() {
        let detail = p::DomainNotActiveError {
            domain: "d".into(),
            current_cluster: "a".into(),
            active_cluster: "b".into(),
            active_clusters: vec![],
        };
        let rpc = RpcStatus {
            code: tonic::Code::FailedPrecondition as i32,
            message: "m".into(),
            details: vec![prost_types::Any {
                type_url: "type.googleapis.com/uber.cadence.api.v1.DomainNotActiveError".into(),
                value: detail.encode_to_vec(),
            }],
        };
        let status = tonic::Status::with_details(
            tonic::Code::FailedPrecondition,
            "m",
            rpc.encode_to_vec().into(),
        );
        match error_from_status(&status) {
            CadenceError::DomainNotActive(e) => {
                assert_eq!(
                    (e.active_cluster.as_str(), e.domain_name.as_str()),
                    ("b", "d")
                )
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn entity_not_exists_preserves_cluster_context() {
        let detail = p::EntityNotExistsError {
            current_cluster: "local".into(),
            active_cluster: "remote".into(),
            active_clusters: vec!["remote".into()],
        };
        let rpc = RpcStatus {
            code: tonic::Code::NotFound as i32,
            message: "workflow missing".into(),
            details: vec![prost_types::Any {
                type_url: "type.googleapis.com/uber.cadence.api.v1.EntityNotExistsError".into(),
                value: detail.encode_to_vec(),
            }],
        };
        let status = tonic::Status::with_details(
            tonic::Code::NotFound,
            "workflow missing",
            rpc.encode_to_vec().into(),
        );
        let CadenceError::EntityNotExists(error) = error_from_status_typed(&status) else {
            panic!("expected entity not found");
        };
        assert_eq!(error.message, "workflow missing");
        assert_eq!(error.current_cluster, "local");
        assert_eq!(error.active_cluster, "remote");
        assert_eq!(error.active_clusters, ["remote"]);
    }

    #[test]
    fn status_codes_map_to_cadence_errors() {
        assert!(matches!(
            error_from_status(&tonic::Status::not_found("x")),
            CadenceError::EntityNotExists(_)
        ));
        assert!(matches!(
            error_from_status(&tonic::Status::invalid_argument("x")),
            CadenceError::BadRequest(_)
        ));
        assert!(matches!(
            error_from_status(&tonic::Status::unavailable("x")),
            CadenceError::Internal(_)
        ));
    }
}

#[cfg(test)]
mod authorization_tests {
    use super::*;

    #[test]
    fn decorate_adds_authorization_header_only_when_present() {
        let with = decorate(
            (),
            "svc",
            "caller",
            "a",
            Some("tok"),
            &[],
            Duration::from_secs(1),
        );
        assert_eq!(with.metadata().get("cadence-authorization").unwrap(), "tok");
        assert_eq!(with.metadata().get("rpc-service").unwrap(), "svc");
        let without = decorate((), "svc", "caller", "a", None, &[], Duration::from_secs(1));
        assert!(without.metadata().get("cadence-authorization").is_none());
    }

    #[test]
    fn decorate_adds_forwarded_headers_without_overwriting() {
        let extra = vec![
            ("X-Trace".to_owned(), "t1".to_owned()),
            ("rpc-caller".to_owned(), "evil".to_owned()),
        ];
        let r = decorate(
            (),
            "svc",
            "caller",
            "a",
            None,
            &extra,
            Duration::from_secs(1),
        );
        assert_eq!(r.metadata().get("x-trace").unwrap(), "t1");
        assert_eq!(r.metadata().get("rpc-caller").unwrap(), "caller");
    }
}
