//! YARPC HTTP transport for Thrift-encoded Cadence calls.
//!
//! Speaks the same protocol as Go's YARPC stack (`Rpc-Service`,
//! `Rpc-Procedure` (`WorkflowService::Method`), `Rpc-Encoding: thrift`,
//! strict Thrift binary envelopes). Declared Thrift exceptions are returned
//! in the REPLY body with `Rpc-Status: error` plus
//! `Rpc-Application-Error-Name/Details`, mirroring the generated Go
//! handlers; transport failures use HTTP 400/404/501.
//!
//! Long-poll RPCs (task polling, queries) block up to the client's
//! `Context-TTL-MS` deadline, like Go matching.

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use cadence_api::errors::{BadRequestError, EntityNotExistsError};
use cadence_api::service_types::{DeleteDomainRequest, DescribeDomainRequest};
use cadence_thrift::protocol::{Reader, Writer};
use cadence_thrift::service::find_method;
use cadence_thrift::value::{read_struct, write_struct, FromThrift, Struct, ToThrift, Value};

use crate::handlers::AppState;

const SERVICE: &str = "cadence-frontend";

fn header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|v| v.to_str().ok())
}

pub fn ttl_deadline(headers: &HeaderMap, default: Duration) -> Instant {
    let millis: u64 = header(headers, "Context-TTL-MS")
        .and_then(|v| v.parse().ok())
        .unwrap_or(default.as_millis() as u64)
        .clamp(100, 300_000);
    Instant::now() + Duration::from_millis(millis)
}

pub fn ok_reply(service_echo: &str, result: Struct, app_error: Option<(&str, String)>) -> Response {
    let mut w = Writer::new();
    write_struct(&mut w, &result);
    let mut resp = w.into_bytes().into_response();
    let headers = resp.headers_mut();
    headers.insert(
        "Rpc-Status",
        (if app_error.is_some() {
            "error"
        } else {
            "success"
        })
        .parse()
        .unwrap(),
    );
    headers.insert(
        "Rpc-Service",
        service_echo
            .parse()
            .unwrap_or_else(|_| "cadence-frontend".parse().unwrap()),
    );
    if let Some((name, details)) = app_error {
        headers.insert(
            "Rpc-Application-Error-Name",
            name.parse().unwrap_or_else(|_| "Unknown".parse().unwrap()),
        );
        let mut details = details;
        if details.len() > 256 {
            details.truncate(256);
        }
        if let Ok(v) = details.parse() {
            headers.insert("Rpc-Application-Error-Details", v);
        }
    }
    resp
}

pub fn transport_error(status: StatusCode, message: String) -> Response {
    let mut resp = (status, message).into_response();
    resp.headers_mut()
        .insert("Rpc-Status", "error".parse().unwrap());
    resp
}

/// A typed application error: Thrift exception name + encoded value.
struct AppError {
    exc_name: &'static str,
    value: Struct,
    message: String,
}

impl AppError {
    fn bad_request(message: String) -> Self {
        let e = BadRequestError {
            message: message.clone(),
        };
        Self {
            exc_name: "BadRequestError",
            value: e.to_thrift(),
            message,
        }
    }

    fn busy(message: String) -> Self {
        let error = cadence_api::errors::ServiceBusyError::new(message.clone());
        Self {
            exc_name: "ServiceBusyError",
            value: error.to_thrift(),
            message,
        }
    }

    fn entity_not_exists(message: String) -> Self {
        let e = EntityNotExistsError::new(message.clone());
        Self {
            exc_name: "EntityNotExistsError",
            value: e.to_thrift(),
            message,
        }
    }

    /// An error Go's Thrift mapper leaves untyped: surfaces as a transport
    /// error with the message instead of a declared exception.
    fn untyped(message: String) -> Self {
        Self {
            exc_name: "",
            value: Struct::default(),
            message,
        }
    }

    fn internal(message: String) -> Self {
        let error = cadence_api::errors::InternalServiceError::new(message.clone());
        Self {
            exc_name: "InternalServiceError",
            value: error.to_thrift(),
            message,
        }
    }

    fn workflow_already_completed(message: String) -> Self {
        let error =
            cadence_api::errors::WorkflowExecutionAlreadyCompletedError::new(message.clone());
        Self {
            exc_name: "WorkflowExecutionAlreadyCompletedError",
            value: error.to_thrift(),
            message,
        }
    }
}

type HandlerResult = Result<Struct, AppError>;

/// Decode the args struct (field 1) into a typed request.
fn decode_args<T: FromThrift>(body: &Struct) -> Result<T, String> {
    match body.get(1) {
        Some(Value::Struct(s)) => T::from_thrift(s).map_err(|e| e.to_string()),
        _ => Err("missing args field 1".to_string()),
    }
}

fn wrap_success<T: ToThrift>(v: &T) -> Struct {
    Struct {
        fields: vec![(0, Value::Struct(v.to_thrift()))],
    }
}

fn require_domain_thrift(
    state: &AppState,
    domain: &str,
) -> Result<cadence_persistence::InMemoryExecutionStore, AppError> {
    if domain.is_empty() {
        return Err(AppError::bad_request(
            "Domain not set on request.".to_string(),
        ));
    }
    state
        .execution_store(domain)
        .map_err(|e| AppError::entity_not_exists(e.message))
}

fn require_task_domain_thrift(state: &AppState, bytes: &[u8]) -> Result<(), AppError> {
    let token = cadence_api::tasktoken::JsonTaskTokenSerializer::deserialize(bytes)
        .map_err(|_| AppError::bad_request("Invalid TaskToken.".to_string()))?;
    if uuid::Uuid::parse_str(&token.domain_id).is_err() {
        return Err(AppError::bad_request(
            "Invalid TaskToken domain UUID.".to_string(),
        ));
    }
    state
        .domain_manager
        .describe(&DescribeDomainRequest {
            name: None,
            uuid: Some(token.domain_id),
        })
        .map(|_| ())
        .map_err(|e| AppError::entity_not_exists(e.message))
}

fn guard_app_error(error: crate::workflow_api::DomainGuardError) -> AppError {
    match error {
        crate::workflow_api::DomainGuardError::BadRequest(message) => {
            AppError::bad_request(message)
        }
        crate::workflow_api::DomainGuardError::Internal(message) => AppError::internal(message),
    }
}

/// Go `WorkflowHandler` pre-checks (request validator, graceful-failover
/// check) for the domain APIs served from this module.
async fn domain_guard<T: serde::Serialize>(
    state: &AppState,
    operation: &str,
    request: &T,
    graceful_domain: Option<&str>,
) -> Result<(), AppError> {
    let value =
        serde_json::to_value(request).map_err(|error| AppError::internal(error.to_string()))?;
    crate::workflow_api::run_domain_guard(
        state.workflow_api.as_ref(),
        operation,
        &value,
        graceful_domain,
    )
    .await
    .map_err(guard_app_error)
}

async fn handle_delete_domain(
    state: &AppState,
    body: &Struct,
    ctx: &crate::workflow_api::CallerContext,
) -> HandlerResult {
    let req: DeleteDomainRequest = decode_args(body).map_err(AppError::bad_request)?;
    domain_guard(state, "DeleteDomain", &req, None).await?;
    if req.name.is_empty() {
        return Err(AppError::bad_request(
            "Domain not set on request.".to_string(),
        ));
    }
    // Go: DescribeDomain, then require the Deprecated status before deleting.
    let current = state
        .domain_manager
        .describe_domain(&DescribeDomainRequest {
            name: Some(req.name.clone()),
            uuid: None,
        })
        .map_err(|error| match error {
            cadence_persistence::FrontendDomainError::NotFound(error) => {
                AppError::entity_not_exists(error.message)
            }
            other => AppError::internal(other.to_string()),
        })?;
    if current.domain_info.as_ref().and_then(|info| info.status)
        != Some(cadence_api::enums::DomainStatus::Deprecated)
    {
        return Err(AppError::bad_request(
            "Domain is not in a deprecated state.".to_string(),
        ));
    }
    // Go: ListWorkflowExecutions(domain) must return no executions.
    let list_request = cadence_api::service_types::ListWorkflowExecutionsRequest {
        domain: req.name.clone(),
        ..Default::default()
    };
    let has_executions = if let Some(api) = &state.workflow_api {
        let value =
            serde_json::to_value(&list_request).map_err(|e| AppError::internal(e.to_string()))?;
        let out = api
            .call_inner("ListWorkflowExecutions", value, ctx.clone())
            .await
            .map_err(schedule_api_error)?;
        let response: cadence_api::service_types::ListWorkflowExecutionsResponse =
            serde_json::from_value(out).map_err(|e| AppError::internal(e.to_string()))?;
        !response.executions.is_empty()
    } else {
        !require_domain_thrift(state, &req.name)?
            .visibility_page(&list_request)
            .map_err(|e| AppError::bad_request(e.message))?
            .executions
            .is_empty()
    };
    if has_executions {
        return Err(AppError::bad_request(
            "Domain still have workflow execution history.".to_string(),
        ));
    }
    state
        .domain_manager
        .delete(&req.name, &state.cluster_metadata)
        .map_err(|error| match error {
            cadence_persistence::FrontendDomainError::NotFound(error) => {
                AppError::entity_not_exists(error.message)
            }
            cadence_persistence::FrontendDomainError::Invalid(message) => {
                AppError::bad_request(message)
            }
            other => AppError::internal(other.to_string()),
        })?;
    state.executions.unregister_domain(&req.name);
    Ok(Struct { fields: Vec::new() })
}

// ---------------------------------------------------------------------------
// Per-method handlers
// ---------------------------------------------------------------------------

async fn handle_start(state: &AppState, body: &Struct) -> HandlerResult {
    use cadence_api::types::StartWorkflowExecutionRequest;
    use cadence_api::validation::{self, Limits};
    let req: StartWorkflowExecutionRequest =
        decode_args(body).map_err(|e| AppError::bad_request(format!("invalid args: {e}")))?;
    let executions = require_domain_thrift(state, &req.domain)?;
    validation::validate_start_workflow_execution_request(Some(&req), &Limits::cadence_default())
        .map_err(|e| AppError::bad_request(e.message))?;
    match executions.start(&req) {
        Ok(resp) => Ok(wrap_success(&resp)),
        Err(cadence_persistence::StartError::AlreadyStarted(e)) => Err(AppError {
            exc_name: "WorkflowExecutionAlreadyStartedError",
            value: e.to_thrift(),
            message: e.message.clone(),
        }),
        Err(cadence_persistence::StartError::InvalidArgument(message)) => {
            Err(AppError::bad_request(message))
        }
    }
}

async fn handle_register(state: &AppState, body: &Struct) -> HandlerResult {
    use cadence_api::enums::{ArchivalStatus, DomainStatus};
    use cadence_api::types::RegisterDomainRequest;
    let req: RegisterDomainRequest =
        decode_args(body).map_err(|e| AppError::bad_request(format!("invalid args: {e}")))?;
    domain_guard(state, "RegisterDomain", &req, None).await?;
    if req.name.is_empty() {
        return Err(AppError::bad_request(
            "Domain not set on request.".to_string(),
        ));
    }
    // Match common/domain.handlerImpl.RegisterDomain ordering: a global
    // registration is rejected on a secondary before existence/name checks,
    // and an existing name wins over malformed-name validation.
    if req.is_global_domain && !state.cluster_metadata.is_primary_cluster() {
        return Err(AppError::bad_request(
            "Cluster is not primary cluster, cannot do domain registration or domain update."
                .to_string(),
        ));
    }
    if state
        .domain_manager
        .exists_for_register(&req.name)
        .map_err(|error| AppError::internal(error.to_string()))?
    {
        return Err(AppError {
            exc_name: "DomainAlreadyExistsError",
            value: cadence_api::errors::DomainAlreadyExistsError {
                message: "Domain already exists.".to_string(),
            }
            .to_thrift(),
            message: "Domain already exists.".to_string(),
        });
    }
    if !req
        .name
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    {
        return Err(AppError::bad_request(
            "Domain name can only include alphanumeric and dash characters.".to_string(),
        ));
    }
    if req.name.len() > state.limits.ids.domain_max {
        return Err(AppError::bad_request(
            "Domain length exceeds limit.".to_string(),
        ));
    }
    let mut req = req;
    if let Some(policy) = cadence_common::archival_state::domain_archival_policy() {
        use cadence_common::archival_state::ArchivalKind;
        let flag = |on: bool| {
            Some(if on {
                ArchivalStatus::Enabled
            } else {
                ArchivalStatus::Disabled
            })
        };
        let h = policy
            .register(
                ArchivalKind::History,
                req.history_archival_status
                    .map(|s| s == ArchivalStatus::Enabled),
                &req.history_archival_uri,
            )
            .map_err(|e| AppError::bad_request(e.message().to_owned()))?;
        let v = policy
            .register(
                ArchivalKind::Visibility,
                req.visibility_archival_status
                    .map(|s| s == ArchivalStatus::Enabled),
                &req.visibility_archival_uri,
            )
            .map_err(|e| AppError::bad_request(e.message().to_owned()))?;
        req.history_archival_status = flag(h.enabled);
        req.history_archival_uri = h.uri;
        req.visibility_archival_status = flag(v.enabled);
        req.visibility_archival_uri = v.uri;
    }
    if (req.history_archival_status == Some(ArchivalStatus::Enabled)
        && req.history_archival_uri.is_empty())
        || (req.visibility_archival_status == Some(ArchivalStatus::Enabled)
            && req.visibility_archival_uri.is_empty())
    {
        return Err(AppError::bad_request(
            "Invalid to enable archival without specifying a uri.".to_string(),
        ));
    }
    let info = cadence_api::types::DomainInfo {
        name: req.name.clone(),
        status: Some(DomainStatus::Registered),
        description: req.description.clone(),
        owner_email: req.owner_email.clone(),
        data: req.data.clone(),
        uuid: uuid::Uuid::now_v7().to_string(),
    };
    let configuration = cadence_api::types::DomainConfiguration {
        workflow_execution_retention_period_in_days: req
            .workflow_execution_retention_period_in_days,
        emit_metric: req.emit_metric.unwrap_or(true),
        history_archival_status: req.history_archival_status,
        history_archival_uri: req.history_archival_uri.clone(),
        visibility_archival_status: req.visibility_archival_status,
        visibility_archival_uri: req.visibility_archival_uri.clone(),
        ..Default::default()
    };
    // Go order: prepare active-active attributes, then retention, then
    // replication-config validation.
    let replication = crate::handlers::prepare_domain_replication(state, &req)
        .map_err(|e| AppError::bad_request(e.message))?;
    if req.workflow_execution_retention_period_in_days
        < state.domain_policy(&req.name).min_retention_days
    {
        return Err(AppError::bad_request(
            "A valid retention period is not set on request.".to_string(),
        ));
    }
    crate::handlers::validate_domain_registration_replication(
        state,
        req.is_global_domain,
        &replication,
    )
    .map_err(|e| AppError::bad_request(e.message))?;
    let failover_version = if req.is_global_domain {
        state
            .cluster_metadata
            .next_failover_version(&replication.active_cluster_name, 0, false)
            .map_err(AppError::bad_request)?
    } else {
        cadence_persistence::version_history::EMPTY_VERSION
    };
    match state.domain_manager.create_with_version(
        info,
        configuration,
        replication,
        req.is_global_domain,
        failover_version,
    ) {
        Ok(_) => {
            state.executions.register_domain(
                &req.name,
                &state
                    .domain_manager
                    .domain_id(&req.name)
                    .expect("registered domain"),
            );
            // void method: empty success struct.
            Ok(Struct { fields: vec![] })
        }
        Err(cadence_persistence::FrontendDomainError::AlreadyExists(e)) => Err(AppError {
            exc_name: "DomainAlreadyExistsError",
            value: cadence_api::errors::DomainAlreadyExistsError {
                message: e.message.clone(),
            }
            .to_thrift(),
            message: e.message,
        }),
        Err(cadence_persistence::FrontendDomainError::Persistence(message)) => {
            Err(AppError::internal(message))
        }
        Err(error) => Err(AppError::bad_request(error.to_string())),
    }
}

async fn handle_describe_domain(state: &AppState, body: &Struct) -> HandlerResult {
    use cadence_api::service_types::DescribeDomainRequest;
    let req: DescribeDomainRequest =
        decode_args(body).map_err(|e| AppError::bad_request(format!("invalid args: {e}")))?;
    if req.name.is_none() && req.uuid.is_none() {
        return Err(AppError::bad_request(
            "Domain not set on request.".to_string(),
        ));
    }
    match state.domain_manager.describe_domain(&req) {
        Ok(resp) => Ok(wrap_success(&resp)),
        Err(cadence_persistence::FrontendDomainError::NotFound(error)) => {
            Err(AppError::entity_not_exists(error.message))
        }
        Err(cadence_persistence::FrontendDomainError::Invalid(message)) => {
            Err(AppError::bad_request(message))
        }
        Err(error) => Err(AppError::internal(error.to_string())),
    }
}

async fn handle_list_domains(state: &AppState, body: &Struct) -> HandlerResult {
    let request: cadence_api::service_types::ListDomainsRequest =
        decode_args(body).map_err(|e| AppError::bad_request(e.to_string()))?;
    let response = state
        .domain_manager
        .list_page(&request)
        .map_err(|error| match error {
            cadence_persistence::FrontendDomainError::Invalid(message) => {
                AppError::bad_request(message)
            }
            other => AppError::internal(other.to_string()),
        })?;
    Ok(wrap_success(&response))
}

async fn handle_visibility_list(state: &AppState, body: &Struct) -> HandlerResult {
    let request: cadence_api::service_types::ListWorkflowExecutionsRequest =
        decode_args(body).map_err(|e| AppError::bad_request(e.to_string()))?;
    let executions = require_domain_thrift(state, &request.domain)?;
    let response = executions
        .visibility_page(&request)
        .map_err(|e| AppError::bad_request(e.message))?;
    Ok(wrap_success(&response))
}
async fn handle_visibility_count(state: &AppState, body: &Struct) -> HandlerResult {
    let request: cadence_api::service_types::CountWorkflowExecutionsRequest =
        decode_args(body).map_err(|e| AppError::bad_request(e.to_string()))?;
    let executions = require_domain_thrift(state, &request.domain)?;
    let rows = executions
        .query_visible(&request.domain, &request.query)
        .map_err(|e| AppError::bad_request(e.message))?;
    Ok(wrap_success(
        &cadence_api::service_types::CountWorkflowExecutionsResponse {
            count: rows.len() as i64,
        },
    ))
}
async fn handle_visibility_archived(_state: &AppState, body: &Struct) -> HandlerResult {
    use cadence_api::validation;
    let r: cadence_api::service_types::ListArchivedWorkflowExecutionsRequest =
        decode_args(body).map_err(|e| AppError::bad_request(e.to_string()))?;
    validation::validate_list_archived_request(Some(&r))
        .map_err(|e| AppError::bad_request(e.message))?;
    // Mirror Go's gating order: cluster archival is checked before the domain
    // lookup. Visibility archival has no backend in this port yet, so the
    // cluster is never configured and the exact Go error is returned.
    Err(AppError::bad_request(
        "Cluster is not configured for visibility archival".to_string(),
    ))
}

async fn handle_visibility_open(state: &AppState, body: &Struct) -> HandlerResult {
    let r: cadence_api::service_types::ListOpenWorkflowExecutionsRequest =
        decode_args(body).map_err(|e| AppError::bad_request(e.to_string()))?;
    let executions = require_domain_thrift(state, &r.domain)?;
    if r.execution_filter.is_some() && r.type_filter.is_some() {
        return Err(AppError::bad_request(
            "Only one of ExecutionFilter or TypeFilter is allowed".into(),
        ));
    }
    let mut rows = executions.list_filtered(
        &r.domain,
        true,
        r.execution_filter.as_ref().map(|f| f.workflow_id.as_str()),
        r.type_filter.as_ref().map(|f| f.name.as_str()),
        None,
    );
    cadence_persistence::visibility::filter_start_time(&mut rows, r.start_time_filter.as_ref())
        .map_err(|e| AppError::bad_request(e.message))?;
    cadence_persistence::visibility::apply(&mut rows, "")
        .map_err(|e| AppError::bad_request(e.message))?;
    let v = cadence_persistence::visibility::page(rows, r.maximum_page_size, &r.next_page_token)
        .map_err(|e| AppError::bad_request(e.message))?;
    Ok(wrap_success(
        &cadence_api::service_types::ListOpenWorkflowExecutionsResponse {
            executions: v.executions,
            next_page_token: v.next_page_token,
        },
    ))
}
async fn handle_visibility_closed(state: &AppState, body: &Struct) -> HandlerResult {
    let r: cadence_api::service_types::ListClosedWorkflowExecutionsRequest =
        decode_args(body).map_err(|e| AppError::bad_request(e.to_string()))?;
    let executions = require_domain_thrift(state, &r.domain)?;
    if u8::from(r.execution_filter.is_some())
        + u8::from(r.type_filter.is_some())
        + u8::from(r.status_filter.is_some())
        > 1
    {
        return Err(AppError::bad_request(
            "Only one of ExecutionFilter, TypeFilter or StatusFilter is allowed".into(),
        ));
    }
    let mut rows = executions.list_filtered(
        &r.domain,
        false,
        r.execution_filter.as_ref().map(|f| f.workflow_id.as_str()),
        r.type_filter.as_ref().map(|f| f.name.as_str()),
        r.status_filter,
    );
    cadence_persistence::visibility::filter_start_time(&mut rows, r.start_time_filter.as_ref())
        .map_err(|e| AppError::bad_request(e.message))?;
    cadence_persistence::visibility::apply(&mut rows, "")
        .map_err(|e| AppError::bad_request(e.message))?;
    let v = cadence_persistence::visibility::page(rows, r.maximum_page_size, &r.next_page_token)
        .map_err(|e| AppError::bad_request(e.message))?;
    Ok(wrap_success(
        &cadence_api::service_types::ListClosedWorkflowExecutionsResponse {
            executions: v.executions,
            next_page_token: v.next_page_token,
        },
    ))
}

async fn handle_update_domain(state: &AppState, body: &Struct) -> HandlerResult {
    use cadence_api::service_types::UpdateDomainRequest;
    let req: UpdateDomainRequest =
        decode_args(body).map_err(|e| AppError::bad_request(format!("invalid args: {e}")))?;
    let graceful = req.failover_timeout_in_seconds.is_some();
    domain_guard(
        state,
        "UpdateDomain",
        &req,
        graceful.then_some(req.name.as_str()),
    )
    .await?;
    if req.name.is_empty() {
        return Err(AppError::bad_request(
            "Domain not set on request.".to_string(),
        ));
    }
    let updated = state.domain_manager.update(
        &req,
        &state.cluster_metadata,
        &state.domain_policy(&req.name),
    );
    if graceful {
        crate::workflow_api::record_graceful_outcome(
            state.workflow_api.as_ref(),
            "UpdateDomain",
            &req.name,
            updated.is_ok(),
        );
    }
    match updated {
        Ok(resp) => Ok(wrap_success(&resp)),
        Err(cadence_persistence::FrontendDomainError::NotFound(e)) => {
            Err(AppError::entity_not_exists(e.message))
        }
        Err(cadence_persistence::FrontendDomainError::Busy(message)) => {
            Err(AppError::busy(message))
        }
        Err(cadence_persistence::FrontendDomainError::Invalid(message)) => {
            Err(AppError::bad_request(message))
        }
        Err(cadence_persistence::FrontendDomainError::Persistence(message)) => {
            Err(AppError::internal(message))
        }
        Err(error) => Err(AppError::internal(error.to_string())),
    }
}

async fn handle_deprecate_domain(state: &AppState, body: &Struct) -> HandlerResult {
    use cadence_api::service_types::DeprecateDomainRequest;
    let req: DeprecateDomainRequest =
        decode_args(body).map_err(|e| AppError::bad_request(format!("invalid args: {e}")))?;
    domain_guard(state, "DeprecateDomain", &req, None).await?;
    if req.name.is_empty() {
        return Err(AppError::bad_request(
            "Domain not set on request.".to_string(),
        ));
    }
    match state
        .domain_manager
        .deprecate(&req, &state.cluster_metadata)
    {
        Ok(()) => Ok(Struct { fields: vec![] }),
        Err(cadence_persistence::FrontendDomainError::NotFound(e)) => {
            Err(AppError::entity_not_exists(e.message))
        }
        Err(cadence_persistence::FrontendDomainError::Invalid(message)) => {
            Err(AppError::bad_request(message))
        }
        Err(error) => Err(AppError::internal(error.to_string())),
    }
}

fn dynamic_config_app_error(error: crate::admin::DynamicConfigError) -> AppError {
    match error {
        crate::admin::DynamicConfigError::BadRequest(m) => AppError::bad_request(m),
        crate::admin::DynamicConfigError::NotFound(m) => AppError::entity_not_exists(m),
        crate::admin::DynamicConfigError::Internal(m) => AppError::internal(m),
    }
}

fn handle_get_dynamic_config(state: &AppState, body: &Struct, operational: bool) -> HandlerResult {
    let req: cadence_api::admin::GetDynamicConfigRequest =
        decode_args(body).map_err(AppError::bad_request)?;
    let value = state
        .admin
        .dynamic_config
        .lock()
        .expect("admin config lock")
        .admin_get(operational, &req.config_name, &req.filters)
        .map_err(dynamic_config_app_error)?;
    Ok(wrap_success(
        &cadence_api::admin::GetDynamicConfigResponse { value: Some(value) },
    ))
}

fn handle_update_dynamic_config(
    state: &AppState,
    body: &Struct,
    operational: bool,
) -> HandlerResult {
    let req: cadence_api::admin::UpdateDynamicConfigRequest =
        decode_args(body).map_err(AppError::bad_request)?;
    state
        .admin
        .dynamic_config
        .lock()
        .expect("admin config lock")
        .admin_update(operational, &req.config_name, req.config_values)
        .map_err(dynamic_config_app_error)?;
    Ok(wrap_success(
        &cadence_api::admin::UpdateDynamicConfigResponse {},
    ))
}

fn handle_restore_dynamic_config(
    state: &AppState,
    body: &Struct,
    operational: bool,
) -> HandlerResult {
    let req: cadence_api::admin::RestoreDynamicConfigRequest =
        decode_args(body).map_err(AppError::bad_request)?;
    state
        .admin
        .dynamic_config
        .lock()
        .expect("admin config lock")
        .admin_restore(operational, &req.config_name, &req.filters)
        .map_err(dynamic_config_app_error)?;
    Ok(wrap_success(
        &cadence_api::admin::RestoreDynamicConfigResponse {},
    ))
}

fn handle_list_dynamic_config(state: &AppState, body: &Struct, operational: bool) -> HandlerResult {
    let req: cadence_api::admin::ListDynamicConfigRequest =
        decode_args(body).map_err(AppError::bad_request)?;
    let entries = state
        .admin
        .dynamic_config
        .lock()
        .expect("admin config lock")
        .admin_list(operational, &req.config_name);
    Ok(wrap_success(
        &cadence_api::admin::ListDynamicConfigResponse { entries },
    ))
}

fn handle_add_search_attribute(state: &AppState, body: &Struct) -> HandlerResult {
    let req: cadence_api::admin::AddSearchAttributeRequest =
        decode_args(body).map_err(AppError::bad_request)?;
    crate::admin::add_search_attribute_core(
        &state.admin,
        &req.security_token,
        req.search_attribute.as_ref(),
    )
    .map_err(|error| match error {
        crate::admin::AddSearchAttributeError::BadRequest(message) => {
            AppError::bad_request(message)
        }
        crate::admin::AddSearchAttributeError::Internal(message) => AppError::internal(message),
    })?;
    Ok(Struct { fields: vec![] })
}

fn handle_describe_cluster(state: &AppState) -> HandlerResult {
    let response = crate::admin::describe_cluster_for(&state.admin).map_err(AppError::internal)?;
    Ok(wrap_success(&response))
}

fn handle_get_domain_replication_messages(state: &AppState, body: &Struct) -> HandlerResult {
    let request: cadence_api::admin::GetDomainReplicationMessagesRequest =
        decode_args(body).map_err(AppError::bad_request)?;
    crate::admin::domain_replication_messages_response(state, request)
        .map(|response| wrap_success(&response))
        .map_err(AppError::internal)
}

fn require_domain_dlq_type(dlq_type: Option<cadence_api::enums::DLQType>) -> Result<(), AppError> {
    match dlq_type {
        None => Err(AppError::bad_request("Queue type is not set.".to_string())),
        Some(cadence_api::enums::DLQType::Invalid) => Err(AppError::bad_request(
            "The DLQ type is not supported.".to_string(),
        )),
        Some(cadence_api::enums::DLQType::Domain) => Ok(()),
        Some(_) => Err(AppError::internal(
            "History Admin client is not configured.".to_string(),
        )),
    }
}

fn proxy_app_error(error: crate::admin_replication::ProxyError) -> AppError {
    match error {
        crate::admin_replication::ProxyError::BadRequest(message) => AppError::bad_request(message),
        crate::admin_replication::ProxyError::Internal(message) => AppError::internal(message),
        crate::admin_replication::ProxyError::NotFound(message) => {
            AppError::entity_not_exists(message)
        }
    }
}

async fn handle_get_replication_messages(state: &AppState, body: &Struct) -> HandlerResult {
    let request: cadence_api::admin::GetReplicationMessagesRequest =
        decode_args(body).map_err(AppError::bad_request)?;
    crate::admin_replication::get_replication_messages(state, request)
        .await
        .map(|response| wrap_success(&response))
        .map_err(proxy_app_error)
}

async fn handle_get_dlq_replication_messages(state: &AppState, body: &Struct) -> HandlerResult {
    let request: cadence_api::admin::GetDLQReplicationMessagesRequest =
        decode_args(body).map_err(AppError::bad_request)?;
    crate::admin_replication::get_dlq_replication_messages(state, request)
        .await
        .map(|response| wrap_success(&response))
        .map_err(proxy_app_error)
}

async fn handle_read_dlq_messages(state: &AppState, body: &Struct) -> HandlerResult {
    let request: cadence_api::admin::ReadDLQMessagesRequest =
        decode_args(body).map_err(AppError::bad_request)?;
    if request.dlq_type == Some(cadence_api::enums::DLQType::Replication) {
        return crate::admin_replication::read_dlq_messages(state, request)
            .await
            .map(|response| wrap_success(&response))
            .map_err(proxy_app_error);
    }
    require_domain_dlq_type(request.dlq_type)?;
    crate::admin::read_domain_dlq_messages(state, request)
        .map(|response| wrap_success(&response))
        .map_err(AppError::internal)
}

async fn handle_purge_dlq_messages(state: &AppState, body: &Struct) -> HandlerResult {
    let request: cadence_api::admin::PurgeDLQMessagesRequest =
        decode_args(body).map_err(AppError::bad_request)?;
    if request.dlq_type == Some(cadence_api::enums::DLQType::Replication) {
        return crate::admin_replication::purge_dlq_messages(state, request)
            .await
            .map(|response| wrap_success(&response))
            .map_err(proxy_app_error);
    }
    require_domain_dlq_type(request.dlq_type)?;
    crate::admin::purge_domain_dlq_messages(state, request)
        .map(|response| wrap_success(&response))
        .map_err(AppError::internal)
}

async fn handle_get_cross_cluster_tasks(state: &AppState, body: &Struct) -> HandlerResult {
    let req: cadence_api::admin::GetCrossClusterTasksRequest =
        decode_args(body).map_err(AppError::bad_request)?;
    if req.target_cluster.is_empty() {
        return Err(AppError::bad_request(
            "Cluster name is not set.".to_string(),
        ));
    }
    if state.history_admin_channel.is_none() {
        return Ok(wrap_success(
            &cadence_api::admin::GetCrossClusterTasksResponse::default(),
        ));
    }
    let response = crate::admin_replication::get_cross_cluster_tasks(state, req)
        .await
        .map_err(proxy_app_error)?;
    Ok(wrap_success(&response))
}

async fn handle_respond_cross_cluster_tasks_completed(
    state: &AppState,
    body: &Struct,
) -> HandlerResult {
    let req: cadence_api::admin::RespondCrossClusterTasksCompletedRequest =
        decode_args(body).map_err(AppError::bad_request)?;
    if req.target_cluster.is_empty() {
        return Err(AppError::bad_request(
            "Cluster name is not set.".to_string(),
        ));
    }
    if state.history_admin_channel.is_none() {
        return Ok(wrap_success(
            &cadence_api::admin::RespondCrossClusterTasksCompletedResponse::default(),
        ));
    }
    let response = crate::admin_replication::respond_cross_cluster_tasks_completed(state, req)
        .await
        .map_err(proxy_app_error)?;
    Ok(wrap_success(&response))
}

async fn handle_reset_queue(state: &AppState, body: &Struct) -> HandlerResult {
    let req: cadence_api::admin::ResetQueueRequest =
        decode_args(body).map_err(AppError::bad_request)?;
    let task_type = req
        .task_type
        .ok_or_else(|| AppError::bad_request("Request is nil.".to_string()))?;
    if req.cluster_name.is_empty() {
        return Err(AppError::bad_request(
            "Cluster name is not set.".to_string(),
        ));
    }
    crate::admin::check_shard_id(state, req.shard_id)
        .map_err(|error| AppError::bad_request(error.message))?;
    let channel = crate::admin::history_channel_for(state, req.shard_id, None)
        .map_err(AppError::internal)?
        .ok_or_else(|| AppError::internal("History client is not configured.".to_string()))?;
    let mut client = cadence_proto::history::history_api_client::HistoryApiClient::new(channel);
    let request = cadence_proto::history::ResetQueueRequest {
        shard_id: req.shard_id,
        cluster_name: req.cluster_name,
        task_type,
    };
    crate::admin::shard_redirect(
        state,
        req.shard_id,
        &request,
        |mut c, r| async move { c.reset_queue(crate::admin::history_admin_request(r)).await },
        client
            .reset_queue(crate::admin::history_admin_request(request.clone()))
            .await,
    )
    .await
    .map_err(|error| AppError::internal(error.message().to_string()))?;
    Ok(wrap_success(&cadence_api::admin::ResetQueueResponse {}))
}

/// Go admin handler `ResendReplicationTasks` (Thrift route).
async fn handle_resend_replication_tasks(state: &AppState, body: &Struct) -> HandlerResult {
    let req: cadence_api::admin::ResendReplicationTasksRequest =
        decode_args(body).map_err(AppError::bad_request)?;
    if state.history_admin_channel.is_some() {
        crate::admin_replication::resend_replication_tasks(state, req)
            .await
            .map_err(proxy_app_error)?;
    } else {
        if req.domain_id.is_empty() || req.workflow_id.is_empty() || req.run_id.is_empty() {
            return Err(AppError::bad_request(
                "Workflow execution is not set on request.".to_string(),
            ));
        }
        if req.remote_cluster.is_empty() {
            return Err(AppError::bad_request(
                "Remote cluster is not set on request.".to_string(),
            ));
        }
        if req.remote_cluster != state.current_cluster_name {
            return Err(AppError::bad_request(format!(
                "Unknown remote cluster {:?}.",
                req.remote_cluster
            )));
        }
    }
    Ok(wrap_success(
        &cadence_api::admin::ResendReplicationTasksResponse {},
    ))
}

async fn handle_describe_queue(state: &AppState, body: &Struct) -> HandlerResult {
    let req: cadence_api::admin::DescribeQueueRequest =
        decode_args(body).map_err(AppError::bad_request)?;
    let task_type = req
        .task_type
        .ok_or_else(|| AppError::bad_request("Request is nil.".to_string()))?;
    if req.cluster_name.is_empty() {
        return Err(AppError::bad_request(
            "Cluster name is not set.".to_string(),
        ));
    }
    crate::admin::check_shard_id(state, req.shard_id)
        .map_err(|error| AppError::bad_request(error.message))?;
    let channel = crate::admin::history_channel_for(state, req.shard_id, None)
        .map_err(AppError::internal)?
        .ok_or_else(|| AppError::internal("History client is not configured.".to_string()))?;
    let mut client = cadence_proto::history::history_api_client::HistoryApiClient::new(channel);
    let request = cadence_proto::history::DescribeQueueRequest {
        shard_id: req.shard_id,
        cluster_name: req.cluster_name,
        task_type,
    };
    let response = crate::admin::shard_redirect(
        state,
        req.shard_id,
        &request,
        |mut c, r| async move {
            c.describe_queue(crate::admin::history_admin_request(r))
                .await
        },
        client
            .describe_queue(crate::admin::history_admin_request(request.clone()))
            .await,
    )
    .await
    .map_err(|error| AppError::internal(error.message().to_string()))?
    .into_inner();
    Ok(wrap_success(&cadence_api::admin::DescribeQueueResponse {
        processing_queue_states: response.processing_queue_states,
    }))
}

async fn handle_merge_dlq_messages(state: &AppState, body: &Struct) -> HandlerResult {
    let req: cadence_api::admin::MergeDLQMessagesRequest =
        decode_args(body).map_err(AppError::bad_request)?;
    if req.dlq_type == Some(cadence_api::enums::DLQType::Replication) {
        return crate::admin_replication::merge_dlq_messages(state, req)
            .await
            .map(|response| wrap_success(&response))
            .map_err(proxy_app_error);
    }
    let Some(dlq_type) = req.dlq_type else {
        return Err(AppError::bad_request("Queue type is not set.".to_string()));
    };
    if dlq_type == cadence_api::enums::DLQType::Invalid {
        return Err(AppError::bad_request(
            "The DLQ type is not supported.".to_string(),
        ));
    }
    if dlq_type != cadence_api::enums::DLQType::Domain {
        return Err(AppError::internal(
            "History Admin client is not configured.".to_string(),
        ));
    }
    let response =
        crate::admin::merge_domain_dlq_messages(state, req).map_err(AppError::internal)?;
    Ok(wrap_success(&response))
}

fn handle_refresh_workflow_tasks(state: &AppState, body: &Struct) -> HandlerResult {
    let req: cadence_api::admin::RefreshWorkflowTasksRequest =
        decode_args(body).map_err(AppError::bad_request)?;
    let domain = if req.domain.is_empty() {
        state
            .domains
            .describe(&DescribeDomainRequest {
                name: None,
                uuid: Some(req.domain_id.clone()),
            })
            .map_err(|error| AppError::entity_not_exists(error.message))?
            .domain_info
            .map(|info| info.name)
            .unwrap_or_default()
    } else {
        req.domain
    };
    if domain.is_empty() {
        return Err(AppError::bad_request(
            "Domain not set on request.".to_string(),
        ));
    }
    let execution = req.workflow_execution.unwrap_or_default();
    cadence_api::validation::check_execution(Some(&execution))
        .map_err(|error| AppError::bad_request(error.message))?;
    let executions = require_domain_thrift(state, &domain)?;
    match executions.refresh_tasks(&domain, &execution) {
        Ok(()) => Ok(Struct { fields: Vec::new() }),
        Err(cadence_persistence::WorkflowMutationError::NotFound(error)) => {
            Err(AppError::entity_not_exists(error.message))
        }
        Err(cadence_persistence::WorkflowMutationError::AlreadyCompleted(error)) => {
            Err(AppError::workflow_already_completed(error.message))
        }
    }
}

/// Thrift field 80 (`nextPageToken`) of the raw-history request is present.
fn raw_history_token_present(body: &Struct) -> bool {
    matches!(
        body.get(1),
        Some(Value::Struct(s)) if matches!(s.get(80), Some(Value::Bytes(_)))
    )
}

fn handle_raw_history_v2(state: &AppState, body: &Struct) -> HandlerResult {
    use cadence_api::admin::{
        GetWorkflowExecutionRawHistoryV2Request as Request,
        GetWorkflowExecutionRawHistoryV2Response as Response,
    };
    use cadence_persistence::raw_history::{self, RawHistoryToken};

    let mut req: Request = decode_args(body).map_err(AppError::bad_request)?;
    raw_history::validate_request(&req).map_err(|error| AppError::bad_request(error.message))?;
    let execution = req.execution.clone().unwrap_or_default();
    let mut persistence_execution = execution.clone();
    persistence_execution.run_id = raw_history::canonical_run_id(&persistence_execution.run_id);
    let executions = require_domain_thrift(state, &req.domain)?;
    let mut persistence_token = Vec::new();
    let mut continuation = None;
    // Go selects the continuation path on `NextPageToken != nil`, so a
    // present-but-empty Thrift field 80 reaches token JSON decoding.
    let token_absent = req.next_page_token.is_empty() && !raw_history_token_present(body);
    let histories = if token_absent {
        let view = executions
            .mutable_state_view(&req.domain, &execution)
            .map_err(|error| AppError::entity_not_exists(error.message))?;
        view.version_histories
            .ok_or_else(|| AppError::bad_request("Invalid version histories.".to_string()))?
    } else {
        let token =
            RawHistoryToken::from_bytes_go(&req.next_page_token).map_err(AppError::internal)?;
        persistence_token = token.persistence_token.clone().unwrap_or_default();
        raw_history::validate_persistence_token(&persistence_token)
            .map_err(|error| AppError::bad_request(error.message))?;
        continuation = Some(token.clone());
        token.version_histories.unwrap_or_default()
    };
    if histories.histories.is_empty() {
        return Err(AppError::bad_request(
            "Invalid version histories.".to_string(),
        ));
    }
    let target_history = raw_history::select_history(&mut req, &histories)
        .map_err(|error| AppError::bad_request(error.message))?
        .clone();
    if let Some(token) = continuation {
        token
            .validate(&req)
            .map_err(|error| AppError::bad_request(error.message))?;
    }
    if req.start_event_id.unwrap_or(0) + 1 == req.end_event_id.unwrap_or(0) {
        return Ok(wrap_success(&Response {
            next_page_token: Vec::new(),
            history_batches: Vec::new(),
            version_history: Some(target_history),
        }));
    }
    match executions.raw_history(
        &req.domain,
        &persistence_execution,
        req.start_event_id,
        req.end_event_id,
        req.maximum_page_size as usize,
        &persistence_token,
    ) {
        Ok((events, next)) => {
            let next_page_token = if next.is_empty() {
                Vec::new()
            } else {
                RawHistoryToken {
                    domain_name: req.domain.clone(),
                    workflow_id: execution.workflow_id.clone(),
                    run_id: execution.run_id.clone(),
                    start_event_id: req.start_event_id.unwrap_or(0),
                    start_event_version: req.start_event_version.unwrap_or(0),
                    end_event_id: req.end_event_id.unwrap_or(0),
                    end_event_version: req.end_event_version.unwrap_or(0),
                    persistence_token: Some(next),
                    version_histories: Some(histories),
                }
                .to_bytes()
                .unwrap_or_default()
            };
            Ok(wrap_success(&Response {
                next_page_token,
                history_batches: vec![cadence_api::types::DataBlob {
                    checksum: Vec::new(),
                    encoding_type: Some(cadence_api::enums::EncodingType::ThriftRW),
                    data: cadence_thrift::history_blob::encode(events).data,
                }],
                version_history: Some(target_history),
            }))
        }
        Err(_) => Ok(wrap_success(&Response {
            next_page_token: Vec::new(),
            history_batches: Vec::new(),
            version_history: Some(target_history),
        })),
    }
}

async fn handle_signal(state: &AppState, body: &Struct) -> HandlerResult {
    use cadence_api::types::SignalWorkflowExecutionRequest;
    use cadence_api::validation;
    let req: SignalWorkflowExecutionRequest =
        decode_args(body).map_err(|e| AppError::bad_request(format!("invalid args: {e}")))?;
    let executions = require_domain_thrift(state, &req.domain)?;
    if req.signal_name.is_empty() {
        return Err(AppError::bad_request(
            "SignalName is not set on request.".to_string(),
        ));
    }
    validation::check_execution(req.workflow_execution.as_ref())
        .map_err(|e| AppError::bad_request(e.message))?;
    mutation_to_thrift(executions.signal(&req))
}

async fn handle_signal_with_start(state: &AppState, body: &Struct) -> HandlerResult {
    use cadence_api::service_types::SignalWithStartWorkflowExecutionRequest;
    use cadence_api::validation::{self, Limits};
    let req: SignalWithStartWorkflowExecutionRequest =
        decode_args(body).map_err(|e| AppError::bad_request(format!("invalid args: {e}")))?;
    let executions = require_domain_thrift(state, &req.domain)?;
    validation::validate_signal_with_start_request(Some(&req), &Limits::cadence_default())
        .map_err(|e| AppError::bad_request(e.message))?;
    match executions.signal_with_start(&req) {
        Ok(resp) => Ok(wrap_success(&resp)),
        Err(cadence_persistence::StartError::AlreadyStarted(e)) => Err(AppError {
            exc_name: "WorkflowExecutionAlreadyStartedError",
            value: e.to_thrift(),
            message: e.message.clone(),
        }),
        Err(cadence_persistence::StartError::InvalidArgument(message)) => {
            Err(AppError::bad_request(message))
        }
    }
}

async fn handle_terminate(state: &AppState, body: &Struct) -> HandlerResult {
    use cadence_api::types::TerminateWorkflowExecutionRequest;
    use cadence_api::validation;
    let req: TerminateWorkflowExecutionRequest =
        decode_args(body).map_err(|e| AppError::bad_request(format!("invalid args: {e}")))?;
    let executions = require_domain_thrift(state, &req.domain)?;
    validation::check_execution(req.workflow_execution.as_ref())
        .map_err(|e| AppError::bad_request(e.message))?;
    match executions.terminate(&req) {
        Ok(()) => Ok(Struct { fields: vec![] }),
        Err(e) => Err(mutation_error(e)),
    }
}

async fn handle_request_cancel(state: &AppState, body: &Struct) -> HandlerResult {
    use cadence_api::service_types::RequestCancelWorkflowExecutionRequest;
    use cadence_api::validation;
    let req: RequestCancelWorkflowExecutionRequest =
        decode_args(body).map_err(|e| AppError::bad_request(format!("invalid args: {e}")))?;
    let executions = require_domain_thrift(state, &req.domain)?;
    validation::check_execution(req.workflow_execution.as_ref())
        .map_err(|e| AppError::bad_request(e.message))?;
    match executions.request_cancel(&req) {
        Ok(()) => Ok(Struct { fields: vec![] }),
        Err(e) => Err(mutation_error(e)),
    }
}

async fn handle_reset_sticky(state: &AppState, body: &Struct) -> HandlerResult {
    let request: cadence_api::service_types::ResetStickyTaskListRequest = decode_args(body)
        .map_err(|error| AppError::bad_request(format!("invalid args: {error}")))?;
    let store = require_domain_thrift(state, &request.domain)?;
    cadence_api::validation::check_execution(request.execution.as_ref())
        .map_err(|error| AppError::bad_request(error.message))?;
    store
        .reset_sticky_task_list(&request.domain, request.execution.as_ref().unwrap())
        .map_err(mutation_error)?;
    Ok(wrap_success(
        &cadence_api::service_types::ResetStickyTaskListResponse {},
    ))
}

fn mutation_error(e: cadence_persistence::WorkflowMutationError) -> AppError {
    match e {
        cadence_persistence::WorkflowMutationError::NotFound(n) => {
            AppError::entity_not_exists(n.message)
        }
        cadence_persistence::WorkflowMutationError::AlreadyCompleted(c) => AppError {
            exc_name: "WorkflowExecutionAlreadyCompletedError",
            value: c.to_thrift(),
            message: c.message.clone(),
        },
    }
}

fn task_error(e: cadence_persistence::TaskError) -> AppError {
    match e {
        cadence_persistence::TaskError::InvalidToken(b)
        | cadence_persistence::TaskError::BadDecision(b) => AppError::bad_request(b.message),
        cadence_persistence::TaskError::NotFound(n) => AppError::entity_not_exists(n.message),
        cadence_persistence::TaskError::AlreadyCompleted(c) => AppError {
            exc_name: "WorkflowExecutionAlreadyCompletedError",
            value: c.to_thrift(),
            message: c.message.clone(),
        },
    }
}

async fn handle_describe_workflow(state: &AppState, body: &Struct) -> HandlerResult {
    use cadence_api::service_types::DescribeWorkflowExecutionRequest;
    use cadence_api::validation;
    let req: DescribeWorkflowExecutionRequest =
        decode_args(body).map_err(|e| AppError::bad_request(format!("invalid args: {e}")))?;
    let executions = require_domain_thrift(state, &req.domain)?;
    let execution = req.execution.clone().unwrap_or_default();
    validation::check_execution(Some(&execution)).map_err(|e| AppError::bad_request(e.message))?;
    match executions.describe(&req.domain, &execution) {
        Ok(resp) => Ok(wrap_success(&resp)),
        Err(e) => Err(AppError::entity_not_exists(e.message)),
    }
}

/// Go selects the continued-page path on `NextPageToken != nil`; a Thrift
/// binary field that is present but empty fails JSON decoding there.
fn history_token_present_but_empty(body: &Struct) -> bool {
    matches!(
        body.get(1),
        Some(Value::Struct(s)) if matches!(s.get(40), Some(Value::Bytes(b)) if b.is_empty())
    )
}

async fn handle_get_history(state: &AppState, body: &Struct, deadline: Instant) -> HandlerResult {
    use cadence_api::service_types::GetWorkflowExecutionHistoryRequest;
    use cadence_api::validation;
    let req: GetWorkflowExecutionHistoryRequest =
        decode_args(body).map_err(|e| AppError::bad_request(format!("invalid args: {e}")))?;
    let executions = require_domain_thrift(state, &req.domain)?;
    let execution = req.execution.clone().unwrap_or_default();
    validation::check_execution(Some(&execution)).map_err(|e| AppError::bad_request(e.message))?;
    if history_token_present_but_empty(body) {
        return Err(AppError::bad_request("Invalid NextPageToken.".to_string()));
    }
    if req.wait_for_new_event {
        loop {
            match executions.history_page(
                &req.domain,
                &execution,
                req.maximum_page_size,
                &req.next_page_token,
                req.history_event_filter_type,
            ) {
                Ok(resp)
                    if (!resp
                        .history
                        .as_ref()
                        .map(|h| h.events.is_empty())
                        .unwrap_or(true))
                        || !req.next_page_token.is_empty() =>
                {
                    return Ok(wrap_success(&resp));
                }
                Ok(_) if Instant::now() >= deadline => {
                    // Timed out long-poll: return empty history page (mirrors Go).
                    return Ok(wrap_success(
                        &cadence_api::service_types::GetWorkflowExecutionHistoryResponse::default(),
                    ));
                }
                Ok(_) => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
                Err(cadence_persistence::HistoryPageError::NotFound(e)) => {
                    return Err(AppError::entity_not_exists(e.message))
                }
                Err(cadence_persistence::HistoryPageError::InvalidToken(e)) => {
                    return Err(AppError::bad_request(e.message))
                }
            }
        }
    }
    match executions.history_page(
        &req.domain,
        &execution,
        req.maximum_page_size,
        &req.next_page_token,
        req.history_event_filter_type,
    ) {
        Ok(resp) => Ok(wrap_success(&resp)),
        Err(cadence_persistence::HistoryPageError::NotFound(e)) => {
            Err(AppError::entity_not_exists(e.message))
        }
        Err(cadence_persistence::HistoryPageError::InvalidToken(e)) => {
            Err(AppError::bad_request(e.message))
        }
    }
}

async fn handle_poll_decision(state: &AppState, body: &Struct, deadline: Instant) -> HandlerResult {
    use cadence_api::tasks::PollForDecisionTaskRequest;
    use cadence_api::validation;
    let req: PollForDecisionTaskRequest =
        decode_args(body).map_err(|e| AppError::bad_request(format!("invalid args: {e}")))?;
    let executions = require_domain_thrift(state, &req.domain)?;
    validation::validate_poll_request(&req.domain, req.task_list.as_ref())
        .map_err(|e| AppError::bad_request(e.message))?;
    let task_list = req
        .task_list
        .as_ref()
        .map(|t| t.name.clone())
        .unwrap_or_default();
    // Thrift poll args carry no isolation group; the group stays unset here.
    let rate = crate::handlers::poller_rate(
        state,
        &req.domain,
        &task_list,
        crate::handlers::DECISION_TASK_TYPE,
        None,
    );
    let _poller = crate::handlers::note_poller(
        state,
        executions.namespace_id().expect("scoped domain"),
        &task_list,
        &req.identity,
        "decision",
        rate,
        "",
    );
    loop {
        if let Some(task) = executions.poll_decision(&req.domain, &task_list, &req.identity) {
            return Ok(wrap_success(&task));
        }
        if Instant::now() >= deadline {
            // Long-poll expiry yields an empty response, like Go matching.
            return Ok(wrap_success(
                &cadence_api::tasks::PollForDecisionTaskResponse::default(),
            ));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn handle_respond_decision_completed(state: &AppState, body: &Struct) -> HandlerResult {
    use cadence_api::tasks::RespondDecisionTaskCompletedRequest;
    let req: RespondDecisionTaskCompletedRequest =
        decode_args(body).map_err(|e| AppError::bad_request(format!("invalid args: {e}")))?;
    if req.task_token.is_empty() {
        return Err(AppError::bad_request(
            "Task token not set on request.".to_string(),
        ));
    }
    require_task_domain_thrift(state, &req.task_token)?;
    match state.executions.complete_decision(&req) {
        Ok(resp) => Ok(wrap_success(&resp)),
        Err(e) => Err(task_error(e)),
    }
}

async fn handle_respond_decision_failed(state: &AppState, body: &Struct) -> HandlerResult {
    use cadence_api::tasks::RespondDecisionTaskFailedRequest;
    let req: RespondDecisionTaskFailedRequest =
        decode_args(body).map_err(|e| AppError::bad_request(format!("invalid args: {e}")))?;
    if req.task_token.is_empty() {
        return Err(AppError::bad_request(
            "Task token not set on request.".to_string(),
        ));
    }
    require_task_domain_thrift(state, &req.task_token)?;
    match state.executions.fail_decision(
        &req.task_token,
        req.cause,
        req.details.clone(),
        &req.identity,
        &req.binary_checksum,
    ) {
        Ok(()) => Ok(Struct { fields: vec![] }),
        Err(e) => Err(task_error(e)),
    }
}

async fn handle_poll_activity(state: &AppState, body: &Struct, deadline: Instant) -> HandlerResult {
    use cadence_api::tasks::PollForActivityTaskRequest;
    use cadence_api::validation;
    let req: PollForActivityTaskRequest =
        decode_args(body).map_err(|e| AppError::bad_request(format!("invalid args: {e}")))?;
    let executions = require_domain_thrift(state, &req.domain)?;
    validation::validate_poll_request(&req.domain, req.task_list.as_ref())
        .map_err(|e| AppError::bad_request(e.message))?;
    let task_list = req
        .task_list
        .as_ref()
        .map(|t| t.name.clone())
        .unwrap_or_default();
    let worker_rate = req
        .task_list_metadata
        .as_ref()
        .and_then(|metadata| metadata.max_tasks_per_second);
    // Thrift poll args carry no isolation group; the group stays unset here.
    let rate = crate::handlers::poller_rate(
        state,
        &req.domain,
        &task_list,
        crate::handlers::ACTIVITY_TASK_TYPE,
        worker_rate,
    );
    let _poller = crate::handlers::note_poller(
        state,
        executions.namespace_id().expect("scoped domain"),
        &task_list,
        &req.identity,
        "activity",
        rate,
        "",
    );
    loop {
        if let Some(task) = executions.poll_activity(&req.domain, &task_list, &req.identity) {
            return Ok(wrap_success(&task));
        }
        if Instant::now() >= deadline {
            return Ok(wrap_success(
                &cadence_api::tasks::PollForActivityTaskResponse::default(),
            ));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn handle_respond_activity_completed(state: &AppState, body: &Struct) -> HandlerResult {
    use cadence_api::tasks::RespondActivityTaskCompletedRequest;
    let req: RespondActivityTaskCompletedRequest =
        decode_args(body).map_err(|e| AppError::bad_request(format!("invalid args: {e}")))?;
    if req.task_token.is_empty() {
        return Err(AppError::bad_request(
            "Task token not set on request.".to_string(),
        ));
    }
    require_task_domain_thrift(state, &req.task_token)?;
    match state.executions.complete_activity(&req) {
        Ok(()) => Ok(Struct { fields: vec![] }),
        Err(e) => Err(task_error(e)),
    }
}

async fn handle_respond_activity_failed(state: &AppState, body: &Struct) -> HandlerResult {
    use cadence_api::tasks::RespondActivityTaskFailedRequest;
    let req: RespondActivityTaskFailedRequest =
        decode_args(body).map_err(|e| AppError::bad_request(format!("invalid args: {e}")))?;
    if req.task_token.is_empty() {
        return Err(AppError::bad_request(
            "Task token not set on request.".to_string(),
        ));
    }
    require_task_domain_thrift(state, &req.task_token)?;
    match state.executions.fail_activity(&req) {
        Ok(()) => Ok(Struct { fields: vec![] }),
        Err(e) => Err(task_error(e)),
    }
}

async fn handle_respond_activity_canceled(state: &AppState, body: &Struct) -> HandlerResult {
    use cadence_api::tasks::RespondActivityTaskCanceledRequest;
    let req: RespondActivityTaskCanceledRequest =
        decode_args(body).map_err(|e| AppError::bad_request(format!("invalid args: {e}")))?;
    if req.task_token.is_empty() {
        return Err(AppError::bad_request(
            "Task token not set on request.".to_string(),
        ));
    }
    require_task_domain_thrift(state, &req.task_token)?;
    match state.executions.cancel_activity(&req) {
        Ok(()) => Ok(Struct { fields: vec![] }),
        Err(e) => Err(task_error(e)),
    }
}

async fn handle_record_heartbeat(state: &AppState, body: &Struct) -> HandlerResult {
    use cadence_api::tasks::{
        RecordActivityTaskHeartbeatRequest, RecordActivityTaskHeartbeatResponse,
    };
    let req: RecordActivityTaskHeartbeatRequest =
        decode_args(body).map_err(|e| AppError::bad_request(format!("invalid args: {e}")))?;
    if req.task_token.is_empty() {
        return Err(AppError::bad_request(
            "Task token not set on request.".to_string(),
        ));
    }
    require_task_domain_thrift(state, &req.task_token)?;
    match state
        .executions
        .record_heartbeat(&req.task_token, req.details.clone())
    {
        Ok(cancel_requested) => Ok(wrap_success(&RecordActivityTaskHeartbeatResponse {
            cancel_requested,
        })),
        Err(e) => Err(task_error(e)),
    }
}

async fn handle_start_async(state: &AppState, body: &Struct) -> HandlerResult {
    use cadence_api::types::{
        StartWorkflowExecutionAsyncRequest, StartWorkflowExecutionAsyncResponse,
    };
    use cadence_api::validation::{self, Limits};
    let req: StartWorkflowExecutionAsyncRequest =
        decode_args(body).map_err(|e| AppError::bad_request(format!("invalid args: {e}")))?;
    let inner = req
        .request
        .ok_or_else(|| AppError::bad_request("Start request is not set.".to_string()))?;
    let executions = require_domain_thrift(state, &inner.domain)?;
    validation::validate_start_workflow_execution_request(Some(&inner), &Limits::cadence_default())
        .map_err(|e| AppError::bad_request(e.message))?;
    executions.enqueue_async_start(inner);
    Ok(wrap_success(&StartWorkflowExecutionAsyncResponse {}))
}

async fn handle_signal_with_start_async(state: &AppState, body: &Struct) -> HandlerResult {
    use cadence_api::service_types::{
        SignalWithStartWorkflowExecutionAsyncRequest, SignalWithStartWorkflowExecutionAsyncResponse,
    };
    use cadence_api::validation::{self, Limits};
    let req: SignalWithStartWorkflowExecutionAsyncRequest =
        decode_args(body).map_err(|e| AppError::bad_request(format!("invalid args: {e}")))?;
    let inner = req.request.ok_or_else(|| {
        AppError::bad_request("Signal-with-start request is not set.".to_string())
    })?;
    let executions = require_domain_thrift(state, &inner.domain)?;
    validation::validate_signal_with_start_request(Some(&inner), &Limits::cadence_default())
        .map_err(|e| AppError::bad_request(e.message))?;
    executions.enqueue_async_signal_with_start(inner);
    Ok(wrap_success(
        &SignalWithStartWorkflowExecutionAsyncResponse {},
    ))
}

async fn handle_failover_domain(state: &AppState, body: &Struct) -> HandlerResult {
    use cadence_api::types::FailoverDomainRequest;
    use cadence_api::validation;
    let req: FailoverDomainRequest =
        decode_args(body).map_err(|e| AppError::bad_request(format!("invalid args: {e}")))?;
    let graceful = req.failover_timeout_in_seconds.is_some();
    domain_guard(
        state,
        "FailoverDomain",
        &req,
        graceful.then_some(req.domain_name.as_str()),
    )
    .await?;
    validation::validate_failover_domain_request(Some(&req))
        .map_err(|e| AppError::bad_request(e.message))?;
    let failed_over = state.domain_manager.failover(
        &req,
        &state.current_cluster_name,
        &state.cluster_metadata,
        &state.domain_policy(&req.domain_name),
    );
    if graceful {
        crate::workflow_api::record_graceful_outcome(
            state.workflow_api.as_ref(),
            "FailoverDomain",
            &req.domain_name,
            failed_over.is_ok(),
        );
    }
    match failed_over {
        Ok(resp) => Ok(wrap_success(&resp)),
        Err(cadence_persistence::FrontendDomainError::NotFound(e)) => {
            Err(AppError::entity_not_exists(e.message))
        }
        Err(cadence_persistence::FrontendDomainError::Busy(message)) => {
            Err(AppError::busy(message))
        }
        Err(cadence_persistence::FrontendDomainError::Invalid(message)) => {
            Err(AppError::bad_request(message))
        }
        Err(cadence_persistence::FrontendDomainError::Persistence(message)) => {
            Err(AppError::internal(message))
        }
        Err(error) => Err(AppError::internal(error.to_string())),
    }
}

async fn handle_list_failover_history(state: &AppState, body: &Struct) -> HandlerResult {
    use cadence_api::types::ListFailoverHistoryResponse;
    let req: cadence_api::types::ListFailoverHistoryRequest =
        decode_args(body).map_err(|e| AppError::bad_request(format!("invalid args: {e}")))?;
    let domain_id = match req.filters.as_ref() {
        Some(f) if !f.domain_id.is_empty() => f.domain_id.clone(),
        _ => {
            return Err(AppError::bad_request(
                "DomainID is required in filters".to_string(),
            ));
        }
    };
    let page_size = req
        .pagination
        .as_ref()
        .and_then(|p| p.page_size)
        .unwrap_or(50)
        .max(1) as usize;
    let page_token = req
        .pagination
        .as_ref()
        .map(|p| p.next_page_token.clone())
        .unwrap_or_default();
    match state
        .domain_manager
        .failover_history(&domain_id, page_size, &page_token)
    {
        Ok((events, next_page_token)) => Ok(wrap_success(&ListFailoverHistoryResponse {
            failover_events: events,
            next_page_token,
        })),
        Err(cadence_persistence::FrontendDomainError::NotFound(e)) => {
            Err(AppError::entity_not_exists(e.message))
        }
        Err(error) => Err(AppError::internal(error.to_string())),
    }
}

fn schedule_gate(state: &AppState, domain: &str) -> Result<(), AppError> {
    if state.scheduler_enabled_for_domain(domain) {
        return Ok(());
    }
    Err(AppError::bad_request(format!(
        "Schedules are not enabled for domain {domain:?}. Set dynamic config worker.enableScheduler=true for this domain to enable them."
    )))
}

fn schedule_error(e: cadence_persistence::ScheduleError) -> AppError {
    match e {
        cadence_persistence::ScheduleError::NotFound(e) => AppError::entity_not_exists(e.message),
        cadence_persistence::ScheduleError::Invalid(message)
        | cadence_persistence::ScheduleError::Exists(message) => AppError::bad_request(message),
    }
}

fn schedule_api_context(
    deadline: Instant,
    headers: &std::collections::HashMap<String, String>,
) -> crate::workflow_api::CallerContext {
    crate::workflow_api::CallerContext {
        deadline: Some(deadline),
        headers: headers.clone(),
        transport: "",
    }
}

fn schedule_api_error(error: cadence_api::errors::CadenceError) -> AppError {
    let (exc_name, value, message) = crate::workflow_api::error_to_thrift(&error);
    AppError {
        exc_name,
        value,
        message,
    }
}

async fn handle_create_schedule(
    state: &AppState,
    body: &Struct,
    ctx: &crate::workflow_api::CallerContext,
) -> HandlerResult {
    use cadence_api::schedule::{CreateScheduleRequest, CreateScheduleResponse};
    use cadence_api::validation;
    let req: CreateScheduleRequest =
        decode_args(body).map_err(|e| AppError::bad_request(format!("invalid args: {e}")))?;
    schedule_gate(state, &req.domain)?;
    if req.schedule_id.is_empty() {
        return Err(AppError::bad_request(
            "ScheduleID is not set on request.".to_string(),
        ));
    }
    let spec = req
        .spec
        .as_ref()
        .ok_or_else(|| AppError::bad_request("Spec is not set on request.".to_string()))?;
    if spec.cron_expression.is_empty() {
        return Err(AppError::bad_request(
            "CronExpression is not set on request.".to_string(),
        ));
    }
    validate_schedule_cron_thrift(&spec.cron_expression)?;
    validation::validate_schedule_spec(Some(spec)).map_err(|e| AppError::bad_request(e.message))?;
    if req.action.is_none() {
        return Err(AppError::bad_request(
            "Action is not set on request.".to_string(),
        ));
    }
    validation::validate_schedule_action_complete(req.action.as_ref())
        .map_err(|e| AppError::bad_request(e.message))?;
    validation::validate_schedule_policies(req.policies.as_ref())
        .map_err(|e| AppError::bad_request(e.message))?;
    validation::validate_schedule_search_attributes(req.search_attributes.as_ref())
        .map_err(|e| AppError::bad_request(e.message))?;
    if let Some(api) = &state.workflow_api {
        return crate::schedule_flow::start_scheduler_api(api, &req, ctx)
            .await
            .map(|id| wrap_success(&CreateScheduleResponse { schedule_id: id }))
            .map_err(schedule_api_error);
    }
    let executions = require_domain_thrift(state, &req.domain)?;
    executions
        .create_schedule(&req.domain, &req)
        .map(|id| wrap_success(&CreateScheduleResponse { schedule_id: id }))
        .map_err(schedule_error)
}

fn validate_schedule_cron_thrift(expr: &str) -> Result<(), AppError> {
    let now = cadence_common::cron::naive_from_nanos(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as i64)
            .unwrap_or(0),
    );
    cadence_common::cron::validate_schedule(expr, now)
        .map(|_| ())
        .map_err(AppError::bad_request)
}

async fn handle_describe_schedule(
    state: &AppState,
    body: &Struct,
    ctx: &crate::workflow_api::CallerContext,
) -> HandlerResult {
    use cadence_api::schedule::DescribeScheduleRequest;
    let req: DescribeScheduleRequest =
        decode_args(body).map_err(|e| AppError::bad_request(format!("invalid args: {e}")))?;
    let local_executions = if state.workflow_api.is_none() {
        Some(require_domain_thrift(state, &req.domain)?)
    } else {
        None
    };
    if req.domain.is_empty() {
        return Err(AppError::bad_request(
            "Domain not set on request.".to_string(),
        ));
    }
    if req.schedule_id.is_empty() {
        return Err(AppError::bad_request(
            "ScheduleID is not set on request.".to_string(),
        ));
    }
    if let Some(api) = &state.workflow_api {
        return crate::schedule_flow::describe_scheduler_api(
            api,
            &req.domain,
            &req.schedule_id,
            ctx,
        )
        .await
        .map(|resp| wrap_success(&resp))
        .map_err(schedule_api_error);
    }
    let executions = local_executions.expect("local execution store selected without WorkflowApi");
    executions
        .describe_schedule(&req.domain, &req.schedule_id)
        .map(|resp| wrap_success(&resp))
        .map_err(schedule_error)
}

async fn handle_list_schedules(
    state: &AppState,
    body: &Struct,
    ctx: &crate::workflow_api::CallerContext,
) -> HandlerResult {
    use cadence_api::schedule::{ListSchedulesRequest, ListSchedulesResponse};
    let req: ListSchedulesRequest =
        decode_args(body).map_err(|e| AppError::bad_request(format!("invalid args: {e}")))?;
    let local_executions = if state.workflow_api.is_none() {
        Some(require_domain_thrift(state, &req.domain)?)
    } else {
        None
    };
    if req.domain.is_empty() {
        return Err(AppError::bad_request(
            "Domain not set on request.".to_string(),
        ));
    }
    let page_size = if req.page_size <= 0 {
        10
    } else {
        req.page_size as usize
    };
    if let Some(api) = &state.workflow_api {
        return crate::schedule_flow::list_schedulers_api(
            api,
            &req.domain,
            page_size,
            &req.next_page_token,
            ctx,
        )
        .await
        .map(|(schedules, next_page_token)| {
            wrap_success(&ListSchedulesResponse {
                schedules,
                next_page_token,
            })
        })
        .map_err(schedule_api_error);
    }
    let executions = local_executions.expect("local execution store selected without WorkflowApi");
    let (schedules, next_page_token) =
        executions.list_schedules(&req.domain, page_size, &req.next_page_token);
    Ok(wrap_success(&ListSchedulesResponse {
        schedules,
        next_page_token,
    }))
}

async fn handle_delete_schedule(
    state: &AppState,
    body: &Struct,
    ctx: &crate::workflow_api::CallerContext,
) -> HandlerResult {
    use cadence_api::schedule::{DeleteScheduleRequest, DeleteScheduleResponse};
    let req: DeleteScheduleRequest =
        decode_args(body).map_err(|e| AppError::bad_request(format!("invalid args: {e}")))?;
    let local_executions = if state.workflow_api.is_none() {
        Some(require_domain_thrift(state, &req.domain)?)
    } else {
        None
    };
    if req.domain.is_empty() {
        return Err(AppError::bad_request(
            "Domain not set on request.".to_string(),
        ));
    }
    if req.schedule_id.is_empty() {
        return Err(AppError::bad_request(
            "ScheduleID is not set on request.".to_string(),
        ));
    }
    if let Some(api) = &state.workflow_api {
        return crate::schedule_flow::delete_scheduler_api(api, &req.domain, &req.schedule_id, ctx)
            .await
            .map(|()| wrap_success(&DeleteScheduleResponse {}))
            .map_err(schedule_api_error);
    }
    let executions = local_executions.expect("local execution store selected without WorkflowApi");
    executions
        .delete_schedule(&req.domain, &req.schedule_id)
        .map(|()| wrap_success(&DeleteScheduleResponse {}))
        .map_err(schedule_error)
}

async fn handle_pause_schedule(
    state: &AppState,
    body: &Struct,
    ctx: &crate::workflow_api::CallerContext,
) -> HandlerResult {
    use cadence_api::schedule::{PauseScheduleRequest, PauseScheduleResponse};
    let req: PauseScheduleRequest =
        decode_args(body).map_err(|e| AppError::bad_request(format!("invalid args: {e}")))?;
    let local_executions = if state.workflow_api.is_none() {
        Some(require_domain_thrift(state, &req.domain)?)
    } else {
        None
    };
    if req.domain.is_empty() {
        return Err(AppError::bad_request(
            "Domain not set on request.".to_string(),
        ));
    }
    if req.schedule_id.is_empty() {
        return Err(AppError::bad_request(
            "ScheduleID is not set on request.".to_string(),
        ));
    }
    let actor = if req.identity.is_empty() {
        "unknown".to_string()
    } else {
        req.identity.clone()
    };
    if let Some(api) = &state.workflow_api {
        let input = crate::scheduler_wire::pause_signal(&req);
        return crate::schedule_flow::signal_scheduler_api(
            api,
            &req.domain,
            &req.schedule_id,
            crate::scheduler_wire::SIGNAL_PAUSE,
            input,
            ctx,
        )
        .await
        .map(|()| wrap_success(&PauseScheduleResponse {}))
        .map_err(schedule_api_error);
    }
    let executions = local_executions.expect("local execution store selected without WorkflowApi");
    executions
        .pause_schedule(&req.domain, &req.schedule_id, &req.reason, &actor)
        .map(|()| wrap_success(&PauseScheduleResponse {}))
        .map_err(schedule_error)
}

async fn handle_unpause_schedule(
    state: &AppState,
    body: &Struct,
    ctx: &crate::workflow_api::CallerContext,
) -> HandlerResult {
    use cadence_api::schedule::{UnpauseScheduleRequest, UnpauseScheduleResponse};
    let req: UnpauseScheduleRequest =
        decode_args(body).map_err(|e| AppError::bad_request(format!("invalid args: {e}")))?;
    let local_executions = if state.workflow_api.is_none() {
        Some(require_domain_thrift(state, &req.domain)?)
    } else {
        None
    };
    if req.domain.is_empty() {
        return Err(AppError::bad_request(
            "Domain not set on request.".to_string(),
        ));
    }
    if req.schedule_id.is_empty() {
        return Err(AppError::bad_request(
            "ScheduleID is not set on request.".to_string(),
        ));
    }
    if let Some(api) = &state.workflow_api {
        let input = crate::scheduler_wire::unpause_signal(&req);
        return crate::schedule_flow::signal_scheduler_api(
            api,
            &req.domain,
            &req.schedule_id,
            crate::scheduler_wire::SIGNAL_UNPAUSE,
            input,
            ctx,
        )
        .await
        .map(|()| wrap_success(&UnpauseScheduleResponse {}))
        .map_err(schedule_api_error);
    }
    let executions = local_executions.expect("local execution store selected without WorkflowApi");
    executions
        .unpause_schedule(&req.domain, &req.schedule_id, req.catch_up_policy)
        .map(|()| wrap_success(&UnpauseScheduleResponse {}))
        .map_err(schedule_error)
}

async fn handle_backfill_schedule(
    state: &AppState,
    body: &Struct,
    ctx: &crate::workflow_api::CallerContext,
) -> HandlerResult {
    use cadence_api::schedule::{BackfillScheduleRequest, BackfillScheduleResponse};
    let req: BackfillScheduleRequest =
        decode_args(body).map_err(|e| AppError::bad_request(format!("invalid args: {e}")))?;
    let local_executions = if state.workflow_api.is_none() {
        Some(require_domain_thrift(state, &req.domain)?)
    } else {
        None
    };
    if req.domain.is_empty() {
        return Err(AppError::bad_request(
            "Domain not set on request.".to_string(),
        ));
    }
    if req.schedule_id.is_empty() {
        return Err(AppError::bad_request(
            "ScheduleID is not set on request.".to_string(),
        ));
    }
    let (start, end) = match (req.start_time_nano, req.end_time_nano) {
        (Some(s), Some(e)) => (s, e),
        (None, _) => {
            return Err(AppError::bad_request(
                "StartTime is not set on request.".to_string(),
            ));
        }
        (_, None) => {
            return Err(AppError::bad_request(
                "EndTime is not set on request.".to_string(),
            ));
        }
    };
    if end <= start {
        return Err(AppError::bad_request(
            "EndTime must be after StartTime.".to_string(),
        ));
    }
    let backfill_id = if req.backfill_id.trim().is_empty() {
        uuid::Uuid::new_v4().to_string()
    } else {
        req.backfill_id.trim().to_string()
    };
    if let Some(api) = &state.workflow_api {
        let input = crate::scheduler_wire::backfill_signal(&req, &backfill_id);
        return crate::schedule_flow::signal_scheduler_api(
            api,
            &req.domain,
            &req.schedule_id,
            crate::scheduler_wire::SIGNAL_BACKFILL,
            input,
            ctx,
        )
        .await
        .map(|()| wrap_success(&BackfillScheduleResponse {}))
        .map_err(schedule_api_error);
    }
    let executions = local_executions.expect("local execution store selected without WorkflowApi");
    executions
        .backfill_schedule(
            &req.domain,
            &req.schedule_id,
            start,
            end,
            req.overlap_policy,
            &backfill_id,
        )
        .map(|()| wrap_success(&BackfillScheduleResponse {}))
        .map_err(schedule_error)
}

async fn handle_update_schedule(
    state: &AppState,
    body: &Struct,
    ctx: &crate::workflow_api::CallerContext,
) -> HandlerResult {
    use cadence_api::schedule::{UpdateScheduleRequest, UpdateScheduleResponse};
    use cadence_api::validation;
    let req: UpdateScheduleRequest =
        decode_args(body).map_err(|e| AppError::bad_request(format!("invalid args: {e}")))?;
    if req.schedule_id.is_empty() {
        return Err(AppError::bad_request(
            "ScheduleID is not set on request.".to_string(),
        ));
    }
    if req.spec.is_none()
        && req.action.is_none()
        && req.policies.is_none()
        && req.search_attributes.is_none()
    {
        return Err(AppError::bad_request(
            "At least one of Spec, Action, Policies, or SearchAttributes must be set on request."
                .to_string(),
        ));
    }
    validation::validate_schedule_policies(req.policies.as_ref())
        .map_err(|e| AppError::bad_request(e.message))?;
    if let Some(spec) = req.spec.as_ref() {
        if !spec.cron_expression.is_empty() {
            validate_schedule_cron_thrift(&spec.cron_expression)?;
        }
        validation::validate_schedule_spec(Some(spec))
            .map_err(|e| AppError::bad_request(e.message))?;
    }
    if req.action.is_some() {
        validation::validate_schedule_action_complete(req.action.as_ref())
            .map_err(|e| AppError::bad_request(e.message))?;
    }
    validation::validate_schedule_search_attributes(req.search_attributes.as_ref())
        .map_err(|e| AppError::bad_request(e.message))?;
    if let Some(api) = &state.workflow_api {
        let input = crate::scheduler_wire::update_signal(&req);
        return crate::schedule_flow::signal_scheduler_api(
            api,
            &req.domain,
            &req.schedule_id,
            crate::scheduler_wire::SIGNAL_UPDATE,
            input,
            ctx,
        )
        .await
        .map(|()| wrap_success(&UpdateScheduleResponse {}))
        .map_err(schedule_api_error);
    }
    let executions = require_domain_thrift(state, &req.domain)?;
    executions
        .update_schedule(&req)
        .map(|()| wrap_success(&UpdateScheduleResponse {}))
        .map_err(schedule_error)
}

fn semaphore_gate(state: &AppState, domain: &str) -> Result<(), AppError> {
    if state.semaphore_enabled {
        return Ok(());
    }
    Err(AppError::bad_request(format!(
        "Semaphores are not enabled for domain {domain:?}. Set dynamic config system.enableDistributedSemaphore=true for this domain to enable them."
    )))
}

async fn handle_create_semaphore(state: &AppState, body: &Struct) -> HandlerResult {
    use cadence_api::types::{CreateSemaphoreRequest, CreateSemaphoreResponse, Semaphore};
    use cadence_api::validation;
    let req: CreateSemaphoreRequest =
        decode_args(body).map_err(|e| AppError::bad_request(format!("invalid args: {e}")))?;
    if req.domain.is_empty() {
        return Err(AppError::bad_request(
            validation::err_domain_not_set().message,
        ));
    }
    semaphore_gate(state, &req.domain)?;
    domain_guard(state, "CreateSemaphore", &req, None).await?;
    validation::validate_create_semaphore_request(Some(&req))
        .map_err(|e| AppError::bad_request(e.message))?;
    let (semaphores, domain_id) = state
        .semaphore_store_for_domain(&req.domain)
        .map_err(|e| AppError::entity_not_exists(e.message))?;
    match semaphores
        .create_semaphore(
            &domain_id,
            &req.semaphore_name,
            req.capacity,
            req.bucket_capacity,
        )
        .await
    {
        Ok(meta) => Ok(wrap_success(&CreateSemaphoreResponse {
            semaphore: Some(Semaphore {
                semaphore_name: req.semaphore_name.clone(),
                capacity: meta.size,
                bucket_capacity: meta.bucket_size,
            }),
        })),
        Err(cadence_persistence::SemaphoreError::Exists(_)) => Err(AppError::bad_request(format!(
            "semaphore {:?} already exists in domain {:?}",
            req.semaphore_name, req.domain
        ))),
        Err(cadence_persistence::SemaphoreError::Invalid(message)) => {
            Err(AppError::bad_request(message))
        }
        Err(cadence_persistence::SemaphoreError::UnsupportedBackend) => Err(AppError::bad_request(
            cadence_persistence::SqlUnsupportedSemaphorePersistence::MESSAGE.to_string(),
        )),
        Err(cadence_persistence::SemaphoreError::NotFound(e)) => {
            Err(AppError::entity_not_exists(e.message))
        }
        Err(cadence_persistence::SemaphoreError::Internal(message)) => {
            let error = cadence_api::errors::InternalServiceError::new(message.clone());
            Err(AppError {
                exc_name: "InternalServiceError",
                value: error.to_thrift(),
                message,
            })
        }
        Err(cadence_persistence::SemaphoreError::Throttled(message)) => {
            Err(AppError::busy(message))
        }
    }
}

async fn handle_diagnose(state: &AppState, body: &Struct) -> HandlerResult {
    use cadence_api::enums::WorkflowIDReusePolicy;
    use cadence_api::types::{
        DiagnoseWorkflowExecutionRequest, DiagnoseWorkflowExecutionResponse,
        StartWorkflowExecutionRequest,
    };
    let req: DiagnoseWorkflowExecutionRequest =
        decode_args(body).map_err(|e| AppError::bad_request(format!("invalid args: {e}")))?;
    // Mirror Go: the target execution needs both workflow and run IDs.
    let execution = req.workflow_execution.clone().unwrap_or_default();
    if req.domain.is_empty() {
        return Err(AppError::bad_request(
            "Domain not set on request.".to_string(),
        ));
    }
    if execution.workflow_id.is_empty() || execution.run_id.is_empty() {
        return Err(AppError::bad_request(
            "Execution is not set on request.".to_string(),
        ));
    }
    require_domain_thrift(state, &req.domain)?;
    // The diagnostics starter runs in the system domain, like Go's
    // `constants.SystemLocalDomainName` ("cadence-system").
    let system_domain = "cadence-system";
    let executions = require_domain_thrift(state, system_domain)?;
    let diagnostic_id = format!("{}-{}", req.domain, execution.run_id);
    let input = serde_json::json!({
        "domain": req.domain,
        "workflowId": execution.workflow_id,
        "runId": execution.run_id,
        "identity": req.identity,
    });
    let start = StartWorkflowExecutionRequest {
        domain: system_domain.to_string(),
        workflow_id: diagnostic_id.clone(),
        workflow_type: Some(cadence_api::types::WorkflowType {
            name: "diagnostics-starter-workflow".to_string(),
        }),
        task_list: Some(cadence_api::types::TaskList {
            name: "diagnostics-wf-tasklist".to_string(),
            ..Default::default()
        }),
        input: serde_json::to_vec(&input).unwrap_or_default(),
        execution_start_to_close_timeout_seconds: Some(86400),
        task_start_to_close_timeout_seconds: Some(300),
        identity: req.identity.clone(),
        request_id: uuid::Uuid::new_v4().to_string(),
        workflow_id_reuse_policy: Some(WorkflowIDReusePolicy::AllowDuplicate),
        ..Default::default()
    };
    match executions.start(&start) {
        Ok(resp) => Ok(wrap_success(&DiagnoseWorkflowExecutionResponse {
            domain: system_domain.to_string(),
            diagnostic_workflow_execution: Some(cadence_api::types::WorkflowExecution::new(
                diagnostic_id,
                resp.run_id,
            )),
        })),
        // A previous diagnosis is reused, like Go's AlreadyStarted branch.
        Err(cadence_persistence::StartError::AlreadyStarted(e)) => {
            Ok(wrap_success(&DiagnoseWorkflowExecutionResponse {
                domain: system_domain.to_string(),
                diagnostic_workflow_execution: Some(cadence_api::types::WorkflowExecution::new(
                    diagnostic_id,
                    e.run_id,
                )),
            }))
        }
        Err(cadence_persistence::StartError::InvalidArgument(message)) => {
            Err(AppError::bad_request(message))
        }
    }
}

async fn handle_reset(state: &AppState, body: &Struct) -> HandlerResult {
    use cadence_api::types::{ResetWorkflowExecutionRequest, ResetWorkflowExecutionResponse};
    use cadence_api::validation;
    let req: ResetWorkflowExecutionRequest =
        decode_args(body).map_err(|e| AppError::bad_request(format!("invalid args: {e}")))?;
    let executions = require_domain_thrift(state, &req.domain)?;
    validation::check_execution(req.workflow_execution.as_ref())
        .map_err(|e| AppError::bad_request(e.message))?;
    match executions.reset(&req) {
        Ok(resp) => Ok(wrap_success(&ResetWorkflowExecutionResponse {
            run_id: resp.run_id,
        })),
        Err(cadence_persistence::ResetError::NotFound(e)) => {
            Err(AppError::entity_not_exists(e.message))
        }
        Err(cadence_persistence::ResetError::Invalid(message)) => {
            Err(AppError::bad_request(message))
        }
    }
}

async fn handle_restart(state: &AppState, body: &Struct) -> HandlerResult {
    use cadence_api::types::{RestartWorkflowExecutionRequest, RestartWorkflowExecutionResponse};
    use cadence_api::validation;
    let req: RestartWorkflowExecutionRequest =
        decode_args(body).map_err(|e| AppError::bad_request(format!("invalid args: {e}")))?;
    let executions = require_domain_thrift(state, &req.domain)?;
    validation::check_execution(req.workflow_execution.as_ref())
        .map_err(|e| AppError::bad_request(e.message))?;
    let execution = req.workflow_execution.clone().unwrap_or_default();
    match executions.restart(&req.domain, &execution, &req.identity) {
        Ok(resp) => Ok(wrap_success(&RestartWorkflowExecutionResponse {
            run_id: resp.run_id,
        })),
        Err(cadence_persistence::StartError::AlreadyStarted(e)) => Err(AppError {
            exc_name: "WorkflowExecutionAlreadyStartedError",
            value: e.to_thrift(),
            message: e.message.clone(),
        }),
        Err(cadence_persistence::StartError::InvalidArgument(message)) => {
            Err(AppError::bad_request(message))
        }
    }
}

async fn handle_respond_query_completed(state: &AppState, body: &Struct) -> HandlerResult {
    use cadence_api::tasks::{RespondQueryTaskCompletedRequest, RespondQueryTaskCompletedResponse};
    let req: RespondQueryTaskCompletedRequest =
        decode_args(body).map_err(|e| AppError::bad_request(format!("invalid args: {e}")))?;
    if req.task_token.is_empty() {
        return Err(AppError::bad_request(
            "Task token not set on request.".to_string(),
        ));
    }
    match state.executions.answer_query_task(&req) {
        Ok(()) => Ok(wrap_success(&RespondQueryTaskCompletedResponse {})),
        Err(cadence_persistence::QueryError::NotFound(e)) => {
            Err(AppError::entity_not_exists(e.message))
        }
        Err(cadence_persistence::QueryError::Invalid(e)) => Err(AppError::bad_request(e.message)),
        Err(cadence_persistence::QueryError::Rejected(_)) => Err(AppError::bad_request(
            "Query task was rejected.".to_string(),
        )),
    }
}

async fn handle_describe_task_list(state: &AppState, body: &Struct) -> HandlerResult {
    use cadence_api::tasks::DescribeTaskListRequest;
    let req: DescribeTaskListRequest =
        decode_args(body).map_err(|e| AppError::bad_request(format!("invalid args: {e}")))?;
    let executions = require_domain_thrift(state, &req.domain)?;
    if req.task_list.as_ref().is_none_or(|t| t.name.is_empty()) {
        return Err(AppError::bad_request(
            "TaskList is not set on request.".to_string(),
        ));
    }
    match crate::handlers::describe_task_list_response(state, &executions, &req) {
        Ok(resp) => Ok(wrap_success(&resp)),
        Err(crate::handlers::DescribeTaskListError::TaskListNotSet) => Err(AppError::bad_request(
            "TaskList is not set on request.".to_string(),
        )),
        Err(crate::handlers::DescribeTaskListError::DomainGone) => Err(
            AppError::entity_not_exists("Domain does not exist.".to_string()),
        ),
    }
}

async fn handle_get_task_lists_by_domain(state: &AppState, body: &Struct) -> HandlerResult {
    use cadence_api::tasks::{GetTaskListsByDomainRequest, GetTaskListsByDomainResponse};
    let req: GetTaskListsByDomainRequest =
        decode_args(body).map_err(|e| AppError::bad_request(format!("invalid args: {e}")))?;
    let executions = require_domain_thrift(state, &req.domain)?;
    let (decisions, activities) = executions.task_lists(&req.domain);
    let mut decision_task_list_map = std::collections::HashMap::new();
    for name in decisions {
        let desc = crate::handlers::describe_task_list_response(
            state,
            &executions,
            &cadence_api::tasks::DescribeTaskListRequest {
                domain: req.domain.clone(),
                task_list: Some(cadence_api::types::TaskList {
                    name: name.clone(),
                    ..Default::default()
                }),
                task_list_type: None,
                include_task_list_status: true,
            },
        )
        .map_err(|e| match e {
            crate::handlers::DescribeTaskListError::TaskListNotSet => {
                AppError::bad_request("TaskList is not set on request.".to_string())
            }
            crate::handlers::DescribeTaskListError::DomainGone => {
                AppError::entity_not_exists("Domain does not exist.".to_string())
            }
        })?;
        decision_task_list_map.insert(name, desc);
    }
    let mut activity_task_list_map = std::collections::HashMap::new();
    for name in activities {
        let desc = crate::handlers::describe_task_list_response(
            state,
            &executions,
            &cadence_api::tasks::DescribeTaskListRequest {
                domain: req.domain.clone(),
                task_list: Some(cadence_api::types::TaskList {
                    name: name.clone(),
                    ..Default::default()
                }),
                task_list_type: Some(cadence_api::enums::TaskListType::Activity),
                include_task_list_status: true,
            },
        )
        .map_err(|e| match e {
            crate::handlers::DescribeTaskListError::TaskListNotSet => {
                AppError::bad_request("TaskList is not set on request.".to_string())
            }
            crate::handlers::DescribeTaskListError::DomainGone => {
                AppError::entity_not_exists("Domain does not exist.".to_string())
            }
        })?;
        activity_task_list_map.insert(name, desc);
    }
    Ok(wrap_success(&GetTaskListsByDomainResponse {
        decision_task_list_map: Some(decision_task_list_map),
        activity_task_list_map: Some(activity_task_list_map),
    }))
}

async fn handle_list_task_list_partitions(state: &AppState, body: &Struct) -> HandlerResult {
    use cadence_api::tasks::{ListTaskListPartitionsRequest, ListTaskListPartitionsResponse};
    let req: ListTaskListPartitionsRequest =
        decode_args(body).map_err(|e| AppError::bad_request(format!("invalid args: {e}")))?;
    require_domain_thrift(state, &req.domain)?;
    let name = match req.task_list {
        Some(ref t) if !t.name.is_empty() => t.name.clone(),
        _ => {
            return Err(AppError::bad_request(
                "TaskList is not set on request.".to_string(),
            ));
        }
    };
    // Single-host deployment: every list has exactly its root partition.
    let owner = std::env::var("HOSTNAME").unwrap_or_default();
    let partition = cadence_api::tasks::TaskListPartitionMetadata {
        key: name,
        owner_host_name: owner,
    };
    Ok(wrap_success(&ListTaskListPartitionsResponse {
        activity_task_list_partitions: vec![partition.clone()],
        decision_task_list_partitions: vec![partition],
    }))
}

async fn handle_query(state: &AppState, body: &Struct, deadline: Instant) -> HandlerResult {
    use cadence_api::enums::QueryResultType;
    use cadence_api::tasks::{QueryWorkflowRequest, QueryWorkflowResponse};
    use cadence_api::validation;
    let req: QueryWorkflowRequest =
        decode_args(body).map_err(|e| AppError::bad_request(format!("invalid args: {e}")))?;
    let executions = require_domain_thrift(state, &req.domain)?;
    let execution = req.execution.clone().unwrap_or_default();
    validation::check_execution(Some(&execution)).map_err(|e| AppError::bad_request(e.message))?;
    let query = match req.query.clone() {
        Some(q) if !q.query_type.is_empty() => q,
        _ => {
            return Err(AppError::bad_request(
                "WorkflowQuery is not set on request.".to_string(),
            ));
        }
    };
    let query_id = match executions.buffer_query(
        &req.domain,
        &execution,
        &query.query_type,
        query.query_args.clone(),
        req.query_reject_condition,
    ) {
        Ok(id) => id,
        Err(cadence_persistence::QueryError::NotFound(e)) => {
            return Err(AppError::entity_not_exists(e.message));
        }
        Err(cadence_persistence::QueryError::Invalid(e)) => {
            return Err(AppError::bad_request(e.message));
        }
        Err(cadence_persistence::QueryError::Rejected(status)) => {
            return Ok(wrap_success(&QueryWorkflowResponse {
                query_result: Vec::new(),
                query_rejected: Some(cadence_api::errors::QueryRejected {
                    close_status: status,
                }),
            }));
        }
    };
    loop {
        if let Some(result) = executions.take_query_result(&query_id) {
            match result.result_type {
                Some(QueryResultType::Answered) => {
                    return Ok(wrap_success(&QueryWorkflowResponse {
                        query_result: result.answer,
                        query_rejected: None,
                    }));
                }
                _ => {
                    return Err(AppError {
                        exc_name: "QueryFailedError",
                        value: cadence_api::errors::QueryFailedError {
                            message: if result.error_message.is_empty() {
                                "Query failed.".to_string()
                            } else {
                                result.error_message
                            },
                        }
                        .to_thrift(),
                        message: "Query failed.".to_string(),
                    });
                }
            }
        }
        if Instant::now() >= deadline {
            return Err(AppError {
                exc_name: "QueryFailedError",
                value: cadence_api::errors::QueryFailedError {
                    message: "Query timed out.".to_string(),
                }
                .to_thrift(),
                message: "Query timed out.".to_string(),
            });
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn mutation_to_thrift(r: Result<(), cadence_persistence::WorkflowMutationError>) -> HandlerResult {
    match r {
        Ok(()) => Ok(Struct { fields: vec![] }),
        Err(e) => Err(mutation_error(e)),
    }
}

// ---------------------------------------------------------------------------
// Dispatch
// ---------------------------------------------------------------------------

/// Map a JSON admin handler `Response` back to a Thrift application error,
/// keeping only exceptions the method declares.
async fn bridge_response(method: &str, response: Response) -> Result<Option<Bytes>, AppError> {
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .map_err(|error| AppError::internal(error.to_string()))?;
    if status.is_success() {
        return Ok(Some(bytes));
    }
    let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap_or_default();
    let kind = value["type"].as_str().unwrap_or("");
    let message = value["message"].as_str().unwrap_or("").to_string();
    let declared = find_method(method)
        .is_some_and(|def| cadence_thrift::service::exception_field(def, kind).is_some());
    Err(match kind {
        "BadRequestError" if declared => AppError::bad_request(message),
        "EntityNotExistsError" if declared => AppError::entity_not_exists(message),
        "ServiceBusyError" if declared => AppError::busy(message),
        "WorkflowExecutionAlreadyCompletedError" if declared => {
            AppError::workflow_already_completed(message)
        }
        _ => AppError::internal(message),
    })
}

/// Run a JSON admin handler for a Thrift request and return its typed body.
async fn bridge_value<Req, Resp, F, Fut>(method: &str, body: &Struct, call: F) -> HandlerResult
where
    Req: FromThrift,
    Resp: serde::de::DeserializeOwned + ToThrift,
    F: FnOnce(Req) -> Fut,
    Fut: std::future::Future<Output = Response>,
{
    let req: Req = decode_args(body).map_err(AppError::bad_request)?;
    let bytes = bridge_response(method, call(req).await)
        .await?
        .unwrap_or_default();
    let response: Resp = serde_json::from_slice(&bytes)
        .map_err(|error| AppError::internal(format!("admin response decode: {error}")))?;
    Ok(wrap_success(&response))
}

/// Like `bridge_value` for Thrift `void` methods (empty REPLY struct).
async fn bridge_void<Req, F, Fut>(method: &str, body: &Struct, call: F) -> HandlerResult
where
    Req: FromThrift,
    F: FnOnce(Req) -> Fut,
    Fut: std::future::Future<Output = Response>,
{
    let req: Req = decode_args(body).map_err(AppError::bad_request)?;
    bridge_response(method, call(req).await).await?;
    Ok(Struct::default())
}

/// Dispatch one Thrift call; returns the REPLY body struct plus an optional
/// application error (exception name + details for headers).
pub async fn dispatch(
    state: &AppState,
    method: &str,
    body: &Struct,
    deadline: Instant,
) -> Result<(Struct, Option<(&'static str, String)>), String> {
    dispatch_with_headers(state, method, body, deadline, Default::default()).await
}

/// Like [`dispatch`], forwarding the caller's request headers (lower-cased
/// names) to the WorkflowService hook.
pub async fn dispatch_with_headers(
    state: &AppState,
    method: &str,
    body: &Struct,
    deadline: Instant,
    caller_headers: std::collections::HashMap<String, String>,
) -> Result<(Struct, Option<(&'static str, String)>), String> {
    dispatch_with_transport(state, method, body, deadline, caller_headers, "tchannel").await
}

/// [`dispatch_with_headers`] naming the inbound transport (Go `req.Transport`).
pub async fn dispatch_with_transport(
    state: &AppState,
    method: &str,
    body: &Struct,
    deadline: Instant,
    caller_headers: std::collections::HashMap<String, String>,
    transport: &'static str,
) -> Result<(Struct, Option<(&'static str, String)>), String> {
    if let Some(api) = &state.workflow_api {
        let ctx = crate::workflow_api::CallerContext {
            deadline: Some(deadline),
            headers: caller_headers.clone(),
            transport,
        };
        // Schedule APIs run the local handler inside the redirection policy
        // (Go calls it from the policy callback); owned captures keep the
        // closure 'static.
        let local: crate::workflow_api::LocalCall = {
            let state = state.clone();
            let method = method.to_owned();
            let body = body.clone();
            let headers = caller_headers.clone();
            Arc::new(move || {
                let state = state.clone();
                let method = method.clone();
                let body = body.clone();
                let headers = headers.clone();
                Box::pin(async move {
                    dispatch_local(&state, &method, &body, deadline, headers, transport).await
                })
            })
        };
        if let Some(reply) = crate::workflow_api::dispatch_redirected_with_local(
            api,
            method,
            body,
            ctx.clone(),
            local,
        )
        .await?
        {
            return Ok(reply);
        }
        if let Some(reply) = crate::workflow_api::dispatch_thrift(api, method, body, ctx).await? {
            return Ok(reply);
        }
    }
    dispatch_local(state, method, body, deadline, caller_headers, transport).await
}

async fn dispatch_local(
    state: &AppState,
    method: &str,
    body: &Struct,
    deadline: Instant,
    caller_headers: std::collections::HashMap<String, String>,
    transport: &'static str,
) -> Result<(Struct, Option<(&'static str, String)>), String> {
    // Admin handlers share the axum `State<Arc<AppState>>` extractor shape.
    let shared = || Arc::new(state.clone());
    let admin = method.starts_with("AdminService::");
    let name = method.rsplit("::").next().unwrap_or(method);
    if admin {
        if let Some(auth) = state
            .workflow_api
            .as_ref()
            .and_then(|api| api.admin_authorizer())
        {
            let token = caller_headers
                .get("cadence-authorization")
                .map(String::as_str)
                .unwrap_or_default();
            match auth.authorize_admin(name, token) {
                Ok(()) => {}
                Err(crate::workflow_api::AdminAuthError::Failed(message)) => return Err(message),
                Err(crate::workflow_api::AdminAuthError::Denied(message)) => {
                    let def =
                        find_method(method).ok_or_else(|| format!("unknown method {method}"))?;
                    let e = cadence_api::errors::AccessDeniedError::new(message.clone());
                    let field = cadence_thrift::service::exception_field(def, "AccessDeniedError")
                        .ok_or_else(|| {
                            format!("error AccessDeniedError ({message}) not declared for {method}")
                        })?;
                    return Ok((
                        Struct {
                            fields: vec![(field, Value::Struct(e.to_thrift()))],
                        },
                        Some(("AccessDeniedError", message)),
                    ));
                }
            }
        }
    }
    if !admin
        && matches!(
            name,
            "DescribeDomain"
                | "RegisterDomain"
                | "UpdateDomain"
                | "DeprecateDomain"
                | "DeleteDomain"
                | "FailoverDomain"
        )
    {
        if let Some(auth) = state
            .workflow_api
            .as_ref()
            .and_then(|api| api.admin_authorizer())
        {
            let token = caller_headers
                .get("cadence-authorization")
                .map(String::as_str)
                .unwrap_or_default();
            let text = |idx: i16| match body.get(1) {
                Some(Value::Struct(s)) => match s.get(idx) {
                    Some(Value::Bytes(b)) => String::from_utf8_lossy(b).into_owned(),
                    _ => String::new(),
                },
                _ => String::new(),
            };
            // Go sets DomainName only for DescribeDomain (name) and
            // FailoverDomain (domainName); the Admin-permission calls set none.
            let domain = match name {
                "DescribeDomain" => text(10),
                "FailoverDomain" => text(10),
                _ => String::new(),
            };
            match auth.authorize_domain_api(name, &domain, token) {
                Ok(()) => {}
                Err(crate::workflow_api::AdminAuthError::Failed(message)) => return Err(message),
                Err(crate::workflow_api::AdminAuthError::Denied(message)) => {
                    let def =
                        find_method(method).ok_or_else(|| format!("unknown method {method}"))?;
                    let e = cadence_api::errors::AccessDeniedError::new(message.clone());
                    let Some(field) =
                        cadence_thrift::service::exception_field(def, "AccessDeniedError")
                    else {
                        return Err(message);
                    };
                    return Ok((
                        Struct {
                            fields: vec![(field, Value::Struct(e.to_thrift()))],
                        },
                        Some(("AccessDeniedError", message)),
                    ));
                }
            }
        }
    }
    let admin_caller = caller_headers
        .get("rpc-caller")
        .or_else(|| caller_headers.get("cn"))
        .cloned()
        .unwrap_or_default();
    let admin_started = if admin {
        state
            .workflow_api
            .as_ref()
            .and_then(|api| api.admin_metrics())
            .map(|m| {
                m.admin_request(name, admin_caller.as_str(), transport);
                std::time::Instant::now()
            })
    } else {
        None
    };
    let schedule_ctx = schedule_api_context(deadline, &caller_headers);
    let outcome: HandlerResult = match name {
        "health" => Ok(Struct {
            fields: vec![(
                0,
                Value::Struct(Struct {
                    fields: vec![
                        (
                            1,
                            Value::Bool(
                                state
                                    .frontend_ready
                                    .load(std::sync::atomic::Ordering::Acquire),
                            ),
                        ),
                        (2, Value::Bytes(b"OK".to_vec())),
                    ],
                }),
            )],
        }),
        "DescribeWorkflowExecution" if admin => {
            bridge_value::<_, cadence_api::admin::AdminDescribeWorkflowExecutionResponse, _, _>(
                method,
                body,
                |req: cadence_api::admin::AdminDescribeWorkflowExecutionRequest| {
                    crate::admin::describe_workflow_execution_admin(State(shared()), Json(req))
                },
            )
            .await
        }
        "RefreshWorkflowTasks" if admin => {
            bridge_void(
                method,
                body,
                |req: cadence_api::admin::RefreshWorkflowTasksRequest| {
                    crate::admin::refresh_workflow_tasks(State(shared()), Json(req))
                },
            )
            .await
        }
        "DescribeHistoryHost" => {
            bridge_value::<_, cadence_api::admin::DescribeHistoryHostResponse, _, _>(
                method,
                body,
                |req: cadence_api::admin::DescribeHistoryHostRequest| {
                    crate::admin::describe_history_host(State(shared()), Json(req))
                },
            )
            .await
        }
        "DescribeShardDistribution" => {
            bridge_value::<_, cadence_api::admin::DescribeShardDistributionResponse, _, _>(
                method,
                body,
                |req: cadence_api::admin::DescribeShardDistributionRequest| {
                    crate::admin::describe_shard_distribution(
                        State(shared()),
                        axum::extract::Query(req),
                    )
                },
            )
            .await
        }
        "CloseShard" => {
            bridge_void(
                method,
                body,
                |req: cadence_api::admin::CloseShardRequest| {
                    crate::admin::close_shard(State(shared()), Json(req))
                },
            )
            .await
        }
        "RemoveTask" => {
            bridge_void(
                method,
                body,
                |req: cadence_api::admin::RemoveTaskRequest| {
                    crate::admin::remove_task(State(shared()), Json(req))
                },
            )
            .await
        }
        "ReapplyEvents" => {
            bridge_void(
                method,
                body,
                |req: cadence_api::admin::ReapplyEventsRequest| {
                    crate::admin::reapply_events(State(shared()), Json(req))
                },
            )
            .await
        }
        "MaintainCorruptWorkflow" => {
            bridge_value::<_, cadence_api::admin::MaintainCorruptWorkflowResponse, _, _>(
                method,
                body,
                |req: cadence_api::admin::MaintainCorruptWorkflowRequest| {
                    crate::admin::maintain_corrupt_workflow(State(shared()), Json(req))
                },
            )
            .await
            // Go returns a value (not pointer) BadRequestError here, which its
            // Thrift mapper does not convert, so the client sees an untyped error.
            .map_err(|e| {
                if e.exc_name == "BadRequestError" && e.message == "Execution is missing" {
                    AppError::untyped(e.message)
                } else {
                    e
                }
            })
        }
        "GetGlobalIsolationGroups" => {
            bridge_value::<_, cadence_api::admin::GetGlobalIsolationGroupsResponse, _, _>(
                method,
                body,
                |_: cadence_api::admin::GetGlobalIsolationGroupsRequest| {
                    crate::admin::get_global_isolation_groups(State(shared()))
                },
            )
            .await
        }
        "UpdateGlobalIsolationGroups" => {
            bridge_value::<_, cadence_api::admin::UpdateGlobalIsolationGroupsResponse, _, _>(
                method,
                body,
                |req: cadence_api::admin::UpdateGlobalIsolationGroupsRequest| {
                    crate::admin::update_global_isolation_groups(State(shared()), Json(req))
                },
            )
            .await
        }
        "GetDomainIsolationGroups" => {
            bridge_value::<_, cadence_api::admin::GetDomainIsolationGroupsResponse, _, _>(
                method,
                body,
                |req: cadence_api::admin::GetDomainIsolationGroupsRequest| {
                    crate::admin::get_domain_isolation_groups(State(shared()), Json(req))
                },
            )
            .await
        }
        "UpdateDomainIsolationGroups" => {
            bridge_value::<_, cadence_api::admin::UpdateDomainIsolationGroupsResponse, _, _>(
                method,
                body,
                |req: cadence_api::admin::UpdateDomainIsolationGroupsRequest| {
                    crate::admin::update_domain_isolation_groups(State(shared()), Json(req))
                },
            )
            .await
        }
        "GetDomainAsyncWorkflowConfiguraton" => {
            bridge_value::<_, cadence_api::admin::GetDomainAsyncWorkflowConfiguratonResponse, _, _>(
                method,
                body,
                |req: cadence_api::admin::GetDomainAsyncWorkflowConfiguratonRequest| {
                    crate::admin::get_domain_async_workflow_configuration(
                        State(shared()),
                        Json(req),
                    )
                },
            )
            .await
        }
        "UpdateDomainAsyncWorkflowConfiguraton" => bridge_value::<
            _,
            cadence_api::admin::UpdateDomainAsyncWorkflowConfiguratonResponse,
            _,
            _,
        >(
            method,
            body,
            |req: cadence_api::admin::UpdateDomainAsyncWorkflowConfiguratonRequest| {
                crate::admin::update_domain_async_workflow_configuration(State(shared()), Json(req))
            },
        )
        .await,
        "RegisterDomain" => handle_register(state, body).await,
        "DescribeDomain" => handle_describe_domain(state, body).await,
        "ListDomains" => handle_list_domains(state, body).await,
        "ListWorkflowExecutions" | "ScanWorkflowExecutions" => {
            handle_visibility_list(state, body).await
        }
        "ListOpenWorkflowExecutions" => handle_visibility_open(state, body).await,
        "ListClosedWorkflowExecutions" => handle_visibility_closed(state, body).await,
        "ListArchivedWorkflowExecutions" => handle_visibility_archived(state, body).await,
        "CountWorkflowExecutions" => handle_visibility_count(state, body).await,
        "GetSearchAttributes" => Ok(wrap_success(&crate::handlers::search_attributes(state))),
        "AddSearchAttribute" => handle_add_search_attribute(state, body),
        "DescribeCluster" => handle_describe_cluster(state),
        "GetDomainReplicationMessages" => handle_get_domain_replication_messages(state, body),
        "GetReplicationMessages" => handle_get_replication_messages(state, body).await,
        "GetDLQReplicationMessages" => handle_get_dlq_replication_messages(state, body).await,
        "ReadDLQMessages" => handle_read_dlq_messages(state, body).await,
        "PurgeDLQMessages" => handle_purge_dlq_messages(state, body).await,
        "ResetQueue" => handle_reset_queue(state, body).await,
        "ResendReplicationTasks" => handle_resend_replication_tasks(state, body).await,
        "GetCrossClusterTasks" => handle_get_cross_cluster_tasks(state, body).await,
        "RespondCrossClusterTasksCompleted" => {
            handle_respond_cross_cluster_tasks_completed(state, body).await
        }
        "DescribeQueue" => handle_describe_queue(state, body).await,
        "MergeDLQMessages" => handle_merge_dlq_messages(state, body).await,
        "GetWorkflowExecutionRawHistoryV2"
            if admin && crate::admin::configured_raw_history(state) =>
        {
            let token_present = raw_history_token_present(body);
            bridge_value::<_, cadence_api::admin::GetWorkflowExecutionRawHistoryV2Response, _, _>(
                method,
                body,
                move |req: cadence_api::admin::GetWorkflowExecutionRawHistoryV2Request| {
                    crate::admin::get_workflow_execution_raw_history(
                        State(shared()),
                        Json(crate::admin::RawHistoryJsonRequest {
                            request: req,
                            token_present,
                        }),
                    )
                },
            )
            .await
        }
        "GetWorkflowExecutionRawHistoryV2" => handle_raw_history_v2(state, body),
        "DeleteWorkflow" => {
            bridge_value::<_, cadence_api::admin::DeleteWorkflowResponse, _, _>(
                method,
                body,
                |req: cadence_api::admin::DeleteWorkflowRequest| {
                    crate::admin::delete_workflow(State(shared()), Json(req))
                },
            )
            .await
        }
        "RefreshWorkflowTasks" => handle_refresh_workflow_tasks(state, body),
        "GetDynamicConfig" => handle_get_dynamic_config(state, body, false),
        "UpdateDynamicConfig" => handle_update_dynamic_config(state, body, false),
        "RestoreDynamicConfig" => handle_restore_dynamic_config(state, body, false),
        "ListDynamicConfig" => handle_list_dynamic_config(state, body, false),
        "GetOperationalDynamicConfig" => handle_get_dynamic_config(state, body, true),
        "UpdateOperationalDynamicConfig" => handle_update_dynamic_config(state, body, true),
        "RestoreOperationalDynamicConfig" => handle_restore_dynamic_config(state, body, true),
        "ListOperationalDynamicConfig" => handle_list_dynamic_config(state, body, true),
        "UpdateDomain" => handle_update_domain(state, body).await,
        "DeprecateDomain" => handle_deprecate_domain(state, body).await,
        "DeleteDomain" => handle_delete_domain(state, body, &schedule_ctx).await,
        "StartWorkflowExecution" => handle_start(state, body).await,
        "DescribeWorkflowExecution" => handle_describe_workflow(state, body).await,
        "GetWorkflowExecutionHistory" => handle_get_history(state, body, deadline).await,
        "SignalWorkflowExecution" => handle_signal(state, body).await,
        "SignalWithStartWorkflowExecution" => handle_signal_with_start(state, body).await,
        "TerminateWorkflowExecution" => handle_terminate(state, body).await,
        "RestartWorkflowExecution" => handle_restart(state, body).await,
        "ResetWorkflowExecution" => handle_reset(state, body).await,
        "DiagnoseWorkflowExecution" => handle_diagnose(state, body).await,
        "CreateSemaphore" => handle_create_semaphore(state, body).await,
        "CreateSchedule" => handle_create_schedule(state, body, &schedule_ctx).await,
        "DescribeSchedule" => handle_describe_schedule(state, body, &schedule_ctx).await,
        "ListSchedules" => handle_list_schedules(state, body, &schedule_ctx).await,
        "DeleteSchedule" => handle_delete_schedule(state, body, &schedule_ctx).await,
        "PauseSchedule" => handle_pause_schedule(state, body, &schedule_ctx).await,
        "UnpauseSchedule" => handle_unpause_schedule(state, body, &schedule_ctx).await,
        "BackfillSchedule" => handle_backfill_schedule(state, body, &schedule_ctx).await,
        "UpdateSchedule" => handle_update_schedule(state, body, &schedule_ctx).await,
        "FailoverDomain" => handle_failover_domain(state, body).await,
        "ListFailoverHistory" => handle_list_failover_history(state, body).await,
        "StartWorkflowExecutionAsync" => handle_start_async(state, body).await,
        "SignalWithStartWorkflowExecutionAsync" => {
            handle_signal_with_start_async(state, body).await
        }
        "RequestCancelWorkflowExecution" => handle_request_cancel(state, body).await,
        "ResetStickyTaskList" => handle_reset_sticky(state, body).await,
        "PollForDecisionTask" => handle_poll_decision(state, body, deadline).await,
        "RespondDecisionTaskCompleted" => handle_respond_decision_completed(state, body).await,
        "RespondDecisionTaskFailed" => handle_respond_decision_failed(state, body).await,
        "PollForActivityTask" => handle_poll_activity(state, body, deadline).await,
        "RespondActivityTaskCompleted" => handle_respond_activity_completed(state, body).await,
        "RespondActivityTaskFailed" => handle_respond_activity_failed(state, body).await,
        "RespondActivityTaskCanceled" => handle_respond_activity_canceled(state, body).await,
        "RecordActivityTaskHeartbeat" => handle_record_heartbeat(state, body).await,
        "DescribeTaskList" => handle_describe_task_list(state, body).await,
        "GetTaskListsByDomain" => handle_get_task_lists_by_domain(state, body).await,
        "ListTaskListPartitions" => handle_list_task_list_partitions(state, body).await,
        "RespondQueryTaskCompleted" => handle_respond_query_completed(state, body).await,
        "QueryWorkflow" => handle_query(state, body, deadline).await,
        _ => return Err(format!("unknown method {method}")),
    };
    if let (Some(started), Some(m)) = (
        admin_started,
        state
            .workflow_api
            .as_ref()
            .and_then(|api| api.admin_metrics()),
    ) {
        let class = match &outcome {
            Ok(_) => crate::workflow_api::AdminOutcome::Ok,
            Err(e) => crate::workflow_api::AdminOutcome::from_exception(e.exc_name),
        };
        m.admin_finish(
            name,
            admin_caller.as_str(),
            transport,
            started.elapsed(),
            class,
        );
    }
    let def = find_method(method).ok_or_else(|| format!("unknown method {method}"))?;
    match outcome {
        Ok(success) => Ok((success, None)),
        Err(e) if e.exc_name.is_empty() => Err(e.message),
        Err(e) => {
            let field = cadence_thrift::service::exception_field(def, e.exc_name)
                .ok_or_else(|| format!("error {} not declared for {method}", e.exc_name))?;
            Ok((
                Struct {
                    fields: vec![(field, Value::Struct(e.value))],
                },
                Some((e.exc_name, e.message)),
            ))
        }
    }
}

/// Axum entry point for YARPC Thrift-over-HTTP calls.
pub async fn yarpc_handler(
    axum::extract::State(state): axum::extract::State<Arc<AppState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let service_echo = header(&headers, "Rpc-Service").unwrap_or(SERVICE);
    if service_echo == "cadence-matching" && state.matching_http_isolated {
        return transport_error(
            StatusCode::NOT_FOUND,
            "Matching YARPC is served on its configured listener".to_string(),
        );
    }
    let Some(procedure) = header(&headers, "Rpc-Procedure") else {
        return transport_error(StatusCode::BAD_REQUEST, "missing Rpc-Procedure".to_string());
    };
    if state.matching_http_isolated
        && find_method(procedure)
            .is_some_and(|method| matches!(method.service, "MatchingService" | "Meta"))
    {
        return transport_error(
            StatusCode::NOT_FOUND,
            "Matching YARPC is served on its configured listener".to_string(),
        );
    }
    match header(&headers, "Rpc-Encoding") {
        Some("thrift") => {}
        Some(other) => {
            return transport_error(
                StatusCode::BAD_REQUEST,
                format!("unsupported Rpc-Encoding {other:?}; want \"thrift\""),
            );
        }
        None => {
            return transport_error(StatusCode::BAD_REQUEST, "missing Rpc-Encoding".to_string());
        }
    }
    if find_method(procedure).is_none() {
        return transport_error(
            StatusCode::NOT_FOUND,
            format!("unknown procedure {procedure}"),
        );
    }
    // Admin procedures keep their service qualifier so same-named
    // WorkflowService methods do not shadow them.
    let method = if procedure.starts_with("AdminService::") {
        procedure.to_string()
    } else {
        procedure
            .rsplit("::")
            .next()
            .unwrap_or(procedure)
            .to_string()
    };
    let mut r = Reader::new(&body);
    let args = match read_struct(&mut r) {
        Ok(v) => v,
        Err(e) => {
            return transport_error(
                StatusCode::BAD_REQUEST,
                format!("bad args: {e} body_len={}", body.len()),
            )
        }
    };
    let deadline = ttl_deadline(&headers, Duration::from_secs(60));
    // YARPC/HTTP carries application headers as `Rpc-Header-<name>`.
    let caller_headers = headers
        .iter()
        .filter_map(|(name, value)| {
            let name = name.as_str().to_ascii_lowercase();
            let name = name.strip_prefix("rpc-header-").unwrap_or(&name).to_owned();
            Some((name, value.to_str().ok()?.to_owned()))
        })
        .collect();
    match dispatch_with_transport(&state, &method, &args, deadline, caller_headers, "http").await {
        Ok((result, app_error)) => ok_reply(service_echo, result, app_error),
        Err(e) => transport_error(StatusCode::INTERNAL_SERVER_ERROR, e),
    }
}

#[cfg(test)]
mod register_ordering_tests {
    use super::*;

    #[tokio::test]
    async fn register_prepares_active_clusters_before_retention() {
        let state = AppState::default();
        let req: cadence_api::types::RegisterDomainRequest =
            serde_json::from_value(serde_json::json!({
                "name": "domain",
                "isGlobalDomain": true,
                "workflowExecutionRetentionPeriodInDays": -1,
                "activeClusters": {"activeClustersByClusterAttribute": {"region": {
                    "clusterAttributes": {"west": {"activeClusterName": "unknown"}}}}}
            }))
            .unwrap();
        let body = Struct {
            fields: vec![(1, Value::Struct(req.to_thrift()))],
        };
        let err = handle_register(&state, &body).await.unwrap_err();
        assert!(
            err.message.contains("Cluster unknown not found."),
            "{}",
            err.message
        );
    }
}

#[cfg(test)]
mod history_token_presence_tests {
    use super::*;

    #[test]
    fn raw_history_token_presence_is_distinguished() {
        let mk = |t: Option<Vec<u8>>| Struct {
            fields: vec![(
                1,
                Value::Struct(Struct {
                    fields: t.map(|b| vec![(80, Value::Bytes(b))]).unwrap_or_default(),
                }),
            )],
        };
        assert!(raw_history_token_present(&mk(Some(vec![]))));
        assert!(raw_history_token_present(&mk(Some(vec![1]))));
        assert!(!raw_history_token_present(&mk(None)));
    }

    fn args(token: Option<Vec<u8>>) -> Struct {
        let fields = token
            .map(|b| vec![(40, Value::Bytes(b))])
            .unwrap_or_default();
        Struct {
            fields: vec![(1, Value::Struct(Struct { fields }))],
        }
    }

    #[test]
    fn present_empty_history_token_is_distinguished_from_absent() {
        assert!(history_token_present_but_empty(&args(Some(vec![]))));
        assert!(!history_token_present_but_empty(&args(None)));
        assert!(!history_token_present_but_empty(&args(Some(vec![1]))));
    }
}

#[cfg(test)]
mod schedule_dispatch_tests {
    use super::*;
    use crate::workflow_api::{ApiFuture, WorkflowApi};
    use cadence_api::errors::{CadenceError, EntityNotExistsError};
    use cadence_api::schedule::PauseScheduleRequest;
    use std::{
        collections::HashMap,
        sync::{Arc, Mutex},
    };

    #[derive(Debug, Default)]
    struct Capture(
        Mutex<
            Vec<(
                String,
                serde_json::Value,
                crate::workflow_api::CallerContext,
            )>,
        >,
    );

    impl WorkflowApi for Capture {
        fn serves(&self, _: &str) -> bool {
            true
        }
        fn call<'a>(
            &'a self,
            operation: &'a str,
            request: serde_json::Value,
            ctx: crate::workflow_api::CallerContext,
        ) -> ApiFuture<'a> {
            self.0
                .lock()
                .unwrap()
                .push((operation.to_owned(), request, ctx));
            Box::pin(async {
                Err(CadenceError::EntityNotExists(EntityNotExistsError::new(
                    "missing",
                )))
            })
        }
    }

    fn pause_args() -> Struct {
        Struct {
            fields: vec![(
                1,
                Value::Struct(
                    PauseScheduleRequest {
                        domain: "d".into(),
                        schedule_id: "s".into(),
                        reason: "hold".into(),
                        identity: "caller".into(),
                    }
                    .to_thrift(),
                ),
            )],
        }
    }

    #[tokio::test]
    async fn schedule_dispatch_uses_installed_workflow_api_and_preserves_caller_context() {
        let capture = Arc::new(Capture::default());
        let state = AppState {
            workflow_api: Some(capture.clone()),
            ..AppState::default()
        };
        let deadline = Instant::now() + Duration::from_secs(17);
        let headers = HashMap::from([("x-tenant".to_string(), "blue".to_string())]);
        let (_, error) = dispatch_with_headers(
            &state,
            "WorkflowService::PauseSchedule",
            &pause_args(),
            deadline,
            headers,
        )
        .await
        .unwrap();
        assert_eq!(
            error.as_ref().map(|(name, _)| *name),
            Some("EntityNotExistsError")
        );
        let calls = capture.0.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "SignalWorkflowExecution");
        assert_eq!(
            calls[0].1["signalName"],
            crate::scheduler_wire::SIGNAL_PAUSE
        );
        assert_eq!(calls[0].2.deadline, Some(deadline));
        assert_eq!(
            calls[0].2.headers.get("x-tenant").map(String::as_str),
            Some("blue")
        );
    }

    #[tokio::test]
    async fn archived_visibility_dispatch_reaches_installed_workflow_api() {
        let capture = Arc::new(Capture::default());
        let state = AppState {
            workflow_api: Some(capture.clone()),
            ..AppState::default()
        };
        let args = Struct {
            fields: vec![(
                1,
                Value::Struct(
                    cadence_api::service_types::ListArchivedWorkflowExecutionsRequest {
                        domain: "archived".into(),
                        page_size: 10,
                        query: "WorkflowType = 't'".into(),
                        ..Default::default()
                    }
                    .to_thrift(),
                ),
            )],
        };
        dispatch_with_headers(
            &state,
            "ListArchivedWorkflowExecutions",
            &args,
            Instant::now() + Duration::from_secs(5),
            HashMap::new(),
        )
        .await
        .unwrap();
        let calls = capture.0.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "ListArchivedWorkflowExecutions");
        assert_eq!(calls[0].1["domain"], "archived");
        assert_eq!(calls[0].1["query"], "WorkflowType = 't'");
    }

    #[tokio::test]
    async fn schedule_dispatch_without_workflow_api_keeps_local_engine_fallback() {
        let state = AppState::default();
        let (_, error) = dispatch_with_headers(
            &state,
            "WorkflowService::PauseSchedule",
            &pause_args(),
            Instant::now() + Duration::from_secs(1),
            HashMap::new(),
        )
        .await
        .unwrap();
        assert_eq!(
            error.as_ref().map(|(name, _)| *name),
            Some("EntityNotExistsError")
        );
        assert!(error.unwrap().1.contains("Domain d does not exist"));
    }

    #[derive(Debug, Default)]
    struct ScriptedGuard {
        calls: Mutex<Vec<String>>,
        validation_passes: bool,
    }

    impl crate::workflow_api::DomainValidator for ScriptedGuard {
        fn validate(
            &self,
            operation: &str,
            _: &serde_json::Value,
        ) -> Result<(), crate::workflow_api::DomainGuardError> {
            self.calls
                .lock()
                .unwrap()
                .push(format!("validate:{operation}"));
            if self.validation_passes {
                Ok(())
            } else {
                Err(crate::workflow_api::DomainGuardError::BadRequest(format!(
                    "guard rejected {operation}"
                )))
            }
        }

        fn check_ongoing_failover<'a>(
            &'a self,
            domain: &'a str,
        ) -> crate::workflow_api::GuardFuture<'a> {
            self.calls.lock().unwrap().push(format!("ongoing:{domain}"));
            Box::pin(async {
                Err(crate::workflow_api::DomainGuardError::BadRequest(
                    "Concurrent failover is not allowed".into(),
                ))
            })
        }

        fn graceful_failover_metric(&self, operation: &str, domain: &str, reason: Option<&str>) {
            self.calls.lock().unwrap().push(format!(
                "metric:{operation}:{domain}:{}",
                reason.unwrap_or("ok")
            ));
        }
    }

    #[derive(Debug)]
    struct GuardApi(Arc<ScriptedGuard>);

    impl WorkflowApi for GuardApi {
        fn domain_validator(&self) -> Option<&dyn crate::workflow_api::DomainValidator> {
            Some(&*self.0)
        }
        fn serves(&self, _: &str) -> bool {
            false
        }
        fn call<'a>(
            &'a self,
            _: &'a str,
            _: serde_json::Value,
            _: crate::workflow_api::CallerContext,
        ) -> ApiFuture<'a> {
            unreachable!("guard-only api")
        }
    }

    async fn dispatch_guarded(
        guard: &Arc<ScriptedGuard>,
        method: &str,
        request: Value,
    ) -> Option<(&'static str, String)> {
        let state = AppState {
            workflow_api: Some(Arc::new(GuardApi(guard.clone()))),
            semaphore_enabled: true,
            ..AppState::default()
        };
        let args = Struct {
            fields: vec![(1, request)],
        };
        dispatch_with_headers(
            &state,
            method,
            &args,
            Instant::now() + Duration::from_secs(5),
            HashMap::new(),
        )
        .await
        .unwrap()
        .1
    }

    /// Review findings HIGH-1/2, MEDIUM-1/2: every domain RPC served by the
    /// live Thrift dispatch runs the installed Go validator before the domain
    /// handler, and its BadRequest is returned to the caller.
    #[tokio::test]
    async fn domain_rpcs_run_installed_request_validator_on_live_path() {
        use cadence_api::service_types::{
            DeleteDomainRequest, DeprecateDomainRequest, UpdateDomainRequest,
        };
        let cases: Vec<(&str, &str, Value)> = vec![
            (
                "WorkflowService::RegisterDomain",
                "RegisterDomain",
                Value::Struct(
                    cadence_api::types::RegisterDomainRequest {
                        name: "d".into(),
                        ..Default::default()
                    }
                    .to_thrift(),
                ),
            ),
            (
                "WorkflowService::UpdateDomain",
                "UpdateDomain",
                Value::Struct(
                    UpdateDomainRequest {
                        name: "d".into(),
                        ..Default::default()
                    }
                    .to_thrift(),
                ),
            ),
            (
                "WorkflowService::DeprecateDomain",
                "DeprecateDomain",
                Value::Struct(
                    DeprecateDomainRequest {
                        name: "d".into(),
                        ..Default::default()
                    }
                    .to_thrift(),
                ),
            ),
            (
                "WorkflowService::DeleteDomain",
                "DeleteDomain",
                Value::Struct(
                    DeleteDomainRequest {
                        name: "d".into(),
                        ..Default::default()
                    }
                    .to_thrift(),
                ),
            ),
            (
                "WorkflowService::FailoverDomain",
                "FailoverDomain",
                Value::Struct(
                    cadence_api::types::FailoverDomainRequest {
                        domain_name: "d".into(),
                        domain_active_cluster_name: Some("c".into()),
                        ..Default::default()
                    }
                    .to_thrift(),
                ),
            ),
            (
                "WorkflowService::CreateSemaphore",
                "CreateSemaphore",
                Value::Struct(
                    cadence_api::types::CreateSemaphoreRequest {
                        domain: "d".into(),
                        semaphore_name: "s".into(),
                        capacity: 1,
                        bucket_capacity: 0,
                    }
                    .to_thrift(),
                ),
            ),
        ];
        for (method, operation, request) in cases {
            let guard = Arc::new(ScriptedGuard::default());
            let error = dispatch_guarded(&guard, method, request).await;
            assert_eq!(
                error,
                Some(("BadRequestError", format!("guard rejected {operation}"))),
                "{operation}"
            );
            assert_eq!(
                guard.calls.lock().unwrap().as_slice(),
                [format!("validate:{operation}")],
                "{operation}"
            );
        }
    }

    /// Review finding HIGH-3: a graceful UpdateDomain/FailoverDomain runs the
    /// ongoing-failover check after validation and reports the typed error and
    /// the initiation-failure metric.
    #[tokio::test]
    async fn graceful_failover_runs_ongoing_failover_check_on_live_path() {
        let guard = Arc::new(ScriptedGuard {
            validation_passes: true,
            ..Default::default()
        });
        let update = cadence_api::service_types::UpdateDomainRequest {
            name: "d".into(),
            failover_timeout_in_seconds: Some(60),
            ..Default::default()
        };
        let error = dispatch_guarded(
            &guard,
            "WorkflowService::UpdateDomain",
            Value::Struct(update.to_thrift()),
        )
        .await;
        assert_eq!(
            error,
            Some((
                "BadRequestError",
                "Concurrent failover is not allowed".to_string()
            ))
        );
        assert_eq!(
            guard.calls.lock().unwrap().as_slice(),
            [
                "validate:UpdateDomain",
                "ongoing:d",
                "metric:UpdateDomain:d:ongoing_failover_check"
            ]
        );

        let guard = Arc::new(ScriptedGuard {
            validation_passes: true,
            ..Default::default()
        });
        let failover = cadence_api::types::FailoverDomainRequest {
            domain_name: "d".into(),
            domain_active_cluster_name: Some("c".into()),
            failover_timeout_in_seconds: Some(60),
            ..Default::default()
        };
        let error = dispatch_guarded(
            &guard,
            "WorkflowService::FailoverDomain",
            Value::Struct(failover.to_thrift()),
        )
        .await;
        assert_eq!(
            error,
            Some((
                "BadRequestError",
                "Concurrent failover is not allowed".to_string()
            ))
        );
        assert_eq!(
            guard.calls.lock().unwrap().last().map(String::as_str),
            Some("metric:FailoverDomain:d:ongoing_failover_check")
        );
    }
}

#[cfg(test)]
mod admin_missing_execution_thrift_tests {
    use super::*;

    /// Go `DeleteWorkflow` returns the pointer `validate.ErrRequestNotSet`,
    /// which the Thrift mapper converts to a declared `BadRequestError`
    /// (unlike `MaintainCorruptWorkflow`, whose by-value error is untyped).
    #[tokio::test]
    async fn delete_workflow_missing_execution_is_declared_bad_request() {
        let state = Arc::new(AppState::default());
        let req = Struct {
            fields: vec![(10, Value::Bytes(b"d".to_vec()))],
        };
        let body = Struct {
            fields: vec![(1, Value::Struct(req))],
        };
        let err = bridge_value::<_, cadence_api::admin::DeleteWorkflowResponse, _, _>(
            "DeleteWorkflow",
            &body,
            |req: cadence_api::admin::DeleteWorkflowRequest| {
                crate::admin::delete_workflow(State(state.clone()), Json(req))
            },
        )
        .await
        .unwrap_err();
        assert_eq!(err.exc_name, "BadRequestError");
        assert_eq!(err.message, "Request is nil.");
    }

    #[test]
    fn untyped_error_has_no_declared_exception() {
        assert_eq!(
            AppError::untyped("Execution is missing".into()).exc_name,
            ""
        );
    }
}

#[cfg(test)]
mod schedule_gate_tests {
    use super::*;

    #[test]
    fn schedule_gate_follows_dynamic_config_default() {
        // Go default for worker.enableScheduler is false.
        let state = AppState::default();
        assert!(schedule_gate(&state, "d").is_err());
        let on = AppState {
            scheduler_enabled: true,
            ..Default::default()
        };
        assert!(schedule_gate(&on, "d").is_ok());
    }
}
