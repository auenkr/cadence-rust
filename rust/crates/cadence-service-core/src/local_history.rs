//! The opt-in, same-process subset of the internal History gRPC API.
#![allow(clippy::result_large_err)]

use crate::header_forwarding::INBOUND_HEADERS;
use cadence_persistence::caller_type;
use cadence_proto::history::{self, history_api_server::HistoryApi};
use prost::Message;
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc, OnceLock,
};
use std::time::Duration;
use tonic::{
    metadata::{KeyAndValueRef, MetadataMap},
    Request, Response, Status,
};

// Hyper 1.12 defaults for both the History listener and the tonic clients.
// Recheck the wire differential when updating the locked transport versions.
const HTTP2_HEADER_LIMIT: usize = 16 * 1024;
// Leave room for the generated URI, HTTP/2 pseudo-fields and tonic defaults.
// Boundary traffic follows the real channel, which owns rejection semantics.
const LOCAL_METADATA_BUDGET: usize = 8 * 1024;
// Tight deadlines should retain the channel's normal timer and admission order.
const MIN_LOCAL_TIMEOUT: Duration = Duration::from_millis(100);

static HISTORY: OnceLock<LocalHistory> = OnceLock::new();

pub struct LocalHistory {
    thrift_addr: String,
    grpc_addr: String,
    api: Arc<dyn HistoryApi>,
    max_message_size: usize,
    owns_workflow: Box<dyn Fn(&str) -> bool + Send + Sync>,
    enabled: AtomicBool,
    hits: [AtomicU64; METHODS.len()],
}

/// Disable new local calls before withdrawing History from the ring.
pub struct Registration(&'static LocalHistory);

impl Drop for Registration {
    fn drop(&mut self) {
        self.0.enabled.store(false, Ordering::Release);
        self.report();
    }
}

impl Registration {
    pub fn report(&self) {
        for (name, count) in METHODS.iter().zip(&self.0.hits) {
            eprintln!(
                "local_history_calls method={name} count={}",
                count.load(Ordering::Relaxed)
            );
        }
    }
}

impl LocalHistory {
    pub fn register(
        thrift_addr: String,
        grpc_addr: String,
        api: Arc<dyn HistoryApi>,
        max_message_size: usize,
        owns_workflow: impl Fn(&str) -> bool + Send + Sync + 'static,
    ) -> anyhow::Result<Registration> {
        anyhow::ensure!(
            HISTORY
                .set(Self {
                    thrift_addr,
                    grpc_addr,
                    api,
                    max_message_size,
                    owns_workflow: Box::new(owns_workflow),
                    enabled: AtomicBool::new(true),
                    hits: Default::default(),
                })
                .is_ok(),
            "local History is already registered"
        );
        Ok(Registration(HISTORY.get().expect("History was registered")))
    }

    pub fn for_peer(grpc_addr: &str, thrift_addr: Option<&str>) -> Option<&'static Self> {
        HISTORY.get().filter(|history| {
            history.enabled.load(Ordering::Acquire)
                && history.grpc_addr == grpc_addr
                && thrift_addr.is_none_or(|addr| addr == history.thrift_addr)
        })
    }

    pub fn owns(&self, workflow_id: &str) -> bool {
        !workflow_id.is_empty()
            && self.enabled.load(Ordering::Acquire)
            && (self.owns_workflow)(workflow_id)
    }

    pub fn eligible_timeout(&self, metadata: &MetadataMap) -> Option<Option<Duration>> {
        self.enabled
            .load(Ordering::Acquire)
            .then(|| eligible_timeout(metadata))
            .flatten()
    }

    pub fn accepts_body<M: Message>(&self, request: &M, client_limit: usize) -> bool {
        request.encoded_len()
            <= self
                .max_message_size
                .min(client_limit)
                .min(u32::MAX as usize)
    }

    pub async fn call<M: Method>(
        &self,
        mut request: Request<M>,
        client_limit: usize,
        timeout: Option<Duration>,
    ) -> Result<Response<M::Reply>, Status> {
        // Mirror tonic's default plaintext unary request headers. Callers still
        // construct their own metadata with the ordinary forwarding rules.
        let headers = request.metadata_mut();
        headers.insert(
            "te",
            tonic::metadata::MetadataValue::from_static("trailers"),
        );
        headers.insert(
            "content-type",
            tonic::metadata::MetadataValue::from_static("application/grpc"),
        );
        headers.insert(
            "user-agent",
            tonic::metadata::MetadataValue::from_static("tonic/0.12.3"),
        );
        let headers = inbound_headers(&headers.clone().into_headers());
        let caller = headers.get(caller_type::CALLER_TYPE_HEADER).cloned();
        self.hits[M::INDEX].fetch_add(1, Ordering::Relaxed);
        let work = caller_type::scope_from_header(
            caller.as_deref(),
            INBOUND_HEADERS.scope(headers, M::invoke(self.api.as_ref(), request)),
        );
        let reply = match timeout {
            Some(timeout) => tokio::time::timeout(timeout, work)
                .await
                .map_err(|_| Status::cancelled("Timeout expired"))?,
            None => work.await,
        }
        .map_err(wire_status)?;

        // The six handlers return an empty initial metadata map, and tonic
        // emits a fixed grpc-status trailer on success. Account for initial
        // headers if a handler adds metadata in the future.
        if !reply.metadata().is_empty() {
            let mut headers = reply.metadata().clone().into_headers();
            for name in [
                "te",
                "user-agent",
                "content-type",
                "grpc-message",
                "grpc-message-type",
                "grpc-status",
            ] {
                headers.remove(name);
            }
            headers.insert("content-type", "application/grpc".parse().unwrap());
            check_response_headers(&headers)?;
        }
        // A successful mutation may produce an oversized reply. Return the
        // same codec error without dispatching a second time.
        let len = reply.get_ref().encoded_len();
        for (verb, limit) in [
            ("encoded", self.max_message_size.min(u32::MAX as usize)),
            ("decoded", client_limit),
        ] {
            if len > limit {
                return Err(Status::out_of_range(format!(
                    "Error, {verb} message length too large: found {len} bytes, the limit is: {limit} bytes"
                )));
            }
        }
        Ok(reply)
    }
}

fn field_size(name: &str, value_len: usize) -> usize {
    name.len() + value_len + 32
}

fn eligible_timeout(metadata: &MetadataMap) -> Option<Option<Duration>> {
    if metadata.keys().count() != metadata.len() {
        return None;
    }
    let mut size = 0;
    let mut timeout = None;
    for entry in metadata.iter() {
        let KeyAndValueRef::Ascii(key, value) = entry else {
            return None;
        };
        let text = value.to_str().ok()?;
        match key.as_str() {
            "grpc-timeout" => {
                let (digits, unit) = text.split_at(text.len().checked_sub(1)?);
                if digits.is_empty()
                    || digits.len() > 8
                    || !digits.bytes().all(|b| b.is_ascii_digit())
                {
                    return None;
                }
                let n = digits.parse::<u64>().ok()?;
                let duration = match unit {
                    "H" => Duration::from_secs(n * 3600),
                    "M" => Duration::from_secs(n * 60),
                    "S" => Duration::from_secs(n),
                    "m" => Duration::from_millis(n),
                    "u" => Duration::from_micros(n),
                    "n" => Duration::from_nanos(n),
                    _ => return None,
                };
                if duration < MIN_LOCAL_TIMEOUT {
                    return None;
                }
                timeout = Some(duration);
            }
            // The Frontend also forwards these two TChannel transport
            // headers as ordinary gRPC metadata.
            "as"
            | "cn"
            | "rpc-service"
            | "rpc-caller"
            | "rpc-encoding"
            | "cadence-caller-type"
            | "cadence-client-name"
            | "cadence-client-library-version"
            | "cadence-client-feature-version"
            | "cadence-client-feature-flags"
            | "content-type"
            | "te"
            | "user-agent" => {}
            _ => return None,
        }
        size += field_size(key.as_str(), text.len());
        if size > LOCAL_METADATA_BUDGET {
            return None;
        }
    }
    Some(timeout)
}

fn check_response_headers(headers: &axum::http::HeaderMap) -> Result<(), Status> {
    let size = field_size(":status", 3)
        + if headers.contains_key("date") {
            0
        } else {
            field_size("date", 29)
        }
        + headers
            .iter()
            .map(|(name, value)| field_size(name.as_str(), value.len()))
            .sum::<usize>();
    if size >= HTTP2_HEADER_LIMIT {
        // The h2 client resets a stream with oversized initial headers, and
        // tonic maps that Hyper HTTP/2 error to Internal. History ran once.
        return Err(Status::internal("h2 protocol error: http2 error"));
    }
    Ok(())
}

fn wire_status(status: Status) -> Status {
    // Generated unary handlers send errors in trailers-only responses. Use
    // tonic's encoder to account for percent escaping and binary base64.
    let mut response = status.clone().into_http();
    // The tonic router (axum 0.7) adds content-length for this empty body.
    response
        .headers_mut()
        .entry("content-length")
        .or_insert(axum::http::HeaderValue::from_static("0"));
    match check_response_headers(response.headers()) {
        Ok(()) => status,
        Err(error) => error,
    }
}

pub fn inbound_headers(
    headers: &axum::http::HeaderMap,
) -> std::collections::HashMap<String, String> {
    headers
        .iter()
        .filter_map(|(name, value)| {
            Some((name.as_str().to_owned(), value.to_str().ok()?.to_owned()))
        })
        .collect()
}

#[async_trait::async_trait]
pub trait Method: Message + Sized + Send + 'static {
    type Reply: Message + Send;
    const INDEX: usize;

    async fn invoke(
        api: &dyn HistoryApi,
        request: Request<Self>,
    ) -> Result<Response<Self::Reply>, Status>;
}

macro_rules! local_methods {
    ($( $index:literal, $name:literal, $method:ident, $request:ident, $reply:ident; )+) => {
        const METHODS: &[&str] = &[$($name,)+];

        $(
            #[async_trait::async_trait]
            impl Method for history::$request {
                type Reply = history::$reply;
                const INDEX: usize = $index;

                async fn invoke(
                    api: &dyn HistoryApi,
                    request: Request<Self>,
                ) -> Result<Response<Self::Reply>, Status> {
                    api.$method(request).await
                }
            }
        )+
    };
}

local_methods! {
    0, "StartWorkflowExecution", start_workflow_execution, StartWorkflowExecutionRequest, StartWorkflowExecutionResponse;
    1, "RespondDecisionTaskCompleted", respond_decision_task_completed, RespondDecisionTaskCompletedRequest, RespondDecisionTaskCompletedResponse;
    2, "RespondActivityTaskCompleted", respond_activity_task_completed, RespondActivityTaskCompletedRequest, RespondActivityTaskCompletedResponse;
    3, "PollMutableState", poll_mutable_state, PollMutableStateRequest, PollMutableStateResponse;
    4, "RecordDecisionTaskStarted", record_decision_task_started, RecordDecisionTaskStartedRequest, RecordDecisionTaskStartedResponse;
    5, "RecordActivityTaskStarted", record_activity_task_started, RecordActivityTaskStartedRequest, RecordActivityTaskStartedResponse;
}
