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
use tonic::{Request, Response, Status};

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

    pub fn accepts<M: Message>(&self, request: &M, client_limit: usize) -> bool {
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
        for key in ["grpc-message", "grpc-message-type", "grpc-status"] {
            headers.remove(key);
        }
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
                .map_err(|_| Status::cancelled("Timeout expired"))??,
            None => work.await?,
        };
        // A successful mutation may produce an oversized reply. Return the
        // same codec error without dispatching a second time.
        let len = reply.get_ref().encoded_len();
        for (verb, limit) in [
            ("encoded", self.max_message_size),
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
