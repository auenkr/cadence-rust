//! Enqueue side of the pinned Go async workflow queue persistence contract.
use crate::rate_limited::PersistenceLimiter;
use async_trait::async_trait;
use std::sync::Arc;
use std::time::SystemTime;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AsyncWorkflowRequestType {
    StartWorkflow = 0,
    SignalWithStartWorkflow = 1,
}

#[derive(Debug, PartialEq, Eq)]
pub struct EnqueueRequest<'a> {
    pub shard_id: i32,
    pub source_cluster: &'a str,
    pub message_id: i64,
    pub range_id: i64,
    pub domain_name: &'a str,
    pub workflow_id: &'a str,
    pub request_id: &'a str,
    pub request_type: AsyncWorkflowRequestType,
    pub payload: &'a [u8],
    pub payload_encoding: &'a str,
}

#[derive(Debug, thiserror::Error)]
pub enum EnqueueError {
    #[error("{0}")]
    BadRequest(String),
    #[error("{}", crate::rate_limited::PERSISTENCE_LIMIT_EXCEEDED)]
    RateLimited,
    #[error("async workflow queue persistence is not implemented")]
    Unsupported,
    #[error("{0}")]
    ShardOwnershipLost(String),
}

#[async_trait]
pub trait AsyncWorkflowQueueStore: Send + Sync {
    async fn enqueue(
        &self,
        request: &EnqueueRequest<'_>,
        now: SystemTime,
    ) -> Result<(), EnqueueError>;
}

/// Both execution-store factories at the Go pin install this placeholder.
pub struct UnsupportedAsyncWorkflowQueueStore;

#[async_trait]
impl AsyncWorkflowQueueStore for UnsupportedAsyncWorkflowQueueStore {
    async fn enqueue(&self, _: &EnqueueRequest<'_>, _: SystemTime) -> Result<(), EnqueueError> {
        Err(EnqueueError::Unsupported)
    }
}

pub struct AsyncWorkflowQueueManager {
    store: Arc<dyn AsyncWorkflowQueueStore>,
    limiter: Option<Arc<PersistenceLimiter>>,
}

impl AsyncWorkflowQueueManager {
    pub fn new(
        store: Arc<dyn AsyncWorkflowQueueStore>,
        limiter: Option<Arc<PersistenceLimiter>>,
    ) -> Self {
        Self { store, limiter }
    }

    pub async fn enqueue(&self, request: &EnqueueRequest<'_>) -> Result<(), EnqueueError> {
        if self
            .limiter
            .as_ref()
            .is_some_and(|limiter| !limiter.allow())
        {
            return Err(EnqueueError::RateLimited);
        }

        if request.shard_id < 0 {
            return Err(EnqueueError::BadRequest(format!(
                "ShardID must be non-negative, got {}",
                request.shard_id
            )));
        }
        if request.source_cluster.is_empty() {
            return Err(EnqueueError::BadRequest(
                "SourceCluster must not be empty".into(),
            ));
        }
        if request.message_id <= 0 {
            return Err(EnqueueError::BadRequest(format!(
                "MessageID must be positive, got {}",
                request.message_id
            )));
        }
        for (field, empty) in [
            ("DomainName", request.domain_name.is_empty()),
            ("WorkflowID", request.workflow_id.is_empty()),
            ("RequestID", request.request_id.is_empty()),
            ("Payload", request.payload.is_empty()),
            ("PayloadEncoding", request.payload_encoding.is_empty()),
        ] {
            if empty {
                return Err(EnqueueError::BadRequest(format!(
                    "{field} must not be empty"
                )));
            }
        }
        self.store.enqueue(request, SystemTime::now()).await
    }
}
