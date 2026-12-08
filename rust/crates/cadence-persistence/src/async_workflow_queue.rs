//! The enqueue side of the async workflow queue manager and its pinned stores.

use async_trait::async_trait;
use std::time::SystemTime;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AsyncWorkflowRequestType {
    StartWorkflow = 0,
    SignalWithStartWorkflow = 1,
}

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

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum EnqueueError {
    #[error("{0}")]
    BadRequest(String),
    #[error("{0}")]
    ShardOwnershipLost(String),
    #[error("async workflow queue persistence is not implemented")]
    Unsupported,
}

#[async_trait]
pub trait AsyncWorkflowQueueStore: Send + Sync {
    async fn enqueue(
        &self,
        request: &EnqueueRequest<'_>,
        current_timestamp: SystemTime,
    ) -> Result<(), EnqueueError>;
}

/// Both the SQL and Cassandra factories in the pinned Go server use this store.
pub struct UnsupportedAsyncWorkflowQueueStore;

#[async_trait]
impl AsyncWorkflowQueueStore for UnsupportedAsyncWorkflowQueueStore {
    async fn enqueue(
        &self,
        _request: &EnqueueRequest<'_>,
        _current_timestamp: SystemTime,
    ) -> Result<(), EnqueueError> {
        Err(EnqueueError::Unsupported)
    }
}

/// Go validates in the manager after shard allocation. The request type is
/// already restricted to the two values the manager accepts.
pub async fn enqueue(
    store: &dyn AsyncWorkflowQueueStore,
    request: &EnqueueRequest<'_>,
) -> Result<(), EnqueueError> {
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
    for (name, empty) in [
        ("DomainName", request.domain_name.is_empty()),
        ("WorkflowID", request.workflow_id.is_empty()),
        ("RequestID", request.request_id.is_empty()),
        ("Payload", request.payload.is_empty()),
        ("PayloadEncoding", request.payload_encoding.is_empty()),
    ] {
        if empty {
            return Err(EnqueueError::BadRequest(format!("{name} must not be empty")));
        }
    }
    store.enqueue(request, SystemTime::now()).await
}
