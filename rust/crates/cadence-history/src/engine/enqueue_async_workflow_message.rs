//! Enqueue admission before the shard allocator and persistence manager.
use super::deps::{HResult, HistoryError};
use super::types::EnqueueAsyncWorkflowMessageRequest;
use crate::shard_context::ShardContext;
use cadence_api::enums::EncodingType;
use cadence_common::go_string::GoString;
use cadence_persistence::async_workflow_queue::{AsyncWorkflowQueueManager, EnqueueRequest};

pub(crate) async fn enqueue_async_workflow_message(
    shard: &ShardContext,
    expected_shard: i32,
    request: &EnqueueAsyncWorkflowMessageRequest,
    manager: &AsyncWorkflowQueueManager,
) -> HResult<i64> {
    let shard_id = shard.shard_id();
    if request.shard_id != shard_id {
        return Err(HistoryError::bad_request(format!(
            "request shard {} does not match shard {shard_id}",
            request.shard_id
        )));
    }
    if expected_shard != shard_id {
        let workflow = GoString::from(request.workflow_id.as_str()).go_quoted_string();
        return Err(HistoryError::bad_request(format!(
            "workflow {workflow} belongs to shard {expected_shard}, not shard {shard_id}"
        )));
    }
    let payload = request
        .payload
        .as_ref()
        .filter(|payload| !payload.data.is_empty())
        .ok_or_else(|| HistoryError::bad_request("payload is required"))?;
    if payload.encoding_type != Some(EncodingType::ThriftRW) {
        return Err(HistoryError::bad_request(
            "payload encoding must be ThriftRW",
        ));
    }
    let request_type = request
        .request_type
        .ok_or_else(|| HistoryError::bad_request("request type is required"))?;
    let source_cluster = shard.current_cluster_name();
    shard
        .enqueue_async_workflow_message(
            EnqueueRequest {
                shard_id,
                source_cluster: &source_cluster,
                message_id: 0,
                range_id: 0,
                domain_name: &request.domain_name,
                workflow_id: &request.workflow_id,
                request_id: &request.request_id,
                request_type,
                payload: &payload.data,
                payload_encoding: "thriftrw",
            },
            manager,
        )
        .await
}
