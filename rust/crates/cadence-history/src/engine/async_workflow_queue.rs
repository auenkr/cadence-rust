//! Go History engine validation for EnqueueAsyncWorkflowMessage.

use std::sync::Arc;

use cadence_common::go_string::GoString;
use cadence_persistence::async_workflow_queue::{
    AsyncWorkflowRequestType, EnqueueRequest, UnsupportedAsyncWorkflowQueueStore,
};
use cadence_persistence::sqlblobs::Encoding;
use cadence_proto::{api, history};

use crate::engine::deps::{HResult, HistoryError};
use crate::shard_context::ShardContext;

pub(crate) async fn enqueue(
    shard: &Arc<ShardContext>,
    expected_shard_id: u32,
    source_cluster: &str,
    request: &history::EnqueueAsyncWorkflowMessageRequest,
) -> HResult<i64> {
    let shard_id = shard.shard_id();
    if request.shard_id != shard_id {
        return Err(HistoryError::bad_request(format!(
            "request shard {} does not match shard {shard_id}",
            request.shard_id
        )));
    }
    if expected_shard_id != shard_id as u32 {
        let workflow = GoString::from(request.workflow_id.as_str()).go_quoted_string();
        return Err(HistoryError::bad_request(format!(
            "workflow {workflow} belongs to shard {expected_shard_id}, not shard {shard_id}"
        )));
    }
    let payload = request
        .payload
        .as_ref()
        .filter(|blob| !blob.data.is_empty())
        .ok_or_else(|| HistoryError::bad_request("payload is required"))?;
    if payload.encoding_type != api::EncodingType::Thriftrw as i32 {
        return Err(HistoryError::bad_request("payload encoding must be ThriftRW"));
    }
    // The Go proto mapper maps INVALID and unrecognized values to nil.
    let request_type = match history::AsyncWorkflowRequestType::try_from(request.request_type) {
        Ok(history::AsyncWorkflowRequestType::StartWorkflowExecution) => {
            AsyncWorkflowRequestType::StartWorkflow
        }
        Ok(history::AsyncWorkflowRequestType::SignalWithStartWorkflowExecution) => {
            AsyncWorkflowRequestType::SignalWithStartWorkflow
        }
        _ => return Err(HistoryError::bad_request("request type is required")),
    };
    shard
        .enqueue_async_workflow_message(
            &UnsupportedAsyncWorkflowQueueStore,
            EnqueueRequest {
                shard_id,
                source_cluster,
                message_id: 0,
                range_id: 0,
                domain_name: &request.domain_name,
                workflow_id: &request.workflow_id,
                request_id: &request.request_id,
                request_type,
                payload: &payload.data,
                payload_encoding: Encoding::ThriftRW.as_str(),
            },
        )
        .await
}
