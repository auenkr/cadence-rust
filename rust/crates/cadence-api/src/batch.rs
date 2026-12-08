//! Typed batch operation as serialized in Go system workflow inputs.

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct BatchOperation {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub operation_type: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub terminate_batch_operation: Option<TerminateBatchOperation>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cancel_batch_operation: Option<CancelBatchOperation>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub signal_batch_operation: Option<SignalBatchOperation>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replicate_batch_operation: Option<ReplicateBatchOperation>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub refresh_batch_operation: Option<RefreshBatchOperation>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct TerminateBatchOperation {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub terminate_children: Option<bool>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct CancelBatchOperation {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cancel_children: Option<bool>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct SignalBatchOperation {
    #[serde(skip_serializing_if = "String::is_empty")]
    pub signal_name: String,
    #[serde(
        skip_serializing_if = "Option::is_none",
        serialize_with = "crate::b64::serialize_opt_bytes",
        deserialize_with = "crate::b64::deserialize_opt_bytes"
    )]
    pub input: Option<Vec<u8>>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ReplicateBatchOperation {
    #[serde(skip_serializing_if = "String::is_empty")]
    pub source_cluster: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub target_cluster: String,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
pub struct RefreshBatchOperation {}

// ---------------------------------------------------------------------------
// Frontend BatchAPI wire types (Go `types.*BatchOperation*` in
// `go/common/types/batch_service.go`). Timestamps are Unix nanoseconds.
// ---------------------------------------------------------------------------

/// Go `types.BatchOperationType` values carried in `BatchOperation.operationType`.
pub const OPERATION_TYPE_TERMINATE: i32 = 1;
pub const OPERATION_TYPE_CANCEL: i32 = 2;
pub const OPERATION_TYPE_SIGNAL: i32 = 3;
pub const OPERATION_TYPE_REPLICATE: i32 = 4;
pub const OPERATION_TYPE_REFRESH: i32 = 5;

/// Go `types.BatchOperationState` (`iota`: Invalid, Running, Completed, Failed, Stopped).
pub const STATE_INVALID: i32 = 0;
pub const STATE_RUNNING: i32 = 1;
pub const STATE_COMPLETED: i32 = 2;
pub const STATE_FAILED: i32 = 3;
pub const STATE_STOPPED: i32 = 4;

fn is_zero_i32(v: &i32) -> bool {
    *v == 0
}

fn is_zero_i64(v: &i64) -> bool {
    *v == 0
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
#[serde(default)]
pub struct BatchOperationLimits {
    #[serde(rename = "rps", skip_serializing_if = "is_zero_i32")]
    pub rps: i32,
    #[serde(rename = "concurrency", skip_serializing_if = "is_zero_i32")]
    pub concurrency: i32,
    #[serde(rename = "pageSize", skip_serializing_if = "is_zero_i32")]
    pub page_size: i32,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
#[serde(default)]
pub struct BatchOperationProgress {
    #[serde(rename = "totalEstimate", skip_serializing_if = "is_zero_i64")]
    pub total_estimate: i64,
    #[serde(rename = "successCount", skip_serializing_if = "is_zero_i64")]
    pub success_count: i64,
    #[serde(rename = "errorCount", skip_serializing_if = "is_zero_i64")]
    pub error_count: i64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
#[serde(default)]
pub struct BatchOperationListEntry {
    #[serde(rename = "batchID", skip_serializing_if = "String::is_empty")]
    pub batch_id: String,
    #[serde(rename = "state", skip_serializing_if = "is_zero_i32")]
    pub state: i32,
    #[serde(rename = "startedBy", skip_serializing_if = "String::is_empty")]
    pub started_by: String,
    #[serde(rename = "startTime", skip_serializing_if = "Option::is_none")]
    pub start_time: Option<i64>,
    #[serde(rename = "closeTime", skip_serializing_if = "Option::is_none")]
    pub close_time: Option<i64>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
#[serde(default)]
pub struct StartBatchOperationRequest {
    #[serde(rename = "domain", skip_serializing_if = "String::is_empty")]
    pub domain: String,
    #[serde(rename = "batchID", skip_serializing_if = "String::is_empty")]
    pub batch_id: String,
    #[serde(rename = "query", skip_serializing_if = "String::is_empty")]
    pub query: String,
    #[serde(rename = "operation", skip_serializing_if = "Option::is_none")]
    pub operation: Option<BatchOperation>,
    #[serde(rename = "reason", skip_serializing_if = "String::is_empty")]
    pub reason: String,
    #[serde(rename = "identity", skip_serializing_if = "String::is_empty")]
    pub identity: String,
    #[serde(rename = "limits", skip_serializing_if = "Option::is_none")]
    pub limits: Option<BatchOperationLimits>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
#[serde(default)]
pub struct StartBatchOperationResponse {
    #[serde(rename = "batchID", skip_serializing_if = "String::is_empty")]
    pub batch_id: String,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
#[serde(default)]
pub struct DescribeBatchOperationRequest {
    #[serde(rename = "domain", skip_serializing_if = "String::is_empty")]
    pub domain: String,
    #[serde(rename = "batchID", skip_serializing_if = "String::is_empty")]
    pub batch_id: String,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
#[serde(default)]
pub struct DescribeBatchOperationResponse {
    #[serde(rename = "operation", skip_serializing_if = "Option::is_none")]
    pub operation: Option<BatchOperation>,
    #[serde(rename = "query", skip_serializing_if = "String::is_empty")]
    pub query: String,
    #[serde(rename = "reason", skip_serializing_if = "String::is_empty")]
    pub reason: String,
    #[serde(rename = "state", skip_serializing_if = "is_zero_i32")]
    pub state: i32,
    #[serde(rename = "progress", skip_serializing_if = "Option::is_none")]
    pub progress: Option<BatchOperationProgress>,
    #[serde(rename = "limits", skip_serializing_if = "Option::is_none")]
    pub limits: Option<BatchOperationLimits>,
    #[serde(rename = "startedBy", skip_serializing_if = "String::is_empty")]
    pub started_by: String,
    #[serde(rename = "startTime", skip_serializing_if = "Option::is_none")]
    pub start_time: Option<i64>,
    #[serde(rename = "closeTime", skip_serializing_if = "Option::is_none")]
    pub close_time: Option<i64>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
#[serde(default)]
pub struct ListBatchOperationsRequest {
    #[serde(rename = "domain", skip_serializing_if = "String::is_empty")]
    pub domain: String,
    #[serde(rename = "state", skip_serializing_if = "is_zero_i32")]
    pub state: i32,
    #[serde(rename = "pageSize", skip_serializing_if = "is_zero_i32")]
    pub page_size: i32,
    #[serde(
        rename = "nextPageToken",
        skip_serializing_if = "Vec::is_empty",
        serialize_with = "crate::b64::serialize_bytes",
        deserialize_with = "crate::b64::deserialize_bytes"
    )]
    pub next_page_token: Vec<u8>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
#[serde(default)]
pub struct ListBatchOperationsResponse {
    #[serde(rename = "batchOperations", skip_serializing_if = "Vec::is_empty")]
    pub batch_operations: Vec<BatchOperationListEntry>,
    #[serde(
        rename = "nextPageToken",
        skip_serializing_if = "Vec::is_empty",
        serialize_with = "crate::b64::serialize_bytes",
        deserialize_with = "crate::b64::deserialize_bytes"
    )]
    pub next_page_token: Vec<u8>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
#[serde(default)]
pub struct StopBatchOperationRequest {
    #[serde(rename = "domain", skip_serializing_if = "String::is_empty")]
    pub domain: String,
    #[serde(rename = "batchID", skip_serializing_if = "String::is_empty")]
    pub batch_id: String,
    #[serde(rename = "reason", skip_serializing_if = "String::is_empty")]
    pub reason: String,
    #[serde(rename = "identity", skip_serializing_if = "String::is_empty")]
    pub identity: String,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
pub struct StopBatchOperationResponse {}

#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
#[serde(default)]
pub struct UpdateBatchOperationRequest {
    #[serde(rename = "domain", skip_serializing_if = "String::is_empty")]
    pub domain: String,
    #[serde(rename = "batchID", skip_serializing_if = "String::is_empty")]
    pub batch_id: String,
    #[serde(rename = "rps", skip_serializing_if = "is_zero_i32")]
    pub rps: i32,
    #[serde(rename = "concurrency", skip_serializing_if = "is_zero_i32")]
    pub concurrency: i32,
    #[serde(rename = "identity", skip_serializing_if = "String::is_empty")]
    pub identity: String,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
pub struct UpdateBatchOperationResponse {}
