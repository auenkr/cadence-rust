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
