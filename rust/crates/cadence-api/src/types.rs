//! Core Cadence API structs ported from `go/common/types/shared.go`.
//!
//! `serde` renames match the Go `json` tags exactly (note: Thrift-generated
//! Go tags mix `camelCase` and `PascalCase`; this is preserved here for
//! wire compatibility).

use serde::{Deserialize, Serialize};

use crate::enums::*;

// ---------------------------------------------------------------------------
// Primitive / identity types
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowExecution {
    #[serde(
        rename = "workflowId",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub workflow_id: String,
    #[serde(rename = "runId", default, skip_serializing_if = "String::is_empty")]
    pub run_id: String,
}

impl WorkflowExecution {
    #[must_use]
    pub fn new(workflow_id: impl Into<String>, run_id: impl Into<String>) -> Self {
        Self {
            workflow_id: workflow_id.into(),
            run_id: run_id.into(),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowType {
    #[serde(rename = "name", default, skip_serializing_if = "String::is_empty")]
    pub name: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivityType {
    #[serde(rename = "name", default, skip_serializing_if = "String::is_empty")]
    pub name: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskList {
    #[serde(rename = "name", default, skip_serializing_if = "String::is_empty")]
    pub name: String,
    #[serde(rename = "kind", default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<TaskListKind>,
    #[serde(rename = "baseName", default, skip_serializing_if = "String::is_empty")]
    pub base_name: String,
}

impl TaskList {
    #[must_use]
    pub fn kind_or_default(&self) -> TaskListKind {
        self.kind.unwrap_or(TaskListKind::Normal)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct TaskListMetadata {
    #[serde(
        rename = "maxTasksPerSecond",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub max_tasks_per_second: Option<f64>,
}

// ---------------------------------------------------------------------------
// Payload / blob types
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DataBlob {
    #[serde(
        rename = "EncodingType",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub encoding_type: Option<EncodingType>,
    #[serde(
        rename = "Data",
        default,
        skip_serializing_if = "Vec::is_empty",
        serialize_with = "crate::b64::serialize_bytes",
        deserialize_with = "crate::b64::deserialize_bytes"
    )]
    pub data: Vec<u8>,
    #[serde(
        rename = "Checksum",
        default,
        skip_serializing_if = "Vec::is_empty",
        serialize_with = "crate::b64::serialize_bytes",
        deserialize_with = "crate::b64::deserialize_bytes"
    )]
    pub checksum: Vec<u8>,
}

impl DataBlob {
    #[must_use]
    pub fn new(encoding_type: EncodingType, data: Vec<u8>) -> Self {
        Self {
            encoding_type: Some(encoding_type),
            data,
            checksum: Vec::new(),
        }
    }

    #[must_use]
    pub fn deep_copy(&self) -> Self {
        self.clone()
    }

    #[must_use]
    pub fn encoding_or_default(&self) -> EncodingType {
        self.encoding_type.unwrap_or_default()
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Header {
    #[serde(
        rename = "fields",
        default,
        skip_serializing_if = "Option::is_none",
        serialize_with = "crate::b64::serialize_b64_map",
        deserialize_with = "crate::b64::deserialize_b64_map"
    )]
    pub fields: Option<std::collections::HashMap<String, Vec<u8>>>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Memo {
    #[serde(
        rename = "fields",
        default,
        skip_serializing_if = "Option::is_none",
        serialize_with = "crate::b64::serialize_b64_map",
        deserialize_with = "crate::b64::deserialize_b64_map"
    )]
    pub fields: Option<std::collections::HashMap<String, Vec<u8>>>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SearchAttributes {
    #[serde(
        rename = "indexedFields",
        default,
        skip_serializing_if = "Option::is_none",
        serialize_with = "crate::b64::serialize_b64_map",
        deserialize_with = "crate::b64::deserialize_b64_map"
    )]
    pub indexed_fields: Option<std::collections::HashMap<String, Vec<u8>>>,
}

// ---------------------------------------------------------------------------
// Failure / retry
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FailureOptions {
    #[serde(
        rename = "failureCategory",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub failure_category: Option<FailureCategory>,
    #[serde(
        rename = "nextRetryIntervalSeconds",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub next_retry_interval_seconds: Option<i32>,
}

impl FailureOptions {
    /// Mirrors Go `GetFailureCategory`: nil/unspecified defaults to Standard.
    #[must_use]
    pub fn failure_category_or_default(&self) -> FailureCategory {
        self.failure_category.unwrap_or(FailureCategory::Standard)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct RetryPolicy {
    #[serde(rename = "initialIntervalInSeconds", default)]
    pub initial_interval_in_seconds: i32,
    #[serde(rename = "backoffCoefficient", default)]
    pub backoff_coefficient: f64,
    #[serde(rename = "maximumIntervalInSeconds", default)]
    pub maximum_interval_in_seconds: i32,
    #[serde(rename = "maximumAttempts", default)]
    pub maximum_attempts: i32,
    #[serde(
        rename = "nonRetriableErrorReasons",
        default,
        skip_serializing_if = "Vec::is_empty"
    )]
    pub non_retriable_error_reasons: Vec<String>,
    #[serde(rename = "expirationIntervalInSeconds", default)]
    pub expiration_interval_in_seconds: i32,
    #[serde(rename = "jitterCoefficient", default)]
    pub jitter_coefficient: f64,
}

impl RetryPolicy {
    #[must_use]
    pub fn is_retriable_reason(&self, reason: &str) -> bool {
        !self.non_retriable_error_reasons.iter().any(|r| r == reason)
    }
}

// ---------------------------------------------------------------------------
// Domain types
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BadBinaryInfo {
    #[serde(rename = "reason", default, skip_serializing_if = "String::is_empty")]
    pub reason: String,
    #[serde(rename = "operator", default, skip_serializing_if = "String::is_empty")]
    pub operator: String,
    #[serde(
        rename = "createdTimeNano",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub created_time_nano: Option<i64>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BadBinaries {
    #[serde(rename = "binaries", default, skip_serializing_if = "Option::is_none")]
    pub binaries: Option<std::collections::HashMap<String, Option<BadBinaryInfo>>>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DomainInfo {
    #[serde(rename = "name", default, skip_serializing_if = "String::is_empty")]
    pub name: String,
    #[serde(rename = "status", default, skip_serializing_if = "Option::is_none")]
    pub status: Option<DomainStatus>,
    #[serde(
        rename = "description",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub description: String,
    #[serde(
        rename = "ownerEmail",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub owner_email: String,
    #[serde(rename = "data", default, skip_serializing_if = "Option::is_none")]
    pub data: Option<std::collections::HashMap<String, String>>,
    #[serde(rename = "uuid", default, skip_serializing_if = "String::is_empty")]
    pub uuid: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DomainConfiguration {
    #[serde(rename = "workflowExecutionRetentionPeriodInDays", default)]
    pub workflow_execution_retention_period_in_days: i32,
    #[serde(rename = "emitMetric", default)]
    pub emit_metric: bool,
    #[serde(
        rename = "badBinaries",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub bad_binaries: Option<BadBinaries>,
    #[serde(
        rename = "isolationGroups",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub isolation_groups: Option<IsolationGroupConfiguration>,
    #[serde(
        rename = "asyncWorkflowConfig",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub async_workflow_config: Option<AsyncWorkflowConfiguration>,
    #[serde(
        rename = "historyArchivalStatus",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub history_archival_status: Option<ArchivalStatus>,
    #[serde(
        rename = "historyArchivalURI",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub history_archival_uri: String,
    #[serde(
        rename = "visibilityArchivalStatus",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub visibility_archival_status: Option<ArchivalStatus>,
    #[serde(
        rename = "visibilityArchivalURI",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub visibility_archival_uri: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterReplicationConfiguration {
    #[serde(
        rename = "clusterName",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub cluster_name: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActiveClusterInfo {
    #[serde(
        rename = "activeClusterName",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub active_cluster_name: String,
    #[serde(rename = "failoverVersion", default)]
    pub failover_version: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterAttributeScope {
    #[serde(
        rename = "clusterAttributes",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub cluster_attributes: Option<std::collections::HashMap<String, ActiveClusterInfo>>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActiveClusters {
    #[serde(
        rename = "activeClustersByRegion",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub active_clusters_by_region: Option<std::collections::HashMap<String, ActiveClusterInfo>>,
    #[serde(
        rename = "activeClustersByClusterAttribute",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub active_clusters_by_cluster_attribute:
        Option<std::collections::HashMap<String, ClusterAttributeScope>>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct IsolationGroupPartition {
    #[serde(rename = "name", default, skip_serializing_if = "String::is_empty")]
    pub name: String,
    #[serde(rename = "state", default, skip_serializing_if = "Option::is_none")]
    pub state: Option<crate::enums::IsolationGroupState>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct IsolationGroupConfiguration {
    #[serde(
        rename = "isolationGroups",
        default,
        skip_serializing_if = "Vec::is_empty"
    )]
    pub isolation_groups: Vec<IsolationGroupPartition>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AsyncWorkflowConfiguration {
    #[serde(rename = "enabled", default)]
    pub enabled: bool,
    #[serde(
        rename = "predefinedQueueName",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub predefined_queue_name: String,
    #[serde(
        rename = "queueType",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub queue_type: String,
    #[serde(
        rename = "queueConfig",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub queue_config: Option<DataBlob>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterAttribute {
    #[serde(rename = "scope", default, skip_serializing_if = "String::is_empty")]
    pub scope: String,
    #[serde(rename = "name", default, skip_serializing_if = "String::is_empty")]
    pub name: String,
}

/// shared.thrift `ActiveClusterSelectionPolicy`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActiveClusterSelectionPolicy {
    #[serde(
        rename = "clusterAttribute",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub cluster_attribute: Option<ClusterAttribute>,
}

/// shared.thrift `AutoConfigHint`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AutoConfigHint {
    #[serde(rename = "enableAutoConfig", default)]
    pub enable_auto_config: bool,
    #[serde(rename = "pollerWaitTimeInMs", default)]
    pub poller_wait_time_in_ms: i64,
}

/// shared.thrift `ResetPoints`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResetPoints {
    #[serde(rename = "points", default, skip_serializing_if = "Vec::is_empty")]
    pub points: Vec<ResetPointInfo>,
}

/// shared.thrift `ResetPointInfo`; times are Unix nanoseconds like Go.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResetPointInfo {
    #[serde(
        rename = "binaryChecksum",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub binary_checksum: String,
    #[serde(rename = "runId", default, skip_serializing_if = "String::is_empty")]
    pub run_id: String,
    #[serde(rename = "firstDecisionCompletedId", default)]
    pub first_decision_completed_id: i64,
    #[serde(
        rename = "createdTimeNano",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub created_time_nano: Option<i64>,
    #[serde(
        rename = "expiringTimeNano",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub expiring_time_nano: Option<i64>,
    #[serde(rename = "resettable", default)]
    pub resettable: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FailoverDomainRequest {
    #[serde(
        rename = "domainName",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub domain_name: String,
    #[serde(
        rename = "domainActiveClusterName",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub domain_active_cluster_name: Option<String>,
    #[serde(
        rename = "activeClusters",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub active_clusters: Option<ActiveClusters>,
    #[serde(rename = "reason", default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(
        rename = "failoverTimeoutInSeconds",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub failover_timeout_in_seconds: Option<i32>,
    #[serde(rename = "skipDestinationClusterCheck", default)]
    pub skip_destination_cluster_check: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FailoverDomainResponse {
    #[serde(
        rename = "domainInfo",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub domain_info: Option<DomainInfo>,
    #[serde(
        rename = "configuration",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub configuration: Option<DomainConfiguration>,
    #[serde(
        rename = "replicationConfiguration",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub replication_configuration: Option<DomainReplicationConfiguration>,
    #[serde(rename = "failoverVersion", default)]
    pub failover_version: i64,
    #[serde(rename = "isGlobalDomain", default)]
    pub is_global_domain: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterFailover {
    #[serde(
        rename = "fromCluster",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub from_cluster: Option<ActiveClusterInfo>,
    #[serde(rename = "toCluster", default, skip_serializing_if = "Option::is_none")]
    pub to_cluster: Option<ActiveClusterInfo>,
    #[serde(
        rename = "clusterAttribute",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub cluster_attribute: Option<ClusterAttribute>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FailoverEvent {
    #[serde(rename = "id", default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(
        rename = "createdTime",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub created_time: Option<i64>,
    #[serde(
        rename = "failoverType",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub failover_type: Option<crate::enums::FailoverType>,
    #[serde(
        rename = "clusterFailovers",
        default,
        skip_serializing_if = "Vec::is_empty"
    )]
    pub cluster_failovers: Vec<ClusterFailover>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PaginationOptions {
    #[serde(rename = "pageSize", default, skip_serializing_if = "Option::is_none")]
    pub page_size: Option<i32>,
    #[serde(
        rename = "nextPageToken",
        default,
        skip_serializing_if = "Vec::is_empty",
        serialize_with = "crate::b64::serialize_bytes",
        deserialize_with = "crate::b64::deserialize_bytes"
    )]
    pub next_page_token: Vec<u8>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListFailoverHistoryRequestFilters {
    #[serde(rename = "domainId", default, skip_serializing_if = "String::is_empty")]
    pub domain_id: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListFailoverHistoryRequest {
    #[serde(rename = "filters", default, skip_serializing_if = "Option::is_none")]
    pub filters: Option<ListFailoverHistoryRequestFilters>,
    #[serde(
        rename = "pagination",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub pagination: Option<PaginationOptions>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListFailoverHistoryResponse {
    #[serde(
        rename = "failoverEvents",
        default,
        skip_serializing_if = "Vec::is_empty"
    )]
    pub failover_events: Vec<FailoverEvent>,
    #[serde(
        rename = "nextPageToken",
        default,
        skip_serializing_if = "Vec::is_empty",
        serialize_with = "crate::b64::serialize_bytes",
        deserialize_with = "crate::b64::deserialize_bytes"
    )]
    pub next_page_token: Vec<u8>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DomainReplicationConfiguration {
    #[serde(
        rename = "activeClusterName",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub active_cluster_name: String,
    #[serde(rename = "clusters", default, skip_serializing_if = "Vec::is_empty")]
    pub clusters: Vec<ClusterReplicationConfiguration>,
    #[serde(
        rename = "activeClusters",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub active_clusters: Option<ActiveClusters>,
}

/// Domain replication payload carried by Go's `ReplicationTask` queue.
/// These fields mirror `go/common/types/replicator.go`; queue persistence
/// encodes the enclosing task with ThriftRW rather than JSON.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DomainTaskAttributes {
    #[serde(
        rename = "domainOperation",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub domain_operation: Option<crate::enums::DomainOperation>,
    #[serde(rename = "id", default, skip_serializing_if = "String::is_empty")]
    pub id: String,
    #[serde(rename = "info", default, skip_serializing_if = "Option::is_none")]
    pub info: Option<DomainInfo>,
    #[serde(rename = "config", default, skip_serializing_if = "Option::is_none")]
    pub config: Option<DomainConfiguration>,
    #[serde(
        rename = "replicationConfig",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub replication_config: Option<DomainReplicationConfiguration>,
    #[serde(rename = "configVersion", default, skip_serializing_if = "is_zero_i64")]
    pub config_version: i64,
    #[serde(
        rename = "failoverVersion",
        default,
        skip_serializing_if = "is_zero_i64"
    )]
    pub failover_version: i64,
    #[serde(
        rename = "previousFailoverVersion",
        default,
        skip_serializing_if = "is_zero_i64"
    )]
    pub previous_failover_version: i64,
}

/// Payload alternatives carried by the pinned replicator.thrift envelope.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicationTask {
    #[serde(rename = "taskType", default, skip_serializing_if = "Option::is_none")]
    pub task_type: Option<crate::enums::ReplicationTaskType>,
    #[serde(
        rename = "sourceTaskId",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub source_task_id: Option<i64>,
    #[serde(
        rename = "domainTaskAttributes",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub domain_task_attributes: Option<DomainTaskAttributes>,
    #[serde(
        rename = "syncShardStatusTaskAttributes",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub sync_shard_status_task_attributes: Option<SyncShardStatusTaskAttributes>,
    #[serde(
        rename = "syncActivityTaskAttributes",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub sync_activity_task_attributes: Option<SyncActivityTaskAttributes>,
    #[serde(
        rename = "historyTaskV2Attributes",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub history_task_v2_attributes: Option<HistoryTaskV2Attributes>,
    #[serde(
        rename = "failoverMarkerAttributes",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub failover_marker_attributes: Option<FailoverMarkerAttributes>,
    #[serde(
        rename = "semaphoreMetadataTaskAttributes",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub semaphore_metadata_task_attributes: Option<SemaphoreMetadataTaskAttributes>,
    #[serde(
        rename = "workflowPreparingEndedTaskAttributes",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub workflow_preparing_ended_task_attributes: Option<WorkflowPreparingEndedTaskAttributes>,
    #[serde(
        rename = "creationTime",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub creation_time: Option<i64>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SemaphoreMetadataTaskAttributes {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub domain_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub semaphore_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capacity: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bucket_capacity: Option<i32>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowPreparingEndedTaskAttributes {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub domain_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version_history: Option<VersionHistory>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncShardStatusTaskAttributes {
    #[serde(
        rename = "sourceCluster",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub source_cluster: Option<String>,
    #[serde(rename = "shardId", default, skip_serializing_if = "Option::is_none")]
    pub shard_id: Option<i64>,
    #[serde(rename = "timestamp", default, skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<i64>,
}
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncActivityTaskAttributes {
    #[serde(rename = "domainId", default, skip_serializing_if = "Option::is_none")]
    pub domain_id: Option<String>,
    #[serde(
        rename = "workflowId",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub workflow_id: Option<String>,
    #[serde(rename = "runId", default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(rename = "version", default, skip_serializing_if = "Option::is_none")]
    pub version: Option<i64>,
    #[serde(
        rename = "scheduledId",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub scheduled_id: Option<i64>,
    #[serde(
        rename = "scheduledTime",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub scheduled_time: Option<i64>,
    #[serde(rename = "startedId", default, skip_serializing_if = "Option::is_none")]
    pub started_id: Option<i64>,
    #[serde(
        rename = "startedTime",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub started_time: Option<i64>,
    #[serde(
        rename = "lastHeartbeatTime",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub last_heartbeat_time: Option<i64>,
    #[serde(
        rename = "details",
        default,
        skip_serializing_if = "Option::is_none",
        serialize_with = "crate::b64::serialize_opt_bytes",
        deserialize_with = "crate::b64::deserialize_opt_bytes"
    )]
    pub details: Option<Vec<u8>>,
    #[serde(rename = "attempt", default, skip_serializing_if = "Option::is_none")]
    pub attempt: Option<i32>,
    #[serde(
        rename = "lastFailureReason",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub last_failure_reason: Option<String>,
    #[serde(
        rename = "lastWorkerIdentity",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub last_worker_identity: Option<String>,
    #[serde(
        rename = "lastFailureDetails",
        default,
        skip_serializing_if = "Option::is_none",
        serialize_with = "crate::b64::serialize_opt_bytes",
        deserialize_with = "crate::b64::deserialize_opt_bytes"
    )]
    pub last_failure_details: Option<Vec<u8>>,
    #[serde(
        rename = "lastFailureOptions",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub last_failure_options: Option<FailureOptions>,
    #[serde(
        rename = "versionHistory",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub version_history: Option<VersionHistory>,
}
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HistoryTaskV2Attributes {
    #[serde(rename = "taskId", default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<i64>,
    #[serde(rename = "domainId", default, skip_serializing_if = "Option::is_none")]
    pub domain_id: Option<String>,
    #[serde(
        rename = "workflowId",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub workflow_id: Option<String>,
    #[serde(rename = "runId", default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(
        rename = "versionHistoryItems",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub version_history_items: Option<Vec<VersionHistoryItem>>,
    #[serde(rename = "events", default, skip_serializing_if = "Option::is_none")]
    pub events: Option<DataBlob>,
    #[serde(
        rename = "newRunEvents",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub new_run_events: Option<DataBlob>,
}
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FailoverMarkerAttributes {
    #[serde(rename = "domainId", default, skip_serializing_if = "Option::is_none")]
    pub domain_id: Option<String>,
    #[serde(
        rename = "failoverVersion",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub failover_version: Option<i64>,
    #[serde(
        rename = "creationTime",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub creation_time: Option<i64>,
}

// ---------------------------------------------------------------------------
// History types
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HistoryBranchRange {
    #[serde(rename = "branchID", default, skip_serializing_if = "String::is_empty")]
    pub branch_id: String,
    #[serde(rename = "beginNodeID", default)]
    pub begin_node_id: i64,
    #[serde(rename = "endNodeID", default)]
    pub end_node_id: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HistoryBranch {
    #[serde(rename = "treeID", default, skip_serializing_if = "String::is_empty")]
    pub tree_id: String,
    #[serde(rename = "branchID", default, skip_serializing_if = "String::is_empty")]
    pub branch_id: String,
    #[serde(rename = "ancestors", default, skip_serializing_if = "Vec::is_empty")]
    pub ancestors: Vec<HistoryBranchRange>,
}

fn is_zero_i64(value: &i64) -> bool {
    *value == 0
}
fn is_zero_i32(value: &i32) -> bool {
    *value == 0
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionHistoryItem {
    #[serde(rename = "eventID", default, skip_serializing_if = "is_zero_i64")]
    pub event_id: i64,
    #[serde(rename = "version", default, skip_serializing_if = "is_zero_i64")]
    pub version: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionHistory {
    #[serde(
        rename = "branchToken",
        default,
        skip_serializing_if = "Vec::is_empty",
        serialize_with = "crate::b64::serialize_bytes",
        deserialize_with = "crate::b64::deserialize_bytes"
    )]
    pub branch_token: Vec<u8>,
    #[serde(rename = "items", default, skip_serializing_if = "Vec::is_empty")]
    pub items: Vec<VersionHistoryItem>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionHistories {
    #[serde(
        rename = "currentVersionHistoryIndex",
        default,
        skip_serializing_if = "is_zero_i32"
    )]
    pub current_version_history_index: i32,
    #[serde(rename = "histories", default, skip_serializing_if = "Vec::is_empty")]
    pub histories: Vec<VersionHistory>,
}

// ---------------------------------------------------------------------------
// Poll / task types
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StickyExecutionAttributes {
    #[serde(
        rename = "workerTaskList",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub worker_task_list: Option<TaskList>,
    #[serde(
        rename = "scheduleToStartTimeoutSeconds",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub schedule_to_start_timeout_seconds: Option<i32>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct PollerInfo {
    #[serde(rename = "identity", default, skip_serializing_if = "String::is_empty")]
    pub identity: String,
    #[serde(
        rename = "lastAccessTime",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub last_access_time: Option<i64>,
    #[serde(rename = "ratePerSecond", default)]
    pub rate_per_second: f64,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct TaskListStatus {
    #[serde(rename = "backlogCountHint", default)]
    pub backlog_count_hint: i64,
    #[serde(rename = "readLevel", default)]
    pub read_level: i64,
    #[serde(rename = "ackLevel", default)]
    pub ack_level: i64,
    #[serde(rename = "ratePerSecond", default)]
    pub rate_per_second: f64,
    #[serde(
        rename = "taskIDBlock",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub task_id_block: Option<TaskIDBlock>,
    #[serde(rename = "newTasksPerSecond", default)]
    pub new_tasks_per_second: f64,
    #[serde(rename = "empty", default)]
    pub empty: bool,
    #[serde(
        rename = "isolationGroupMetrics",
        default,
        skip_serializing_if = "std::collections::HashMap::is_empty"
    )]
    pub isolation_group_metrics: std::collections::HashMap<String, IsolationGroupMetrics>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct IsolationGroupMetrics {
    #[serde(rename = "newTasksPerSecond", default)]
    pub new_tasks_per_second: f64,
    #[serde(rename = "pollerCount", default)]
    pub poller_count: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskIDBlock {
    #[serde(rename = "startID", default)]
    pub start_id: i64,
    #[serde(rename = "endID", default)]
    pub end_id: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SupportedClientVersions {
    #[serde(rename = "goSdk", default, skip_serializing_if = "String::is_empty")]
    pub go_sdk: String,
    #[serde(rename = "javaSdk", default, skip_serializing_if = "String::is_empty")]
    pub java_sdk: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerVersionInfo {
    #[serde(rename = "impl", default, skip_serializing_if = "String::is_empty")]
    pub impl_: String,
    #[serde(
        rename = "featureVersion",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub feature_version: String,
}

// ---------------------------------------------------------------------------
// Request / response types (most-used surface)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct StartWorkflowExecutionRequest {
    #[serde(rename = "domain", default, skip_serializing_if = "String::is_empty")]
    pub domain: String,
    #[serde(
        rename = "workflowId",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub workflow_id: String,
    #[serde(
        rename = "workflowType",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub workflow_type: Option<WorkflowType>,
    #[serde(rename = "taskList", default, skip_serializing_if = "Option::is_none")]
    pub task_list: Option<TaskList>,
    #[serde(
        rename = "input",
        default,
        skip_serializing_if = "Vec::is_empty",
        serialize_with = "crate::b64::serialize_bytes",
        deserialize_with = "crate::b64::deserialize_bytes"
    )]
    pub input: Vec<u8>,
    #[serde(
        rename = "executionStartToCloseTimeoutSeconds",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub execution_start_to_close_timeout_seconds: Option<i32>,
    #[serde(
        rename = "taskStartToCloseTimeoutSeconds",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub task_start_to_close_timeout_seconds: Option<i32>,
    #[serde(rename = "identity", default, skip_serializing_if = "String::is_empty")]
    pub identity: String,
    #[serde(
        rename = "requestId",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub request_id: String,
    #[serde(
        rename = "workflowIdReusePolicy",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub workflow_id_reuse_policy: Option<WorkflowIDReusePolicy>,
    #[serde(
        rename = "retryPolicy",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub retry_policy: Option<RetryPolicy>,
    #[serde(
        rename = "cronSchedule",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub cron_schedule: String,
    #[serde(rename = "memo", default, skip_serializing_if = "Option::is_none")]
    pub memo: Option<Memo>,
    #[serde(
        rename = "searchAttributes",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub search_attributes: Option<SearchAttributes>,
    #[serde(rename = "header", default, skip_serializing_if = "Option::is_none")]
    pub header: Option<Header>,
    #[serde(
        rename = "cronOverlapPolicy",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub cron_overlap_policy: Option<CronOverlapPolicy>,
    #[serde(
        rename = "delayStartSeconds",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub delay_start_seconds: Option<i32>,
    #[serde(
        rename = "jitterStartSeconds",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub jitter_start_seconds: Option<i32>,
    #[serde(
        rename = "firstRunAtTimestamp",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub first_run_at_timestamp: Option<i64>,
    #[serde(
        rename = "activeClusterSelectionPolicy",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub active_cluster_selection_policy: Option<ActiveClusterSelectionPolicy>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StartWorkflowExecutionResponse {
    #[serde(rename = "runId", default, skip_serializing_if = "String::is_empty")]
    pub run_id: String,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct StartWorkflowExecutionAsyncRequest {
    #[serde(rename = "request", default, skip_serializing_if = "Option::is_none")]
    pub request: Option<StartWorkflowExecutionRequest>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StartWorkflowExecutionAsyncResponse {}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SignalWorkflowExecutionRequest {
    #[serde(rename = "domain", default, skip_serializing_if = "String::is_empty")]
    pub domain: String,
    #[serde(
        rename = "workflowExecution",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub workflow_execution: Option<WorkflowExecution>,
    #[serde(
        rename = "signalName",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub signal_name: String,
    #[serde(
        rename = "input",
        default,
        skip_serializing_if = "Vec::is_empty",
        serialize_with = "crate::b64::serialize_bytes",
        deserialize_with = "crate::b64::deserialize_bytes"
    )]
    pub input: Vec<u8>,
    #[serde(rename = "identity", default, skip_serializing_if = "String::is_empty")]
    pub identity: String,
    #[serde(
        rename = "requestId",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub request_id: String,
    #[serde(
        rename = "control",
        default,
        skip_serializing_if = "Vec::is_empty",
        serialize_with = "crate::b64::serialize_bytes",
        deserialize_with = "crate::b64::deserialize_bytes"
    )]
    pub control: Vec<u8>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestartWorkflowExecutionRequest {
    #[serde(rename = "domain", default, skip_serializing_if = "String::is_empty")]
    pub domain: String,
    #[serde(
        rename = "workflowExecution",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub workflow_execution: Option<WorkflowExecution>,
    #[serde(rename = "reason", default, skip_serializing_if = "String::is_empty")]
    pub reason: String,
    #[serde(rename = "identity", default, skip_serializing_if = "String::is_empty")]
    pub identity: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestartWorkflowExecutionResponse {
    #[serde(rename = "runId", default, skip_serializing_if = "String::is_empty")]
    pub run_id: String,
}

/// Go `types.ExportWorkflowExecutionRequest`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExportWorkflowExecutionRequest {
    #[serde(rename = "domain", default, skip_serializing_if = "String::is_empty")]
    pub domain: String,
    #[serde(rename = "execution", default, skip_serializing_if = "Option::is_none")]
    pub execution: Option<WorkflowExecution>,
    #[serde(rename = "pageSize", default, skip_serializing_if = "is_zero_i32")]
    pub page_size: i32,
    #[serde(
        rename = "nextPageToken",
        default,
        skip_serializing_if = "Vec::is_empty",
        serialize_with = "crate::b64::serialize_bytes",
        deserialize_with = "crate::b64::deserialize_bytes"
    )]
    pub next_page_token: Vec<u8>,
    #[serde(
        rename = "lastEventID",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub last_event_id: Option<i64>,
}

/// Go `types.ExportWorkflowExecutionResponse`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExportWorkflowExecutionResponse {
    #[serde(rename = "execution", default, skip_serializing_if = "Option::is_none")]
    pub execution: Option<WorkflowExecution>,
    #[serde(
        rename = "historyBatches",
        default,
        skip_serializing_if = "Vec::is_empty"
    )]
    pub history_batches: Vec<DataBlob>,
    #[serde(
        rename = "nextPageToken",
        default,
        skip_serializing_if = "Vec::is_empty",
        serialize_with = "crate::b64::serialize_bytes",
        deserialize_with = "crate::b64::deserialize_bytes"
    )]
    pub next_page_token: Vec<u8>,
    #[serde(rename = "version", default, skip_serializing_if = "is_zero_i32")]
    pub version: i32,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Semaphore {
    #[serde(
        rename = "semaphoreName",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub semaphore_name: String,
    #[serde(rename = "capacity", default)]
    pub capacity: i32,
    #[serde(rename = "bucketCapacity", default)]
    pub bucket_capacity: i32,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateSemaphoreRequest {
    #[serde(rename = "domain", default, skip_serializing_if = "String::is_empty")]
    pub domain: String,
    #[serde(
        rename = "semaphoreName",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub semaphore_name: String,
    #[serde(rename = "capacity", default)]
    pub capacity: i32,
    #[serde(rename = "bucketCapacity", default)]
    pub bucket_capacity: i32,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateSemaphoreResponse {
    #[serde(rename = "semaphore", default, skip_serializing_if = "Option::is_none")]
    pub semaphore: Option<Semaphore>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RefreshWorkflowTasksRequest {
    #[serde(rename = "domain", default, skip_serializing_if = "String::is_empty")]
    pub domain: String,
    #[serde(rename = "execution", default, skip_serializing_if = "Option::is_none")]
    pub execution: Option<WorkflowExecution>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiagnoseWorkflowExecutionRequest {
    #[serde(rename = "domain", default, skip_serializing_if = "String::is_empty")]
    pub domain: String,
    #[serde(
        rename = "workflowExecution",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub workflow_execution: Option<WorkflowExecution>,
    #[serde(rename = "identity", default, skip_serializing_if = "String::is_empty")]
    pub identity: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiagnoseWorkflowExecutionResponse {
    #[serde(rename = "domain", default, skip_serializing_if = "String::is_empty")]
    pub domain: String,
    #[serde(
        rename = "diagnosticWorkflowExecution",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub diagnostic_workflow_execution: Option<WorkflowExecution>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResetWorkflowExecutionRequest {
    #[serde(rename = "domain", default, skip_serializing_if = "String::is_empty")]
    pub domain: String,
    #[serde(
        rename = "workflowExecution",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub workflow_execution: Option<WorkflowExecution>,
    #[serde(rename = "reason", default, skip_serializing_if = "String::is_empty")]
    pub reason: String,
    #[serde(rename = "decisionFinishEventId", default)]
    pub decision_finish_event_id: i64,
    #[serde(
        rename = "requestId",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub request_id: String,
    #[serde(rename = "skipSignalReapply", default)]
    pub skip_signal_reapply: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResetWorkflowExecutionResponse {
    #[serde(rename = "runId", default, skip_serializing_if = "String::is_empty")]
    pub run_id: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TerminateWorkflowExecutionRequest {
    #[serde(rename = "domain", default, skip_serializing_if = "String::is_empty")]
    pub domain: String,
    #[serde(
        rename = "workflowExecution",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub workflow_execution: Option<WorkflowExecution>,
    #[serde(rename = "reason", default, skip_serializing_if = "String::is_empty")]
    pub reason: String,
    #[serde(
        rename = "details",
        default,
        skip_serializing_if = "Vec::is_empty",
        serialize_with = "crate::b64::serialize_bytes",
        deserialize_with = "crate::b64::deserialize_bytes"
    )]
    pub details: Vec<u8>,
    #[serde(rename = "identity", default, skip_serializing_if = "String::is_empty")]
    pub identity: String,
    #[serde(
        rename = "firstExecutionRunID",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub first_execution_run_id: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegisterDomainRequest {
    #[serde(rename = "name", default, skip_serializing_if = "String::is_empty")]
    pub name: String,
    #[serde(
        rename = "description",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub description: String,
    #[serde(
        rename = "ownerEmail",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub owner_email: String,
    #[serde(rename = "workflowExecutionRetentionPeriodInDays", default)]
    pub workflow_execution_retention_period_in_days: i32,
    #[serde(
        rename = "emitMetric",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub emit_metric: Option<bool>,
    #[serde(rename = "clusters", default, skip_serializing_if = "Vec::is_empty")]
    pub clusters: Vec<ClusterReplicationConfiguration>,
    #[serde(
        rename = "activeClusterName",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub active_cluster_name: String,
    #[serde(rename = "data", default, skip_serializing_if = "Option::is_none")]
    pub data: Option<std::collections::HashMap<String, String>>,
    #[serde(rename = "isGlobalDomain", default)]
    pub is_global_domain: bool,
    #[serde(
        rename = "securityToken",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub security_token: String,
    #[serde(
        rename = "activeClusters",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub active_clusters: Option<ActiveClusters>,
    #[serde(
        rename = "historyArchivalStatus",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub history_archival_status: Option<ArchivalStatus>,
    #[serde(
        rename = "historyArchivalURI",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub history_archival_uri: String,
    #[serde(
        rename = "visibilityArchivalStatus",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub visibility_archival_status: Option<ArchivalStatus>,
    #[serde(
        rename = "visibilityArchivalURI",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub visibility_archival_uri: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn data_blob_json_names_match_go_tags() {
        let b = DataBlob::new(EncodingType::JSON, b"{}".to_vec());
        let v: serde_json::Value = serde_json::to_value(&b).unwrap();
        assert_eq!(v["EncodingType"], 1);
        assert!(v.get("Data").is_some());
    }

    #[test]
    fn failure_category_defaults_to_standard() {
        let o = FailureOptions::default();
        assert_eq!(o.failure_category_or_default(), FailureCategory::Standard);
        let o2 = FailureOptions {
            failure_category: Some(FailureCategory::Fatal),
            next_retry_interval_seconds: None,
        };
        assert_eq!(o2.failure_category_or_default(), FailureCategory::Fatal);
    }

    #[test]
    fn retry_policy_retriable_reasons() {
        let p = RetryPolicy {
            non_retriable_error_reasons: vec!["BadInput".to_string()],
            ..Default::default()
        };
        assert!(!p.is_retriable_reason("BadInput"));
        assert!(p.is_retriable_reason("Timeout"));
    }

    #[test]
    fn task_list_kind_defaults_to_normal() {
        let t = TaskList::default();
        assert_eq!(t.kind_or_default(), TaskListKind::Normal);
    }

    #[test]
    fn domain_replication_task_uses_go_field_names_and_enum_values() {
        let task = ReplicationTask {
            task_type: Some(crate::enums::ReplicationTaskType::Domain),
            domain_task_attributes: Some(DomainTaskAttributes {
                domain_operation: Some(crate::enums::DomainOperation::Create),
                id: "domain-id".into(),
                config_version: 2,
                failover_version: 17,
                previous_failover_version: -1,
                ..Default::default()
            }),
            ..Default::default()
        };
        let json = serde_json::to_value(task).unwrap();
        assert_eq!(json["taskType"], 0);
        assert_eq!(json["domainTaskAttributes"]["domainOperation"], 0);
        assert_eq!(json["domainTaskAttributes"]["id"], "domain-id");
        assert_eq!(json["domainTaskAttributes"]["configVersion"], 2);
        assert_eq!(json["domainTaskAttributes"]["failoverVersion"], 17);
        assert_eq!(json["domainTaskAttributes"]["previousFailoverVersion"], -1);
        assert!(json.get("sourceTaskId").is_none());
    }
}
