//! Admin API types ported from `go/idls/proto/uber/cadence/admin/v1/`
//! (service, cluster, history, queue and replication protos) with JSON names
//! matching Go's `common/types` tags.
//!
//! This module grows as AdminAPI adapters land; unported methods remain
//! listed in `memory/migration-inventory.md`.

use serde::{Deserialize, Serialize};

fn is_false(value: &bool) -> bool {
    !value
}

// ---------------------------------------------------------------------------
// Cluster
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostInfo {
    // Go's tag is capital-I `Identity`.
    #[serde(rename = "Identity", default, skip_serializing_if = "String::is_empty")]
    pub identity: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RingInfo {
    #[serde(rename = "role", default, skip_serializing_if = "String::is_empty")]
    pub role: String,
    #[serde(rename = "memberCount", default)]
    pub member_count: i32,
    #[serde(rename = "members", default, skip_serializing_if = "Vec::is_empty")]
    pub members: Vec<HostInfo>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MembershipInfo {
    #[serde(
        rename = "currentHost",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub current_host: Option<HostInfo>,
    #[serde(
        rename = "reachableMembers",
        default,
        skip_serializing_if = "Vec::is_empty"
    )]
    pub reachable_members: Vec<String>,
    #[serde(rename = "rings", default, skip_serializing_if = "Vec::is_empty")]
    pub rings: Vec<RingInfo>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistenceFeature {
    #[serde(rename = "key", default, skip_serializing_if = "String::is_empty")]
    pub key: String,
    #[serde(rename = "enabled", default)]
    pub enabled: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistenceInfo {
    #[serde(rename = "backend", default)]
    pub backend: String,
    #[serde(rename = "features", default, skip_serializing_if = "Vec::is_empty")]
    pub features: Vec<PersistenceFeature>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DescribeClusterResponse {
    #[serde(
        rename = "supportedClientVersions",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub supported_client_versions: Option<crate::types::SupportedClientVersions>,
    #[serde(
        rename = "membershipInfo",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub membership_info: Option<MembershipInfo>,
    #[serde(
        rename = "persistenceInfo",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub persistence_info: Option<std::collections::HashMap<String, PersistenceInfo>>,
}

// ---------------------------------------------------------------------------
// Workflow maintenance
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeleteWorkflowRequest {
    #[serde(rename = "domain", default, skip_serializing_if = "String::is_empty")]
    pub domain: String,
    #[serde(
        rename = "workflowExecution",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub workflow_execution: Option<crate::types::WorkflowExecution>,
    /// Internal request option. The Go gRPC and Thrift mappers omit it.
    #[serde(
        rename = "skipErrors",
        default,
        skip_serializing_if = "std::ops::Not::not"
    )]
    pub skip_errors: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeleteWorkflowResponse {
    #[serde(rename = "historyDeleted", default)]
    pub history_deleted: bool,
    #[serde(rename = "executionsDeleted", default)]
    pub executions_deleted: bool,
    #[serde(rename = "visibilityDeleted", default)]
    pub visibility_deleted: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct RefreshWorkflowTasksRequest {
    #[serde(rename = "domain", default, skip_serializing_if = "String::is_empty")]
    pub domain: String,
    #[serde(rename = "domainId", default, skip_serializing_if = "String::is_empty")]
    pub domain_id: String,
    #[serde(
        rename = "workflowExecution",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub workflow_execution: Option<crate::types::WorkflowExecution>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RefreshWorkflowTasksResponse {}

// ---------------------------------------------------------------------------
// Search attributes
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct AddSearchAttributeRequest {
    #[serde(
        rename = "searchAttribute",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub search_attribute: Option<std::collections::HashMap<String, crate::enums::IndexedValueType>>,
    #[serde(
        rename = "securityToken",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub security_token: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AddSearchAttributeResponse {}

// ---------------------------------------------------------------------------
// Dynamic config
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DynamicConfigFilter {
    #[serde(rename = "name", default, skip_serializing_if = "String::is_empty")]
    pub name: String,
    #[serde(rename = "value", default, skip_serializing_if = "Option::is_none")]
    pub value: Option<crate::types::DataBlob>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DynamicConfigValue {
    #[serde(rename = "value", default, skip_serializing_if = "Option::is_none")]
    pub value: Option<crate::types::DataBlob>,
    #[serde(rename = "filters", default, skip_serializing_if = "Vec::is_empty")]
    pub filters: Vec<DynamicConfigFilter>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DynamicConfigEntry {
    #[serde(rename = "name", default, skip_serializing_if = "String::is_empty")]
    pub name: String,
    #[serde(rename = "values", default, skip_serializing_if = "Vec::is_empty")]
    pub values: Vec<DynamicConfigValue>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct GetDynamicConfigRequest {
    #[serde(
        rename = "configName",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub config_name: String,
    #[serde(rename = "filters", default, skip_serializing_if = "Vec::is_empty")]
    pub filters: Vec<DynamicConfigFilter>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct GetDynamicConfigResponse {
    #[serde(rename = "value", default, skip_serializing_if = "Option::is_none")]
    pub value: Option<crate::types::DataBlob>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct UpdateDynamicConfigRequest {
    #[serde(
        rename = "configName",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub config_name: String,
    #[serde(
        rename = "configValues",
        default,
        skip_serializing_if = "Vec::is_empty"
    )]
    pub config_values: Vec<DynamicConfigValue>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpdateDynamicConfigResponse {}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct RestoreDynamicConfigRequest {
    #[serde(
        rename = "configName",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub config_name: String,
    #[serde(rename = "filters", default, skip_serializing_if = "Vec::is_empty")]
    pub filters: Vec<DynamicConfigFilter>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoreDynamicConfigResponse {}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ListDynamicConfigRequest {
    #[serde(
        rename = "configName",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub config_name: String,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ListDynamicConfigResponse {
    #[serde(rename = "entries", default, skip_serializing_if = "Vec::is_empty")]
    pub entries: Vec<DynamicConfigEntry>,
}

// The operational-config Thrift messages have the same fields as their
// regular-config counterparts; Go distinguishes them by the backing client
// and namespace rather than by a different wire shape.
pub type GetOperationalDynamicConfigRequest = GetDynamicConfigRequest;
pub type GetOperationalDynamicConfigResponse = GetDynamicConfigResponse;
pub type UpdateOperationalDynamicConfigRequest = UpdateDynamicConfigRequest;
pub type UpdateOperationalDynamicConfigResponse = UpdateDynamicConfigResponse;
pub type RestoreOperationalDynamicConfigRequest = RestoreDynamicConfigRequest;
pub type RestoreOperationalDynamicConfigResponse = RestoreDynamicConfigResponse;
pub type ListOperationalDynamicConfigRequest = ListDynamicConfigRequest;
pub type ListOperationalDynamicConfigResponse = ListDynamicConfigResponse;

// ---------------------------------------------------------------------------
// Isolation groups
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetGlobalIsolationGroupsRequest {}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetGlobalIsolationGroupsResponse {
    #[serde(
        rename = "isolationGroups",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub isolation_groups: Option<crate::types::IsolationGroupConfiguration>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpdateGlobalIsolationGroupsRequest {
    #[serde(
        rename = "isolationGroups",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub isolation_groups: Option<crate::types::IsolationGroupConfiguration>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpdateGlobalIsolationGroupsResponse {}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetDomainIsolationGroupsRequest {
    #[serde(rename = "domain", default, skip_serializing_if = "String::is_empty")]
    pub domain: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetDomainIsolationGroupsResponse {
    #[serde(
        rename = "isolationGroups",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub isolation_groups: Option<crate::types::IsolationGroupConfiguration>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpdateDomainIsolationGroupsRequest {
    #[serde(rename = "domain", default, skip_serializing_if = "String::is_empty")]
    pub domain: String,
    #[serde(
        rename = "isolationGroups",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub isolation_groups: Option<crate::types::IsolationGroupConfiguration>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpdateDomainIsolationGroupsResponse {}

// ---------------------------------------------------------------------------
// Async workflow configuration
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetDomainAsyncWorkflowConfiguratonRequest {
    #[serde(rename = "domain", default, skip_serializing_if = "String::is_empty")]
    pub domain: String,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct GetDomainAsyncWorkflowConfiguratonResponse {
    #[serde(
        rename = "configuration",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub configuration: Option<crate::types::AsyncWorkflowConfiguration>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct UpdateDomainAsyncWorkflowConfiguratonRequest {
    #[serde(rename = "domain", default, skip_serializing_if = "String::is_empty")]
    pub domain: String,
    #[serde(
        rename = "configuration",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub configuration: Option<crate::types::AsyncWorkflowConfiguration>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpdateDomainAsyncWorkflowConfiguratonResponse {}

// ---------------------------------------------------------------------------
// Shards and queues (single-host semantics)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DescribeHistoryHostRequest {
    #[serde(
        rename = "hostAddress",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub host_address: Option<String>,
    #[serde(
        rename = "shardIdForHost",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub shard_id_for_host: Option<i32>,
    #[serde(
        rename = "executionForHost",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub execution_for_host: Option<crate::types::WorkflowExecution>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DescribeHistoryHostResponse {
    #[serde(rename = "numberOfShards", default)]
    pub number_of_shards: i32,
    #[serde(rename = "shardIds", default, skip_serializing_if = "Vec::is_empty")]
    pub shard_ids: Vec<i32>,
    #[serde(
        rename = "domainCache",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub domain_cache: Option<DomainCacheInfo>,
    #[serde(
        rename = "shardControllerStatus",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub shard_controller_status: String,
    #[serde(rename = "address", default, skip_serializing_if = "String::is_empty")]
    pub address: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DomainCacheInfo {
    #[serde(rename = "numOfItemsInCacheById", default)]
    pub num_of_items_in_cache_by_id: i64,
    #[serde(rename = "numOfItemsInCacheByName", default)]
    pub num_of_items_in_cache_by_name: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DescribeShardDistributionRequest {
    #[serde(rename = "pageSize", default, skip_serializing_if = "Option::is_none")]
    pub page_size: Option<i32>,
    #[serde(rename = "pageID", default, skip_serializing_if = "Option::is_none")]
    pub page_id: Option<i32>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DescribeShardDistributionResponse {
    #[serde(rename = "numberOfShards", default)]
    pub number_of_shards: i32,
    #[serde(rename = "shards", default, skip_serializing_if = "Option::is_none")]
    pub shards: Option<std::collections::HashMap<i32, String>>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CloseShardRequest {
    #[serde(rename = "shardID", default)]
    pub shard_id: i32,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CloseShardResponse {}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoveTaskRequest {
    #[serde(rename = "shardID", default)]
    pub shard_id: i32,
    #[serde(rename = "type", default, skip_serializing_if = "Option::is_none")]
    pub task_type: Option<i32>,
    #[serde(rename = "taskID", default)]
    pub task_id: i64,
    #[serde(
        rename = "visibilityTimestamp",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub visibility_timestamp: Option<i64>,
    #[serde(
        rename = "clusterName",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub cluster_name: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoveTaskResponse {}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResetQueueRequest {
    #[serde(rename = "shardID", default)]
    pub shard_id: i32,
    #[serde(
        rename = "clusterName",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub cluster_name: String,
    #[serde(rename = "type", default, skip_serializing_if = "Option::is_none")]
    pub task_type: Option<i32>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResetQueueResponse {}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DescribeQueueRequest {
    #[serde(rename = "shardID", default)]
    pub shard_id: i32,
    #[serde(
        rename = "clusterName",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub cluster_name: String,
    #[serde(rename = "type", default, skip_serializing_if = "Option::is_none")]
    pub task_type: Option<i32>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DescribeQueueResponse {
    #[serde(
        rename = "processingQueueStates",
        default,
        skip_serializing_if = "Vec::is_empty"
    )]
    pub processing_queue_states: Vec<String>,
}

// ---------------------------------------------------------------------------
// Raw history and admin describe
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetWorkflowExecutionRawHistoryV2Request {
    #[serde(rename = "domain", default, skip_serializing_if = "String::is_empty")]
    pub domain: String,
    #[serde(rename = "execution", default, skip_serializing_if = "Option::is_none")]
    pub execution: Option<crate::types::WorkflowExecution>,
    #[serde(
        rename = "startEventId",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub start_event_id: Option<i64>,
    #[serde(
        rename = "startEventVersion",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub start_event_version: Option<i64>,
    #[serde(
        rename = "endEventId",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub end_event_id: Option<i64>,
    #[serde(
        rename = "endEventVersion",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub end_event_version: Option<i64>,
    #[serde(rename = "maximumPageSize", default)]
    pub maximum_page_size: i32,
    #[serde(
        rename = "nextPageToken",
        default,
        skip_serializing_if = "Vec::is_empty",
        serialize_with = "crate::b64::serialize_bytes",
        deserialize_with = "crate::b64::deserialize_bytes"
    )]
    pub next_page_token: Vec<u8>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct GetWorkflowExecutionRawHistoryV2Response {
    #[serde(
        rename = "nextPageToken",
        default,
        skip_serializing_if = "Vec::is_empty",
        serialize_with = "crate::b64::serialize_bytes",
        deserialize_with = "crate::b64::deserialize_bytes"
    )]
    pub next_page_token: Vec<u8>,
    #[serde(
        rename = "historyBatches",
        default,
        skip_serializing_if = "Vec::is_empty"
    )]
    pub history_batches: Vec<crate::types::DataBlob>,
    #[serde(
        rename = "versionHistory",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub version_history: Option<crate::types::VersionHistory>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdminDescribeWorkflowExecutionRequest {
    #[serde(rename = "domain", default, skip_serializing_if = "String::is_empty")]
    pub domain: String,
    #[serde(rename = "execution", default, skip_serializing_if = "Option::is_none")]
    pub execution: Option<crate::types::WorkflowExecution>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdminDescribeWorkflowExecutionResponse {
    #[serde(rename = "shardId", default)]
    pub shard_id: i32,
    #[serde(
        rename = "historyAddr",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub history_addr: String,
    #[serde(
        rename = "mutableStateInCache",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub mutable_state_in_cache: String,
    #[serde(
        rename = "mutableStateInDatabase",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub mutable_state_in_database: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MaintainCorruptWorkflowRequest {
    #[serde(rename = "domain", default, skip_serializing_if = "String::is_empty")]
    pub domain: String,
    #[serde(rename = "execution", default, skip_serializing_if = "Option::is_none")]
    pub execution: Option<crate::types::WorkflowExecution>,
    /// Internal request option. The Go gRPC and Thrift mappers omit it.
    #[serde(
        rename = "skipErrors",
        default,
        skip_serializing_if = "std::ops::Not::not"
    )]
    pub skip_errors: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MaintainCorruptWorkflowResponse {
    #[serde(rename = "historyDeleted", default)]
    pub history_deleted: bool,
    #[serde(rename = "executionsDeleted", default)]
    pub executions_deleted: bool,
    #[serde(rename = "visibilityDeleted", default)]
    pub visibility_deleted: bool,
}

// ---------------------------------------------------------------------------
// Event reapply, replication, DLQ and cross-cluster (single-host semantics)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ReapplyEventsRequest {
    #[serde(rename = "domain", default, skip_serializing_if = "String::is_empty")]
    pub domain: String,
    #[serde(
        rename = "workflowExecution",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub workflow_execution: Option<crate::types::WorkflowExecution>,
    #[serde(rename = "events", default, skip_serializing_if = "Option::is_none")]
    pub events: Option<crate::types::DataBlob>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReapplyEventsResponse {}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicationToken {
    #[serde(rename = "shardId", default)]
    pub shard_id: i32,
    #[serde(rename = "lastRetrievedMessageId", default)]
    pub last_retrieved_message_id: i64,
    #[serde(rename = "lastProcessedMessageId", default)]
    pub last_processed_message_id: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetReplicationMessagesRequest {
    #[serde(rename = "tokens", default, skip_serializing_if = "Vec::is_empty")]
    pub tokens: Vec<ReplicationToken>,
    #[serde(
        rename = "clusterName",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub cluster_name: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicationTaskInfo {
    #[serde(rename = "domainId", default, skip_serializing_if = "String::is_empty")]
    pub domain_id: String,
    #[serde(
        rename = "workflowId",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub workflow_id: String,
    #[serde(rename = "runId", default, skip_serializing_if = "String::is_empty")]
    pub run_id: String,
    #[serde(rename = "taskType", default)]
    pub task_type: i16,
    #[serde(rename = "taskId", default)]
    pub task_id: i64,
    #[serde(rename = "version", default)]
    pub version: i64,
    #[serde(rename = "firstEventId", default)]
    pub first_event_id: i64,
    #[serde(rename = "nextEventId", default)]
    pub next_event_id: i64,
    #[serde(rename = "scheduledId", default)]
    pub scheduled_id: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetDLQReplicationMessagesRequest {
    #[serde(rename = "taskInfos", default, skip_serializing_if = "Vec::is_empty")]
    pub task_infos: Vec<ReplicationTaskInfo>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetDomainReplicationMessagesRequest {
    #[serde(
        rename = "lastRetrievedMessageId",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub last_retrieved_message_id: Option<i64>,
    #[serde(
        rename = "lastProcessedMessageId",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub last_processed_message_id: Option<i64>,
    #[serde(
        rename = "clusterName",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub cluster_name: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicationMessages {
    #[serde(
        rename = "replicationTasks",
        default,
        skip_serializing_if = "Vec::is_empty"
    )]
    pub replication_tasks: Vec<crate::types::ReplicationTask>,
    #[serde(rename = "lastRetrievedMessageId", default)]
    pub last_retrieved_message_id: i64,
    #[serde(rename = "hasMore", default, skip_serializing_if = "is_false")]
    pub has_more: bool,
    #[serde(
        rename = "syncShardStatus",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub sync_shard_status: Option<SyncShardStatus>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncShardStatus {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<i64>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetReplicationMessagesResponse {
    #[serde(
        rename = "messagesByShard",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub messages_by_shard: Option<std::collections::HashMap<i32, ReplicationMessages>>,
}
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetDLQReplicationMessagesResponse {
    #[serde(
        rename = "replicationTasks",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub replication_tasks: Option<Vec<crate::types::ReplicationTask>>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetDomainReplicationMessagesResponse {
    #[serde(rename = "messages", default, skip_serializing_if = "Option::is_none")]
    pub messages: Option<ReplicationMessages>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CountDLQMessagesRequest {
    #[serde(rename = "forceFetch", default)]
    pub force_fetch: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HistoryDLQCountEntry {
    #[serde(
        rename = "sourceCluster",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub source_cluster: String,
    #[serde(rename = "messageCount", default)]
    pub message_count: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CountDLQMessagesResponse {
    #[serde(rename = "history", default, skip_serializing_if = "Vec::is_empty")]
    pub history: Vec<HistoryDLQCountEntry>,
    #[serde(rename = "domain", default)]
    pub domain: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadDLQMessagesRequest {
    #[serde(rename = "type", default, skip_serializing_if = "Option::is_none")]
    pub dlq_type: Option<crate::enums::DLQType>,
    #[serde(rename = "shardID", default)]
    pub shard_id: i32,
    #[serde(
        rename = "sourceCluster",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub source_cluster: String,
    #[serde(
        rename = "inclusiveEndMessageId",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub inclusive_end_message_id: Option<i64>,
    #[serde(rename = "maximumPageSize", default)]
    pub maximum_page_size: i32,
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
pub struct ReadDLQMessagesResponse {
    #[serde(rename = "type", default, skip_serializing_if = "Option::is_none")]
    pub dlq_type: Option<crate::enums::DLQType>,
    #[serde(
        rename = "replicationTasks",
        default,
        skip_serializing_if = "Vec::is_empty"
    )]
    pub replication_tasks: Vec<crate::types::ReplicationTask>,
    #[serde(
        rename = "replicationTasksInfo",
        default,
        skip_serializing_if = "Vec::is_empty"
    )]
    pub replication_tasks_info: Vec<ReplicationTaskInfo>,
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
pub struct PurgeDLQMessagesRequest {
    #[serde(rename = "type", default, skip_serializing_if = "Option::is_none")]
    pub dlq_type: Option<crate::enums::DLQType>,
    #[serde(rename = "shardID", default)]
    pub shard_id: i32,
    #[serde(
        rename = "sourceCluster",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub source_cluster: String,
    #[serde(
        rename = "inclusiveEndMessageId",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub inclusive_end_message_id: Option<i64>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PurgeDLQMessagesResponse {}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MergeDLQMessagesRequest {
    #[serde(rename = "type", default, skip_serializing_if = "Option::is_none")]
    pub dlq_type: Option<crate::enums::DLQType>,
    #[serde(rename = "shardID", default)]
    pub shard_id: i32,
    #[serde(
        rename = "sourceCluster",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub source_cluster: String,
    #[serde(
        rename = "inclusiveEndMessageId",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub inclusive_end_message_id: Option<i64>,
    #[serde(rename = "maximumPageSize", default)]
    pub maximum_page_size: i32,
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
pub struct MergeDLQMessagesResponse {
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
pub struct ResendReplicationTasksRequest {
    #[serde(rename = "domainID", default, skip_serializing_if = "String::is_empty")]
    pub domain_id: String,
    #[serde(
        rename = "workflowID",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub workflow_id: String,
    #[serde(rename = "runID", default, skip_serializing_if = "String::is_empty")]
    pub run_id: String,
    #[serde(
        rename = "remoteCluster",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub remote_cluster: String,
    #[serde(
        rename = "startEventID",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub start_event_id: Option<i64>,
    #[serde(
        rename = "startVersion",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub start_version: Option<i64>,
    #[serde(
        rename = "endEventID",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub end_event_id: Option<i64>,
    #[serde(
        rename = "endVersion",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub end_version: Option<i64>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResendReplicationTasksResponse {}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetCrossClusterTasksRequest {
    #[serde(rename = "shardIDs", default, skip_serializing_if = "Vec::is_empty")]
    pub shard_ids: Vec<i32>,
    #[serde(
        rename = "targetCluster",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub target_cluster: String,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct RespondCrossClusterTasksCompletedRequest {
    #[serde(rename = "shardID", alias = "shardId", default)]
    pub shard_id: i32,
    #[serde(
        rename = "targetCluster",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub target_cluster: String,
    #[serde(
        rename = "taskResponses",
        default,
        skip_serializing_if = "Vec::is_empty"
    )]
    pub task_responses: Vec<CrossClusterTaskResponse>,
    #[serde(rename = "fetchNewTasks", default, skip_serializing_if = "is_false")]
    pub fetch_new_tasks: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct RespondCrossClusterTasksCompletedResponse {
    #[serde(rename = "tasks", default, skip_serializing_if = "Vec::is_empty")]
    pub tasks: Vec<CrossClusterTaskRequest>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct GetCrossClusterTasksResponse {
    #[serde(
        rename = "tasksByShard",
        default,
        skip_serializing_if = "std::collections::HashMap::is_empty"
    )]
    pub tasks_by_shard: std::collections::HashMap<i32, Vec<CrossClusterTaskRequest>>,
    #[serde(
        rename = "failedCauseByShard",
        default,
        skip_serializing_if = "std::collections::HashMap::is_empty"
    )]
    pub failed_cause_by_shard: std::collections::HashMap<i32, crate::enums::GetTaskFailedCause>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct CrossClusterTaskInfo {
    #[serde(rename = "domainID", default, skip_serializing_if = "String::is_empty")]
    pub domain_id: String,
    #[serde(
        rename = "workflowID",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub workflow_id: String,
    #[serde(rename = "runID", default, skip_serializing_if = "String::is_empty")]
    pub run_id: String,
    #[serde(rename = "taskType", default, skip_serializing_if = "Option::is_none")]
    pub task_type: Option<crate::enums::CrossClusterTaskType>,
    #[serde(rename = "taskState", default)]
    pub task_state: i16,
    #[serde(rename = "taskID", default)]
    pub task_id: i64,
    #[serde(
        rename = "visibilityTimestamp",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub visibility_timestamp: Option<i64>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct CrossClusterStartChildExecutionRequestAttributes {
    #[serde(
        rename = "targetDomainID",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub target_domain_id: String,
    #[serde(
        rename = "requestID",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub request_id: String,
    #[serde(rename = "initiatedEventID", default)]
    pub initiated_event_id: i64,
    #[serde(
        rename = "initiatedEventAttributes",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub initiated_event_attributes:
        Option<crate::tasks::StartChildWorkflowExecutionInitiatedEventAttributes>,
    #[serde(
        rename = "targetRunID",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub target_run_id: Option<String>,
    #[serde(
        rename = "PartitionConfig",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub partition_config: Option<std::collections::HashMap<String, String>>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct CrossClusterStartChildExecutionResponseAttributes {
    #[serde(rename = "runID", default, skip_serializing_if = "String::is_empty")]
    pub run_id: String,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct CrossClusterCancelExecutionRequestAttributes {
    #[serde(
        rename = "targetDomainID",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub target_domain_id: String,
    #[serde(
        rename = "targetWorkflowID",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub target_workflow_id: String,
    #[serde(
        rename = "targetRunID",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub target_run_id: String,
    #[serde(
        rename = "requestID",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub request_id: String,
    #[serde(rename = "initiatedEventID", default)]
    pub initiated_event_id: i64,
    #[serde(
        rename = "childWorkflowOnly",
        default,
        skip_serializing_if = "is_false"
    )]
    pub child_workflow_only: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct CrossClusterCancelExecutionResponseAttributes {}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct CrossClusterSignalExecutionRequestAttributes {
    #[serde(
        rename = "targetDomainID",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub target_domain_id: String,
    #[serde(
        rename = "targetWorkflowID",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub target_workflow_id: String,
    #[serde(
        rename = "targetRunID",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub target_run_id: String,
    #[serde(
        rename = "requestID",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub request_id: String,
    #[serde(rename = "initiatedEventID", default)]
    pub initiated_event_id: i64,
    #[serde(
        rename = "childWorkflowOnly",
        default,
        skip_serializing_if = "is_false"
    )]
    pub child_workflow_only: bool,
    #[serde(
        rename = "signalName",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub signal_name: String,
    #[serde(
        rename = "signalInput",
        default,
        skip_serializing_if = "Option::is_none",
        serialize_with = "crate::b64::serialize_opt_bytes",
        deserialize_with = "crate::b64::deserialize_opt_bytes"
    )]
    pub signal_input: Option<Vec<u8>>,
    #[serde(
        rename = "control",
        default,
        skip_serializing_if = "Option::is_none",
        serialize_with = "crate::b64::serialize_opt_bytes",
        deserialize_with = "crate::b64::deserialize_opt_bytes"
    )]
    pub control: Option<Vec<u8>>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct CrossClusterSignalExecutionResponseAttributes {}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct CrossClusterRecordChildWorkflowExecutionCompleteRequestAttributes {
    #[serde(
        rename = "targetDomainID",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub target_domain_id: String,
    #[serde(
        rename = "targetWorkflowID",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub target_workflow_id: String,
    #[serde(
        rename = "targetRunID",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub target_run_id: String,
    #[serde(rename = "initiatedEventID", default)]
    pub initiated_event_id: i64,
    #[serde(
        rename = "completionEvent",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub completion_event: Option<crate::service_types::HistoryEvent>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct CrossClusterRecordChildWorkflowExecutionCompleteResponseAttributes {}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ApplyParentClosePolicyAttributes {
    #[serde(
        rename = "ChildDomainID",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub child_domain_id: String,
    #[serde(
        rename = "ChildWorkflowID",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub child_workflow_id: String,
    #[serde(
        rename = "ChildRunID",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub child_run_id: String,
    #[serde(
        rename = "parentClosePolicy",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub parent_close_policy: Option<crate::enums::ParentClosePolicy>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ApplyParentClosePolicyStatus {
    #[serde(rename = "completed", default, skip_serializing_if = "is_false")]
    pub completed: bool,
    #[serde(
        rename = "failedCause",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub failed_cause: Option<crate::enums::CrossClusterTaskFailedCause>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ApplyParentClosePolicyRequest {
    #[serde(rename = "child", default, skip_serializing_if = "Option::is_none")]
    pub child: Option<ApplyParentClosePolicyAttributes>,
    #[serde(rename = "status", default, skip_serializing_if = "Option::is_none")]
    pub status: Option<ApplyParentClosePolicyStatus>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct CrossClusterApplyParentClosePolicyRequestAttributes {
    #[serde(rename = "children", default, skip_serializing_if = "Vec::is_empty")]
    pub children: Vec<ApplyParentClosePolicyRequest>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ApplyParentClosePolicyResult {
    #[serde(rename = "child", default, skip_serializing_if = "Option::is_none")]
    pub child: Option<ApplyParentClosePolicyAttributes>,
    #[serde(
        rename = "failedCause",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub failed_cause: Option<crate::enums::CrossClusterTaskFailedCause>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct CrossClusterApplyParentClosePolicyResponseAttributes {
    #[serde(
        rename = "childrenStatus",
        default,
        skip_serializing_if = "Vec::is_empty"
    )]
    pub children_status: Vec<ApplyParentClosePolicyResult>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct CrossClusterTaskRequest {
    #[serde(rename = "taskInfo", default, skip_serializing_if = "Option::is_none")]
    pub task_info: Option<CrossClusterTaskInfo>,
    #[serde(
        rename = "startChildExecutionAttributes",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub start_child_execution_attributes: Option<CrossClusterStartChildExecutionRequestAttributes>,
    #[serde(
        rename = "cancelExecutionAttributes",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub cancel_execution_attributes: Option<CrossClusterCancelExecutionRequestAttributes>,
    #[serde(
        rename = "signalExecutionAttributes",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub signal_execution_attributes: Option<CrossClusterSignalExecutionRequestAttributes>,
    #[serde(
        rename = "RecordChildWorkflowExecutionCompleteAttributes",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub record_child_workflow_execution_complete_attributes:
        Option<CrossClusterRecordChildWorkflowExecutionCompleteRequestAttributes>,
    #[serde(
        rename = "ApplyParentClosePolicyAttributes",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub apply_parent_close_policy_attributes:
        Option<CrossClusterApplyParentClosePolicyRequestAttributes>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct CrossClusterTaskResponse {
    #[serde(rename = "taskID", default)]
    pub task_id: i64,
    #[serde(rename = "taskType", default, skip_serializing_if = "Option::is_none")]
    pub task_type: Option<crate::enums::CrossClusterTaskType>,
    #[serde(rename = "taskState", default)]
    pub task_state: i16,
    #[serde(
        rename = "failedCause",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub failed_cause: Option<crate::enums::CrossClusterTaskFailedCause>,
    #[serde(
        rename = "startChildExecutionAttributes",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub start_child_execution_attributes: Option<CrossClusterStartChildExecutionResponseAttributes>,
    #[serde(
        rename = "cancelExecutionAttributes",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub cancel_execution_attributes: Option<CrossClusterCancelExecutionResponseAttributes>,
    #[serde(
        rename = "signalExecutionAttributes",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub signal_execution_attributes: Option<CrossClusterSignalExecutionResponseAttributes>,
    #[serde(
        rename = "RecordChildWorkflowExecutionCompleteAttributes",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub record_child_workflow_execution_complete_attributes:
        Option<CrossClusterRecordChildWorkflowExecutionCompleteResponseAttributes>,
    #[serde(
        rename = "ApplyParentClosePolicyAttributes",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub apply_parent_close_policy_attributes:
        Option<CrossClusterApplyParentClosePolicyResponseAttributes>,
}
