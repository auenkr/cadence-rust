//! Go `service/worker/scanner/shardscanner/types.go` + the report types from
//! `aggregators.go`. JSON names follow the Go structs; Go nil maps/pointers are
//! `Option`.
use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::reconciliation::store::{Extension, Keys};

pub use super::super::executions::{
    CorruptedKeysEntry, CustomScannerConfig, FixerCorruptedKeysActivityParams,
    FixerCorruptedKeysActivityResult, FixerWorkflowConfigOverrides, FixerWorkflowParams,
    GenericScannerConfig, ResolvedFixerWorkflowConfig, ResolvedScannerWorkflowConfig,
    ScanShardActivityParams, ScannerConfigActivityParams, ScannerWorkflowConfigOverrides,
    ScannerWorkflowParams, ShardQueryPaginationToken, ERR_MISSING_HOOKS, ERR_SCAN_WORKFLOW_NOT_CLOSED,
    ERR_SERIALIZATION,
};

pub type ShardStatus = String;
pub const SHARD_STATUS_SUCCESS: &str = "success";
pub const SHARD_STATUS_CONTROL_FLOW_FAILURE: &str = "control_flow_failure";
pub const SHARD_STATUS_RUNNING: &str = "running";
pub const MAX_SHARD_QUERY_RESULT: i32 = 1000;

pub type ShardStatusResult = BTreeMap<i32, ShardStatus>;
pub type ShardStatusSummaryResult = BTreeMap<ShardStatus, i64>;
pub type ShardCorruptKeysResult = BTreeMap<i32, Keys>;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ScanStats {
    #[serde(rename = "EntitiesCount")]
    pub entities_count: i64,
    #[serde(rename = "CorruptedCount")]
    pub corrupted_count: i64,
    #[serde(rename = "CheckFailedCount")]
    pub check_failed_count: i64,
    #[serde(rename = "CorruptionByType")]
    pub corruption_by_type: Option<BTreeMap<String, i64>>,
}

pub type AggregateScanReportResult = ScanStats;
pub type AggregateFixReportResult = FixStats;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FixStats {
    #[serde(rename = "EntitiesCount")]
    pub entities_count: i64,
    #[serde(rename = "FixedCount")]
    pub fixed_count: i64,
    #[serde(rename = "SkippedCount")]
    pub skipped_count: i64,
    #[serde(rename = "FailedCount")]
    pub failed_count: i64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControlFlowFailure {
    #[serde(rename = "Info")]
    pub info: String,
    #[serde(rename = "InfoDetails")]
    pub info_details: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScanKeys {
    #[serde(rename = "Corrupt")]
    pub corrupt: Option<Keys>,
    #[serde(rename = "Failed")]
    pub failed: Option<Keys>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScanResult {
    #[serde(rename = "ShardScanKeys")]
    pub shard_scan_keys: Option<ScanKeys>,
    #[serde(rename = "ControlFlowFailure")]
    pub control_flow_failure: Option<ControlFlowFailure>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ScanReport {
    #[serde(rename = "ShardID")]
    pub shard_id: i32,
    #[serde(rename = "Stats")]
    pub stats: ScanStats,
    #[serde(rename = "Result")]
    pub result: ScanResult,
    #[serde(rename = "DomainStats")]
    pub domain_stats: Option<BTreeMap<String, ScanStats>>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FixKeys {
    #[serde(rename = "Skipped")]
    pub skipped: Option<Keys>,
    #[serde(rename = "Failed")]
    pub failed: Option<Keys>,
    #[serde(rename = "Fixed")]
    pub fixed: Option<Keys>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FixResult {
    #[serde(rename = "ShardFixKeys")]
    pub shard_fix_keys: Option<FixKeys>,
    #[serde(rename = "ControlFlowFailure")]
    pub control_flow_failure: Option<ControlFlowFailure>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FixReport {
    #[serde(rename = "ShardID")]
    pub shard_id: i32,
    #[serde(rename = "Stats")]
    pub stats: FixStats,
    #[serde(rename = "Result")]
    pub result: FixResult,
    #[serde(rename = "DomainStats")]
    pub domain_stats: Option<BTreeMap<String, FixStats>>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct DomainScanStats {
    #[serde(rename = "DomainID")]
    pub domain_id: String,
    #[serde(rename = "Stats")]
    pub stats: ScanStats,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DomainFixStats {
    #[serde(rename = "DomainID")]
    pub domain_id: String,
    #[serde(rename = "Stats")]
    pub stats: FixStats,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ScanReportError {
    #[serde(rename = "Reports")]
    pub reports: Option<Vec<ScanReport>>,
    #[serde(rename = "ErrorStr")]
    pub error_str: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FixReportError {
    #[serde(rename = "Reports")]
    pub reports: Option<Vec<FixReport>>,
    #[serde(rename = "ErrorStr")]
    pub error_str: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ScanShardHeartbeatDetails {
    #[serde(rename = "LastShardIndexHandled")]
    pub last_shard_index_handled: i64,
    #[serde(rename = "Reports")]
    pub reports: Option<Vec<ScanReport>>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FixShardHeartbeatDetails {
    #[serde(rename = "LastShardIndexHandled")]
    pub last_shard_index_handled: i64,
    #[serde(rename = "Reports")]
    pub reports: Option<Vec<FixReport>>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ShardSizeQueryRequest {
    #[serde(rename = "StartIndex")]
    pub start_index: i64,
    #[serde(rename = "EndIndex")]
    pub end_index: i64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PaginatedShardQueryRequest {
    #[serde(rename = "StartingShardID")]
    pub starting_shard_id: Option<i32>,
    #[serde(rename = "LimitShards")]
    pub limit_shards: Option<i32>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardStatusQueryResult {
    #[serde(rename = "Result")]
    pub result: ShardStatusResult,
    #[serde(rename = "ShardQueryPaginationToken")]
    pub shard_query_pagination_token: ShardQueryPaginationToken,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardCorruptKeysQueryResult {
    #[serde(rename = "Result")]
    pub result: ShardCorruptKeysResult,
    #[serde(rename = "ShardQueryPaginationToken")]
    pub shard_query_pagination_token: ShardQueryPaginationToken,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardSizeTuple {
    #[serde(rename = "ShardID")]
    pub shard_id: i32,
    #[serde(rename = "EntitiesCount")]
    pub entities_count: i64,
}

pub type ShardSizeQueryResult = Vec<ShardSizeTuple>;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardDistributionStats {
    #[serde(rename = "Max")]
    pub max: i64,
    #[serde(rename = "Median")]
    pub median: i64,
    #[serde(rename = "Min")]
    pub min: i64,
    #[serde(rename = "P90")]
    pub p90: i64,
    #[serde(rename = "P75")]
    pub p75: i64,
    #[serde(rename = "P25")]
    pub p25: i64,
    #[serde(rename = "P10")]
    pub p10: i64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DomainReportQueryRequest {
    #[serde(rename = "DomainID")]
    pub domain_id: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct DomainScanReportQueryResult {
    #[serde(rename = "Reports")]
    pub reports: Vec<DomainScanStats>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DomainFixReportQueryResult {
    #[serde(rename = "Reports")]
    pub reports: Vec<DomainFixStats>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ScannerEmitMetricsActivityParams {
    #[serde(rename = "ShardSuccessCount")]
    pub shard_success_count: i64,
    #[serde(rename = "ShardControlFlowFailureCount")]
    pub shard_control_flow_failure_count: i64,
    #[serde(rename = "AggregateReportResult")]
    pub aggregate_report_result: AggregateScanReportResult,
    #[serde(rename = "ShardDistributionStats")]
    pub shard_distribution_stats: ShardDistributionStats,
}

/// Go `FixShardActivityParams`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FixShardActivityParams {
    #[serde(rename = "CorruptedKeysEntries")]
    pub corrupted_keys_entries: Option<Vec<CorruptedKeysEntry>>,
    #[serde(rename = "ResolvedFixerWorkflowConfig")]
    pub resolved_fixer_workflow_config: ResolvedFixerWorkflowConfig,
    #[serde(rename = "EnabledInvariants")]
    pub enabled_invariants: Option<CustomScannerConfig>,
}

fn keys_non_zero(k: &Option<Keys>) -> bool {
    k.as_ref().is_some_and(|k| {
        !k.uuid.is_empty() || k.min_page != 0 || k.max_page != 0 || k.extension != Extension::Empty
    })
}

impl ScanResult {
    /// Go `(*ScanResult).Empty`.
    pub fn empty(&self) -> bool {
        if self.control_flow_failure.as_ref().is_some_and(|c| *c != ControlFlowFailure::default()) {
            return false;
        }
        if let Some(k) = &self.shard_scan_keys {
            if keys_non_zero(&k.corrupt) || keys_non_zero(&k.failed) {
                return false;
            }
        }
        true
    }
}

impl FixResult {
    /// Go `(*FixResult).Empty`.
    pub fn empty(&self) -> bool {
        if self.control_flow_failure.as_ref().is_some_and(|c| *c != ControlFlowFailure::default()) {
            return false;
        }
        if let Some(k) = &self.shard_fix_keys {
            if keys_non_zero(&k.fixed) || keys_non_zero(&k.failed) || keys_non_zero(&k.skipped) {
                return false;
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scan_result_empty_accepts_go_zero_keys() {
        let result: ScanResult = serde_json::from_value(serde_json::json!({
            "ShardScanKeys": {
                "Corrupt": {"UUID": "", "MinPage": 0, "MaxPage": 0, "Extension": ""},
                "Failed": null
            },
            "ControlFlowFailure": null
        }))
        .unwrap();
        assert!(result.empty());
    }

    #[test]
    fn fix_result_with_only_an_extension_is_non_empty() {
        let result: FixResult = serde_json::from_value(serde_json::json!({
            "ShardFixKeys": {"Skipped": null, "Failed": null, "Fixed": {"Extension": "fixed"}},
            "ControlFlowFailure": null
        }))
        .unwrap();
        assert!(!result.empty());
    }
}
