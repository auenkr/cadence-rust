//! Go `shardscanner/aggregators.go`.
use std::collections::{BTreeMap, HashMap};

use super::types::*;
use crate::reconciliation::store::Keys;
use crate::scanner::pagination::{self, paginate_shards};

pub struct ShardFixResultAggregator {
    min_shard: i32,
    max_shard: i32,
    reports: HashMap<i32, FixReport>,
    domain_stats: BTreeMap<String, FixStats>,
    status: ShardStatusResult,
    status_summary: ShardStatusSummaryResult,
    aggregation: AggregateFixReportResult,
}

impl ShardFixResultAggregator {
    pub fn new(corrupt_keys: &[CorruptedKeysEntry], min_shard: i32, max_shard: i32) -> Self {
        let mut status = ShardStatusResult::new();
        for s in corrupt_keys {
            status.insert(s.shard_id, SHARD_STATUS_RUNNING.into());
        }
        let mut status_summary = ShardStatusSummaryResult::new();
        status_summary.insert(SHARD_STATUS_RUNNING.into(), corrupt_keys.len() as i64);
        status_summary.insert(SHARD_STATUS_SUCCESS.into(), 0);
        status_summary.insert(SHARD_STATUS_CONTROL_FLOW_FAILURE.into(), 0);
        Self {
            min_shard,
            max_shard,
            reports: HashMap::new(),
            domain_stats: BTreeMap::new(),
            status,
            status_summary,
            aggregation: FixStats::default(),
        }
    }

    pub fn get_status_summary(&self) -> ShardStatusSummaryResult {
        self.status_summary.clone()
    }

    pub fn get_aggregation(&self) -> AggregateFixReportResult {
        self.aggregation.clone()
    }

    pub fn get_status_result(&self, req: PaginatedShardQueryRequest) -> Result<ShardStatusQueryResult, String> {
        get_status_result(self.min_shard, self.max_shard, req, &self.status)
    }

    pub fn get_domain_status(&self, req: DomainReportQueryRequest) -> Result<DomainFixReportQueryResult, String> {
        let reports = match &req.domain_id {
            None => self
                .domain_stats
                .iter()
                .map(|(d, s)| DomainFixStats { domain_id: d.clone(), stats: s.clone() })
                .collect(),
            Some(d) => match self.domain_stats.get(d) {
                Some(s) => vec![DomainFixStats { domain_id: d.clone(), stats: s.clone() }],
                None => return Err(domain_missing(d)),
            },
        };
        Ok(DomainFixReportQueryResult { reports })
    }

    pub fn add_report(&mut self, report: FixReport) {
        self.reports.insert(report.shard_id, report.clone());
        *self.status_summary.entry(SHARD_STATUS_RUNNING.into()).or_default() -= 1;
        let st = if report.result.control_flow_failure.is_some() {
            SHARD_STATUS_CONTROL_FLOW_FAILURE
        } else {
            SHARD_STATUS_SUCCESS
        };
        self.status.insert(report.shard_id, st.into());
        *self.status_summary.entry(st.into()).or_default() += 1;
        if report.result.shard_fix_keys.is_some() {
            let a = &mut self.aggregation;
            a.entities_count += report.stats.entities_count;
            a.skipped_count += report.stats.skipped_count;
            a.failed_count += report.stats.failed_count;
            a.fixed_count += report.stats.fixed_count;
        }
        if let Some(ds) = &report.domain_stats {
            for (domain_id, s) in ds {
                let agg = self.domain_stats.entry(domain_id.clone()).or_default();
                agg.entities_count += s.entities_count;
                agg.fixed_count += s.fixed_count;
                agg.skipped_count += s.skipped_count;
                agg.failed_count += s.failed_count;
            }
        }
    }

    pub fn get_report(&self, shard_id: i32) -> Result<FixReport, String> {
        if !self.status.contains_key(&shard_id) {
            return Err(format!("shard {shard_id} is not included in shards which will be processed"));
        }
        self.reports
            .get(&shard_id)
            .cloned()
            .ok_or_else(|| format!("shard {shard_id} has not finished yet, check back later for report"))
    }

    pub fn get_all_fix_results(&self) -> Result<BTreeMap<i32, FixResult>, String> {
        Ok(self.reports.iter().filter(|(_, v)| !v.result.empty()).map(|(k, v)| (*k, v.result.clone())).collect())
    }
}

pub struct ShardScanResultAggregator {
    min_shard: i32,
    max_shard: i32,
    reports: HashMap<i32, ScanReport>,
    domain_stats: BTreeMap<String, ScanStats>,
    status: ShardStatusResult,
    status_summary: ShardStatusSummaryResult,
    aggregation: AggregateScanReportResult,
    shard_sizes: ShardSizeQueryResult,
    corruption_keys: BTreeMap<i32, Keys>,
}

impl ShardScanResultAggregator {
    pub fn new(shards: &[i32], min_shard: i32, max_shard: i32) -> Self {
        let mut status = ShardStatusResult::new();
        for s in shards {
            status.insert(*s, SHARD_STATUS_RUNNING.into());
        }
        let mut status_summary = ShardStatusSummaryResult::new();
        status_summary.insert(SHARD_STATUS_SUCCESS.into(), 0);
        status_summary.insert(SHARD_STATUS_CONTROL_FLOW_FAILURE.into(), 0);
        status_summary.insert(SHARD_STATUS_RUNNING.into(), shards.len() as i64);
        Self {
            min_shard,
            max_shard,
            reports: HashMap::new(),
            domain_stats: BTreeMap::new(),
            status,
            status_summary,
            aggregation: ScanStats { corruption_by_type: Some(BTreeMap::new()), ..Default::default() },
            shard_sizes: Vec::new(),
            corruption_keys: BTreeMap::new(),
        }
    }

    pub fn get_status_summary(&self) -> ShardStatusSummaryResult {
        self.status_summary.clone()
    }

    pub fn get_aggregate_report(&self) -> AggregateScanReportResult {
        self.aggregation.clone()
    }

    pub fn get_shard_size_query_result(&self, req: ShardSizeQueryRequest) -> Result<ShardSizeQueryResult, String> {
        let len = self.shard_sizes.len() as i64;
        if req.start_index < 0 || req.start_index >= req.end_index || req.end_index > len {
            return Err(format!(
                "index out of bounds exception (required startIndex >= 0 && startIndex < endIndex && endIndex <= {len})"
            ));
        }
        if req.end_index - req.start_index > MAX_SHARD_QUERY_RESULT as i64 {
            return Err(format!("too many shards requested, the limit is {MAX_SHARD_QUERY_RESULT}"));
        }
        Ok(self.shard_sizes[req.start_index as usize..req.end_index as usize].to_vec())
    }

    pub fn get_corruption_keys(&self, req: PaginatedShardQueryRequest) -> Result<ShardCorruptKeysQueryResult, String> {
        let (result, token) = paginate(self.min_shard, self.max_shard, req, &self.corruption_keys)?;
        Ok(ShardCorruptKeysQueryResult { result, shard_query_pagination_token: token })
    }

    pub fn get_status_result(&self, req: PaginatedShardQueryRequest) -> Result<ShardStatusQueryResult, String> {
        get_status_result(self.min_shard, self.max_shard, req, &self.status)
    }

    pub fn add_report(&mut self, report: ScanReport) {
        if report.result.shard_scan_keys.is_some() {
            self.insert_report_into_sizes(&report);
        }
        self.reports.insert(report.shard_id, report.clone());
        *self.status_summary.entry(SHARD_STATUS_RUNNING.into()).or_default() -= 1;
        let st = if report.result.control_flow_failure.is_some() {
            SHARD_STATUS_CONTROL_FLOW_FAILURE
        } else {
            SHARD_STATUS_SUCCESS
        };
        self.status.insert(report.shard_id, st.into());
        *self.status_summary.entry(st.into()).or_default() += 1;
        if let Some(keys) = &report.result.shard_scan_keys {
            let a = &mut self.aggregation;
            a.entities_count += report.stats.entities_count;
            a.corrupted_count += report.stats.corrupted_count;
            a.check_failed_count += report.stats.check_failed_count;
            let by_type = a.corruption_by_type.get_or_insert_with(BTreeMap::new);
            for (k, v) in report.stats.corruption_by_type.iter().flatten() {
                *by_type.entry(k.clone()).or_default() += v;
            }
            if let Some(c) = &keys.corrupt {
                self.corruption_keys.insert(report.shard_id, c.clone());
            }
        }
        if let Some(ds) = &report.domain_stats {
            for (domain_id, s) in ds {
                let agg = self
                    .domain_stats
                    .entry(domain_id.clone())
                    .or_insert_with(|| ScanStats { corruption_by_type: Some(BTreeMap::new()), ..Default::default() });
                agg.corrupted_count += s.corrupted_count;
                agg.check_failed_count += s.check_failed_count;
                agg.entities_count += s.entities_count;
                let by_type = agg.corruption_by_type.get_or_insert_with(BTreeMap::new);
                for (k, v) in s.corruption_by_type.iter().flatten() {
                    *by_type.entry(k.clone()).or_default() += v;
                }
            }
        }
    }

    fn insert_report_into_sizes(&mut self, report: &ScanReport) {
        let tuple = ShardSizeTuple { shard_id: report.shard_id, entities_count: report.stats.entities_count };
        let mut i = 0;
        while i < self.shard_sizes.len() {
            if self.shard_sizes[i].entities_count < tuple.entities_count {
                break;
            }
            i += 1;
        }
        self.shard_sizes.insert(i, tuple);
    }

    /// Go `GetShardDistributionStats`.
    pub fn get_shard_distribution_stats(&self) -> ShardDistributionStats {
        let s = &self.shard_sizes;
        if s.is_empty() {
            return ShardDistributionStats::default();
        }
        let n = s.len() as f64;
        let at = |f: f64| s[(n * f) as usize].entities_count;
        ShardDistributionStats {
            max: s[0].entities_count,
            median: at(0.5),
            min: s[s.len() - 1].entities_count,
            p90: at(0.1),
            p75: at(0.25),
            p25: at(0.75),
            p10: at(0.9),
        }
    }

    pub fn shard_sizes_len(&self) -> usize {
        self.shard_sizes.len()
    }

    pub fn get_report(&self, shard_id: i32) -> Result<ScanReport, String> {
        if !self.status.contains_key(&shard_id) {
            return Err(format!("shard {shard_id} is not included in shards which will be processed"));
        }
        self.reports
            .get(&shard_id)
            .cloned()
            .ok_or_else(|| format!("shard {shard_id} has not finished yet, check back later for report"))
    }

    pub fn get_domain_status(&self, req: DomainReportQueryRequest) -> Result<DomainScanReportQueryResult, String> {
        let reports = match &req.domain_id {
            None => self
                .domain_stats
                .iter()
                .map(|(d, s)| DomainScanStats { domain_id: d.clone(), stats: s.clone() })
                .collect(),
            Some(d) => match self.domain_stats.get(d) {
                Some(s) => vec![DomainScanStats { domain_id: d.clone(), stats: s.clone() }],
                None => return Err(domain_missing(d)),
            },
        };
        Ok(DomainScanReportQueryResult { reports })
    }

    pub fn get_all_scan_results(&self) -> Result<BTreeMap<i32, ScanResult>, String> {
        Ok(self.reports.iter().filter(|(_, v)| !v.result.empty()).map(|(k, v)| (*k, v.result.clone())).collect())
    }
}

/// Go formats the `*string` with `%v`, which prints a pointer address; the
/// domain ID is the only stable value to report.
fn domain_missing(d: &str) -> String {
    format!("domain {d} does not exist or relevant stats have not been reported yet")
}

fn paginate<T: Clone>(
    min: i32,
    max: i32,
    req: PaginatedShardQueryRequest,
    values: &BTreeMap<i32, T>,
) -> Result<(BTreeMap<i32, T>, ShardQueryPaginationToken), String> {
    let page = paginate_shards(
        min,
        max,
        pagination::PaginatedShardQueryRequest {
            starting_shard_id: req.starting_shard_id,
            limit_shards: req.limit_shards,
        },
        values,
    )?;
    Ok((
        page.result,
        ShardQueryPaginationToken {
            next_shard_id: page.pagination.next_shard_id,
            is_done: page.pagination.is_done,
        },
    ))
}

fn get_status_result(
    min: i32,
    max: i32,
    req: PaginatedShardQueryRequest,
    status: &ShardStatusResult,
) -> Result<ShardStatusQueryResult, String> {
    let (result, token) = paginate(min, max, req, status)?;
    Ok(ShardStatusQueryResult { result, shard_query_pagination_token: token })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn report(shard: i32, n: i64) -> ScanReport {
        ScanReport {
            shard_id: shard,
            stats: ScanStats { entities_count: n, ..Default::default() },
            result: ScanResult { shard_scan_keys: Some(ScanKeys::default()), control_flow_failure: None },
            domain_stats: None,
        }
    }

    #[test]
    fn scan_aggregator_sizes_and_status() {
        let mut a = ShardScanResultAggregator::new(&[1, 2, 3, 5], 1, 5);
        assert_eq!(a.get_shard_distribution_stats(), ShardDistributionStats::default());
        a.add_report(report(1, 10));
        a.add_report(report(2, 30));
        a.add_report(report(3, 20));
        let req = serde_json::from_str(r#"{"EndIndex":3}"#).unwrap();
        let sizes = a.get_shard_size_query_result(req).unwrap();
        assert_eq!(sizes.iter().map(|t| t.shard_id).collect::<Vec<_>>(), vec![2, 3, 1]);
        let st = a.get_status_result(PaginatedShardQueryRequest { starting_shard_id: None, limit_shards: Some(2) }).unwrap();
        assert_eq!(st.result.len(), 2);
        assert_eq!(st.shard_query_pagination_token.next_shard_id, Some(3));
        assert_eq!(a.get_status_summary()[SHARD_STATUS_RUNNING], 1);
        assert!(a.get_report(4).is_err());
        assert!(a.get_report(5).unwrap_err().contains("has not finished"));
        let d = a.get_shard_distribution_stats();
        assert_eq!((d.max, d.min, d.median), (30, 10, 20));
    }

    #[test]
    fn paginated_queries_finish_at_maximum_shard_id() {
        let a = ShardScanResultAggregator::new(&[i32::MAX], i32::MAX - 1, i32::MAX);
        let request = PaginatedShardQueryRequest {
            starting_shard_id: None,
            limit_shards: Some(1),
        };
        let status = a.get_status_result(request).unwrap();
        assert_eq!(status.result[&i32::MAX], SHARD_STATUS_RUNNING);
        assert!(status.shard_query_pagination_token.is_done);
        assert_eq!(status.shard_query_pagination_token.next_shard_id, None);

        let keys = a.get_corruption_keys(request).unwrap();
        assert!(keys.result.is_empty());
        assert!(keys.shard_query_pagination_token.is_done);
    }
}
