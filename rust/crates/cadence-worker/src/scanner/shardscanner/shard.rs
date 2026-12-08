//! Go `shardscanner/scanner.go` (`ShardScanner.Scan`) and `fixer.go`
//! (`ShardFixer.Fix`).
use std::collections::BTreeMap;
use std::sync::Arc;

use cadence_persistence::matching_domain_metadata::DomainReadError;

use crate::metrics::{inc_counter, Sink};
use crate::reconciliation::blobstore::Client;
use crate::reconciliation::domain_cache::DomainCache;
use crate::reconciliation::entity::Entity;
use crate::reconciliation::invariant::{CheckResultType, FixResultType, Manager, ManagerFixResult};
use crate::reconciliation::store::{
    BlobstoreIterator, BlobstoreWriter, Extension, FixOutputEntity, ScanOutputEntity,
};

use super::iterator::PageIterator;
use super::types::*;

pub const SHARD_SCANNER_SCAN: &str = "shardscanner_scan";
pub const SHARD_SCANNER_FIX: &str = "shardscanner_fix";

/// Go `metricWithUnknown`.
pub fn tag_value(v: &str) -> &str {
    if v.is_empty() {
        "_unknown_"
    } else {
        v
    }
}

/// Metric scope: Go `ctx.Scope.Tagged(...)` — operation plus extra tags.
#[derive(Clone)]
pub struct Scope {
    pub sink: Sink,
    pub operation: String,
    pub tags: Vec<(String, String)>,
}

impl Scope {
    fn inc_tagged(&self, name: &'static str, extra: &[(&str, &str)]) {
        let mut all: Vec<(&str, &str)> = Vec::new();
        for (k, v) in &self.tags {
            if !extra.iter().any(|(ek, _)| ek == k) {
                all.push((k.as_str(), v.as_str()));
            }
        }
        all.extend_from_slice(extra);
        inc_counter(&*self.sink, &self.operation, name, &all);
    }
}

fn cff(info: &str, details: String) -> Option<ControlFlowFailure> {
    Some(ControlFlowFailure {
        info: info.into(),
        info_details: details,
    })
}

pub struct ShardScanner<E> {
    pub shard_id: i32,
    pub itr: PageIterator<E>,
    pub failed_writer: BlobstoreWriter<ScanOutputEntity<E>>,
    pub corrupted_writer: BlobstoreWriter<ScanOutputEntity<E>>,
    pub manager: Manager,
    pub scope: Scope,
    pub domain_cache: Arc<dyn DomainCache>,
}

impl<E: Entity> ShardScanner<E> {
    /// Go `NewScanner`; both writers share one uuid.
    pub fn new(
        shard_id: i32,
        itr: PageIterator<E>,
        client: Arc<dyn Client>,
        flush_threshold: usize,
        manager: Manager,
        scope: Scope,
        domain_cache: Arc<dyn DomainCache>,
    ) -> Self {
        let id = uuid::Uuid::new_v4().to_string();
        Self {
            shard_id,
            itr,
            failed_writer: BlobstoreWriter::new(
                id.clone(),
                Extension::Failed,
                client.clone(),
                flush_threshold,
            ),
            corrupted_writer: BlobstoreWriter::new(
                id,
                Extension::Corrupted,
                client,
                flush_threshold,
            ),
            manager,
            scope,
            domain_cache,
        }
    }

    pub async fn scan(mut self, progress: &mut (dyn FnMut() + Send)) -> ScanReport {
        let mut result = ScanReport {
            shard_id: self.shard_id,
            stats: ScanStats {
                corruption_by_type: Some(BTreeMap::new()),
                ..Default::default()
            },
            ..Default::default()
        };
        while self.itr.has_next() {
            progress();
            let execution = match self.itr.next().await {
                Ok(e) => e,
                Err(e) => {
                    result.result.control_flow_failure =
                        cff("persistence iterator returned error", e);
                    return result;
                }
            };
            let check = self.manager.run_checks(&execution.clone().into_any()).await;
            let domain_id = execution.domain_id().to_string();
            let domain_name = match self.domain_cache.get_domain(&domain_id) {
                Ok(domain) => domain.name,
                Err(DomainReadError::NotFound(_)) => String::new(),
                Err(DomainReadError::Other(e)) => {
                    result.result.control_flow_failure =
                        cff("failed to get domain name from cache", e);
                    return result;
                }
            };
            result.stats.entities_count += 1;
            let invariant_name = check.determining_invariant_type.clone().unwrap_or_default();
            let res = serde_json::to_value(check.check_result_type)
                .ok()
                .and_then(|v| v.as_str().map(String::from))
                .unwrap_or_default();
            self.scope.inc_tagged(
                SHARD_SCANNER_SCAN,
                &[
                    ("domain", tag_value(&domain_name)),
                    ("invariantType", tag_value(&invariant_name)),
                    ("shardscanner_scan_result", tag_value(&res)),
                ],
            );
            match check.check_result_type {
                CheckResultType::Healthy => {}
                CheckResultType::Corrupted => {
                    let inv = check.determining_invariant_type.clone().unwrap_or_default();
                    if let Err(e) = self
                        .corrupted_writer
                        .add(ScanOutputEntity {
                            execution,
                            result: check,
                        })
                        .await
                    {
                        result.result.control_flow_failure =
                            cff("blobstore add failed for corrupted execution check", e);
                        return result;
                    }
                    result.stats.corrupted_count += 1;
                    *result
                        .stats
                        .corruption_by_type
                        .get_or_insert_with(BTreeMap::new)
                        .entry(inv)
                        .or_default() += 1;
                }
                CheckResultType::Failed => {
                    if let Err(e) = self
                        .failed_writer
                        .add(ScanOutputEntity {
                            execution,
                            result: check,
                        })
                        .await
                    {
                        result.result.control_flow_failure =
                            cff("blobstore add failed for failed execution check", e);
                        return result;
                    }
                    result.stats.check_failed_count += 1;
                }
            }
        }
        if let Err(e) = self.failed_writer.flush().await {
            result.result.control_flow_failure =
                cff("failed to flush for failed execution checks", e);
            return result;
        }
        if let Err(e) = self.corrupted_writer.flush().await {
            result.result.control_flow_failure =
                cff("failed to flush for corrupted execution checks", e);
            return result;
        }
        result.result.shard_scan_keys = Some(ScanKeys {
            corrupt: self.corrupted_writer.flushed_keys(),
            failed: self.failed_writer.flushed_keys(),
        });
        result
    }
}

pub type AllowDomain = Arc<dyn Fn(&str) -> bool + Send + Sync>;

pub struct ShardFixer<E> {
    pub shard_id: i32,
    pub itr: BlobstoreIterator<E>,
    pub skipped_writer: BlobstoreWriter<FixOutputEntity<E>>,
    pub failed_writer: BlobstoreWriter<FixOutputEntity<E>>,
    pub fixed_writer: BlobstoreWriter<FixOutputEntity<E>>,
    pub manager: Manager,
    pub domain_cache: Arc<dyn DomainCache>,
    pub allow_domain: AllowDomain,
    pub scope: Scope,
}

impl<E: Entity> ShardFixer<E> {
    /// Go `NewFixer`; the three writers share one uuid.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        shard_id: i32,
        manager: Manager,
        itr: BlobstoreIterator<E>,
        client: Arc<dyn Client>,
        flush_threshold: usize,
        domain_cache: Arc<dyn DomainCache>,
        allow_domain: AllowDomain,
        scope: Scope,
    ) -> Self {
        let id = uuid::Uuid::new_v4().to_string();
        Self {
            shard_id,
            itr,
            skipped_writer: BlobstoreWriter::new(
                id.clone(),
                Extension::Skipped,
                client.clone(),
                flush_threshold,
            ),
            failed_writer: BlobstoreWriter::new(
                id.clone(),
                Extension::Failed,
                client.clone(),
                flush_threshold,
            ),
            fixed_writer: BlobstoreWriter::new(id, Extension::Fixed, client, flush_threshold),
            manager,
            domain_cache,
            allow_domain,
            scope,
        }
    }

    pub async fn fix(mut self, progress: &mut (dyn FnMut() + Send)) -> FixReport {
        let mut result = FixReport {
            shard_id: self.shard_id,
            ..Default::default()
        };
        while self.itr.has_next() {
            progress();
            let soe = match self.itr.next_entity() {
                Ok(Some(s)) => s,
                Ok(None) => unreachable!("has_next guarantees an entity"),
                Err(e) => {
                    result.result.control_flow_failure =
                        cff("blobstore iterator returned error", e);
                    return result;
                }
            };
            let domain_id = soe.execution.domain_id().to_string();
            let domain_name = match self.domain_cache.get_domain(&domain_id) {
                Ok(domain) => domain.name,
                Err(DomainReadError::NotFound(_)) => String::new(),
                Err(DomainReadError::Other(e)) => {
                    result.result.control_flow_failure = cff("failed to get domain name", e);
                    return result;
                }
            };
            let fix = if (self.allow_domain)(&domain_name) {
                self.manager
                    .run_fixes(&soe.execution.clone().into_any())
                    .await
            } else {
                ManagerFixResult {
                    fix_result_type: FixResultType::Skipped,
                    determining_invariant_name: None,
                    fix_results: None,
                }
            };
            result.stats.entities_count += 1;
            let invariant_name = fix.determining_invariant_name.clone().unwrap_or_default();
            let res = serde_json::to_value(fix.fix_result_type)
                .ok()
                .and_then(|v| v.as_str().map(String::from))
                .unwrap_or_default();
            self.scope.inc_tagged(
                SHARD_SCANNER_FIX,
                &[
                    ("domain", tag_value(&domain_name)),
                    ("invariantType", tag_value(&invariant_name)),
                    ("shardscanner_fix_result", tag_value(&res)),
                ],
            );
            let kind = fix.fix_result_type;
            let foe = FixOutputEntity {
                execution: soe.execution.clone(),
                input: soe,
                result: fix,
            };
            match kind {
                FixResultType::Fixed => {
                    if let Err(e) = self.fixed_writer.add(foe).await {
                        result.result.control_flow_failure =
                            cff("blobstore add failed for fixed execution fix", e);
                        return result;
                    }
                    result.stats.fixed_count += 1;
                }
                FixResultType::Skipped => {
                    if let Err(e) = self.skipped_writer.add(foe).await {
                        result.result.control_flow_failure =
                            cff("blobstore add failed for skipped execution fix", e);
                        return result;
                    }
                    result.stats.skipped_count += 1;
                }
                FixResultType::Failed => {
                    if let Err(e) = self.failed_writer.add(foe).await {
                        result.result.control_flow_failure =
                            cff("blobstore add failed for failed execution fix", e);
                        return result;
                    }
                    result.stats.failed_count += 1;
                }
            }
        }
        if let Err(e) = self.fixed_writer.flush().await {
            result.result.control_flow_failure =
                cff("failed to flush for fixed execution fixes", e);
            return result;
        }
        if let Err(e) = self.skipped_writer.flush().await {
            result.result.control_flow_failure =
                cff("failed to flush for skipped execution fixes", e);
            return result;
        }
        if let Err(e) = self.failed_writer.flush().await {
            result.result.control_flow_failure =
                cff("failed to flush for failed execution fixes", e);
            return result;
        }
        result.result.shard_fix_keys = Some(FixKeys {
            fixed: self.fixed_writer.flushed_keys(),
            failed: self.failed_writer.flushed_keys(),
            skipped: self.skipped_writer.flushed_keys(),
        });
        result
    }
}
