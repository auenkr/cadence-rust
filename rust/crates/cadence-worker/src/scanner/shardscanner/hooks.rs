//! Go scanner/fixer hooks of `executions/concrete_execution.go`,
//! `executions/current_execution.go`, `executions/types.go` and
//! `timers/timers.go`, plus the per-type `ScannerConfig` dynamic params.
use std::sync::Arc;

use crate::dynconfig::WorkerDynamicConfig;
use crate::reconciliation::domain_cache::DomainCache;
use crate::reconciliation::fetcher::Retryer;
use crate::reconciliation::invariant::{Collection, Invariant, Manager};
use crate::reconciliation::invariants::{
    ConcreteExecutionExists, HistoryExists, InactiveDomainExists, OpenCurrentExecution,
    TimerInvalid,
};
use crate::reconciliation::stale_workflow::StaleWorkflow;
use crate::scanner as sc;

use super::types::{CustomScannerConfig, FixShardActivityParams, GenericScannerConfig};

pub const PERIOD_START_KEY: &str = "period_start";
pub const PERIOD_END_KEY: &str = "period_end";
const TIMER_INVALID: &str = "TimerInvalid";

/// Go `executions.ScanType` plus the timers scanner.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScanType {
    Concrete,
    Current,
    Timers,
}

/// Dynamic config keys and defaults of one Go `ScannerConfig.DynamicParams`.
struct Keys {
    scanner_enabled: &'static str,
    fixer_enabled: &'static str,
    concurrency: (&'static str, i64),
    page_size: &'static str,
    flush_threshold: &'static str,
    activity_batch_size: &'static str,
    allow_domain: &'static str,
}

/// Go `strconv.ParseBool`.
#[allow(clippy::result_unit_err)]
pub fn parse_bool(v: &str) -> Result<bool, ()> {
    match v {
        "1" | "t" | "T" | "TRUE" | "true" | "True" => Ok(true),
        "0" | "f" | "F" | "FALSE" | "false" | "False" => Ok(false),
        _ => Err(()),
    }
}

/// Go `executions.ParseCollections`.
pub fn parse_collections(params: Option<&CustomScannerConfig>) -> Vec<Collection> {
    let mut out = Vec::new();
    for (k, v) in params.into_iter().flatten() {
        let Ok(c) = Collection::parse(k) else {
            continue;
        };
        if parse_bool(v) == Ok(true) {
            out.push(c);
        }
    }
    out
}

/// Go `strconv.Atoi`.
fn atoi(s: &str) -> Option<i64> {
    let digits = s.strip_prefix(['+', '-']).unwrap_or(s);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse().ok()
}

impl ScanType {
    pub const ALL: [ScanType; 3] = [ScanType::Concrete, ScanType::Current, ScanType::Timers];

    fn keys(self) -> Keys {
        match self {
            ScanType::Concrete => Keys {
                scanner_enabled: "worker.executionsScannerEnabled",
                fixer_enabled: "worker.concreteExecutionFixerEnabled",
                concurrency: ("worker.executionsScannerConcurrency", 25),
                page_size: "worker.executionsScannerPersistencePageSize",
                flush_threshold: "worker.executionsScannerBlobstoreFlushThreshold",
                activity_batch_size: "worker.executionsScannerActivityBatchSize",
                allow_domain: "worker.concreteExecutionFixerDomainAllow",
            },
            ScanType::Current => Keys {
                scanner_enabled: "worker.currentExecutionsScannerEnabled",
                fixer_enabled: "worker.currentExecutionFixerEnabled",
                concurrency: ("worker.currentExecutionsConcurrency", 25),
                page_size: "worker.currentExecutionsPersistencePageSize",
                flush_threshold: "worker.currentExecutionsBlobstoreFlushThreshold",
                activity_batch_size: "worker.currentExecutionsActivityBatchSize",
                allow_domain: "worker.currentExecutionFixerDomainAllow",
            },
            ScanType::Timers => Keys {
                scanner_enabled: "worker.timersScannerEnabled",
                fixer_enabled: "worker.timersFixerEnabled",
                concurrency: ("worker.timersScannerConcurrency", 5),
                page_size: "worker.timersScannerPersistencePageSize",
                flush_threshold: "worker.timersScannerBlobstoreFlushThreshold",
                activity_batch_size: "worker.timersScannerActivityBatchSize",
                allow_domain: "worker.timersFixerDomainAllow",
            },
        }
    }

    pub fn scanner_wf_type(self) -> &'static str {
        match self {
            ScanType::Concrete => sc::CONCRETE_EXECUTIONS_WORKFLOW_TYPE,
            ScanType::Current => sc::CURRENT_EXECUTIONS_WORKFLOW_TYPE,
            ScanType::Timers => sc::TIMERS_WORKFLOW_TYPE,
        }
    }

    pub fn fixer_wf_type(self) -> &'static str {
        match self {
            ScanType::Concrete => sc::CONCRETE_EXECUTIONS_FIXER_WORKFLOW_TYPE,
            ScanType::Current => sc::CURRENT_EXECUTIONS_FIXER_WORKFLOW_TYPE,
            ScanType::Timers => sc::TIMERS_FIXER_WORKFLOW_TYPE,
        }
    }

    pub fn scanner_enabled(self, d: &WorkerDynamicConfig) -> bool {
        d.bool(self.keys().scanner_enabled, false)
    }

    pub fn fixer_enabled(self, d: &WorkerDynamicConfig) -> bool {
        d.bool(self.keys().fixer_enabled, false)
    }

    /// Go `GenericScannerConfig` from `DynamicParams` (scanner config activity).
    pub fn generic_config(self, d: &WorkerDynamicConfig) -> GenericScannerConfig {
        let k = self.keys();
        GenericScannerConfig {
            enabled: d.bool(k.scanner_enabled, false),
            concurrency: d.int(k.concurrency.0, k.concurrency.1) as i32,
            page_size: d.int(k.page_size, 1000) as i32,
            blobstore_flush_threshold: d.int(k.flush_threshold, 100) as i32,
            activity_batch_size: d.int(k.activity_batch_size, 25) as i32,
        }
    }

    /// Go `DynamicParams.AllowDomain` (filtered by domain name).
    pub fn allow_domain(self, d: &WorkerDynamicConfig, domain: &str) -> bool {
        d.bool_domain(self.keys().allow_domain, domain, false)
    }

    /// Go `ScanType.ToInvariants` applied to the retryer and domain cache.
    fn invariants(
        self,
        collections: &[Collection],
        pr: &Retryer,
        dc: &Arc<dyn DomainCache>,
    ) -> Vec<Arc<dyn Invariant>> {
        let mut ivs: Vec<Arc<dyn Invariant>> = Vec::new();
        for c in collections {
            let (pr, dc) = (pr.clone(), dc.clone());
            match (self, c) {
                (ScanType::Concrete, Collection::Domain) => {
                    ivs.push(Arc::new(InactiveDomainExists { pr, dc }))
                }
                (ScanType::Concrete, Collection::History) => {
                    ivs.push(Arc::new(HistoryExists { pr, dc }))
                }
                (ScanType::Concrete, Collection::Stale) => {
                    ivs.push(Arc::new(StaleWorkflow { pr, dc }))
                }
                (ScanType::Concrete, Collection::MutableState) => {
                    ivs.push(Arc::new(OpenCurrentExecution { pr, dc }))
                }
                (ScanType::Current, Collection::MutableState) => {
                    ivs.push(Arc::new(ConcreteExecutionExists { pr, dc }))
                }
                _ => {}
            }
        }
        ivs
    }

    /// Go `ScannerHooks.Manager`.
    pub fn scanner_manager(
        self,
        pr: &Retryer,
        scanner_config: Option<&CustomScannerConfig>,
        dc: &Arc<dyn DomainCache>,
    ) -> Manager {
        match self {
            ScanType::Timers => Manager::new(vec![Arc::new(TimerInvalid {
                pr: pr.clone(),
                dc: dc.clone(),
            })]),
            _ => Manager::new(self.invariants(&parse_collections(scanner_config), pr, dc)),
        }
    }

    /// Go `FixerHooks.InvariantManager` (current executions reuse the
    /// concrete fixer manager). An invalid collection name panics as in Go.
    pub fn fixer_manager(
        self,
        pr: &Retryer,
        params: &FixShardActivityParams,
        dc: &Arc<dyn DomainCache>,
    ) -> Manager {
        if self == ScanType::Timers {
            return Manager::new(vec![Arc::new(TimerInvalid {
                pr: pr.clone(),
                dc: dc.clone(),
            })]);
        }
        let mut collections = Vec::new();
        for (k, v) in params.enabled_invariants.iter().flatten() {
            if v == "true" {
                match Collection::parse(k) {
                    Ok(c) => collections.push(c),
                    Err(e) => panic!("invalid collection name: {e}"),
                }
            }
        }
        Manager::new(ScanType::Concrete.invariants(&collections, pr, dc))
    }

    /// Go `ScannerHooks.GetScannerConfig`.
    pub fn scanner_custom_config(self, d: &WorkerDynamicConfig) -> CustomScannerConfig {
        let mut res = CustomScannerConfig::new();
        let mut set = |key: &str, default: bool, c: Collection| {
            if d.bool(key, default) {
                res.insert(c.name(), "true".into());
            }
        };
        match self {
            ScanType::Concrete => {
                set(
                    "worker.executionsScannerInvariantCollectionHistory",
                    true,
                    Collection::History,
                );
                set(
                    "worker.executionsScannerInvariantCollectionMutableState",
                    true,
                    Collection::MutableState,
                );
                set(
                    "worker.executionsScannerInvariantCollectionStale",
                    false,
                    Collection::Stale,
                );
            }
            ScanType::Current => {
                set(
                    "worker.currentExecutionsScannerInvariantCollectionHistory",
                    true,
                    Collection::History,
                );
                set(
                    "worker.currentExecutionsInvariantCollectionMutableState",
                    true,
                    Collection::MutableState,
                );
            }
            ScanType::Timers => {
                res.insert(
                    PERIOD_START_KEY.into(),
                    d.int("worker.timersScannerPeriodStart", 24).to_string(),
                );
                res.insert(
                    PERIOD_END_KEY.into(),
                    d.int("worker.timersScannerPeriodEnd", 3).to_string(),
                );
            }
        }
        res
    }

    /// Go `FixerHooks.GetFixerConfig` (nil for current executions).
    pub fn fixer_custom_config(self, d: &WorkerDynamicConfig) -> Option<CustomScannerConfig> {
        let mut res = CustomScannerConfig::new();
        match self {
            ScanType::Concrete => {
                for (key, default, c) in [
                    (
                        "worker.executionsFixerInvariantCollectionHistory",
                        true,
                        Collection::History,
                    ),
                    (
                        "worker.executionsFixerInvariantCollectionMutableState",
                        true,
                        Collection::MutableState,
                    ),
                    (
                        "worker.executionsFixerInvariantCollectionStale",
                        false,
                        Collection::Stale,
                    ),
                ] {
                    res.insert(c.name(), d.bool(key, default).to_string());
                }
            }
            ScanType::Current => return None,
            ScanType::Timers => {
                res.insert(TIMER_INVALID.into(), "true".into());
            }
        }
        Some(res)
    }

    /// Go timers `Iterator` window: `[now+start h, now+start h+end h)`.
    /// Returns None where Go returns a nil iterator (Atoi failure).
    pub fn timer_window(
        scanner_config: Option<&CustomScannerConfig>,
        now_ns: i64,
    ) -> Option<(i64, i64)> {
        let get = |k: &str| {
            scanner_config
                .and_then(|c| c.get(k))
                .map(String::as_str)
                .unwrap_or("")
        };
        let start = atoi(get(PERIOD_START_KEY))?;
        let end = atoi(get(PERIOD_END_KEY))?;
        const HOUR: i64 = 3_600_000_000_000;
        let start_at = now_ns.wrapping_add(HOUR.wrapping_mul(start));
        Some((start_at, start_at.wrapping_add(HOUR.wrapping_mul(end))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_collections_skips_invalid_and_false() {
        let mut c = CustomScannerConfig::new();
        c.insert("CollectionHistory".into(), "true".into());
        c.insert("CollectionStale".into(), "false".into());
        c.insert("bogus".into(), "true".into());
        c.insert("CollectionMutableState".into(), "T".into());
        let got = parse_collections(Some(&c));
        assert_eq!(got, vec![Collection::History, Collection::MutableState]);
    }

    #[test]
    fn timer_window_requires_ints() {
        let mut c = CustomScannerConfig::new();
        c.insert(PERIOD_START_KEY.into(), "24".into());
        assert_eq!(ScanType::timer_window(Some(&c), 0), None);
        c.insert(PERIOD_END_KEY.into(), "3".into());
        let h = 3_600_000_000_000i64;
        assert_eq!(
            ScanType::timer_window(Some(&c), 5),
            Some((5 + 24 * h, 5 + 27 * h))
        );
    }
}
