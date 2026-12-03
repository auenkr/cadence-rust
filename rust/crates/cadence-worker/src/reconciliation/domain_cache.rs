//! The slice of Go `cache.DomainCache` used by the invariants.
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use cadence_persistence::matching_domain_metadata::DomainMetadataPersistence;

/// Go `persistence.DomainStatusDeprecated` / `DomainStatusDeleted`.
pub const DOMAIN_STATUS_DEPRECATED: i32 = 1;
pub const DOMAIN_STATUS_DELETED: i32 = 2;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DomainEntry {
    pub id: String,
    pub name: String,
    pub status: i32,
    pub retention_days: i32,
    /// Go `DomainInfo.Data`.
    pub data: HashMap<String, String>,
}

/// Go `cache.SampleRetentionKey` / `cache.SampleRateKey`.
pub const SAMPLE_RETENTION_KEY: &str = "sample_retention_days";
pub const SAMPLE_RATE_KEY: &str = "sample_retention_rate";

fn fnv32a(b: &[u8]) -> u32 {
    let mut h: u32 = 0x811c9dc5;
    for x in b {
        h ^= *x as u32;
        h = h.wrapping_mul(0x01000193);
    }
    h
}

impl DomainEntry {
    /// Go `DomainCacheEntry.IsSampledForLongerRetention`.
    pub fn is_sampled_for_longer_retention(&self, workflow_id: &str) -> bool {
        if let Some(v) = self.data.get(SAMPLE_RATE_KEY) {
            let Ok(rate) = v.parse::<f64>() else { return false };
            let r = (fnv32a(workflow_id.as_bytes()) % 1000) as f64 / 1000.0;
            if r < rate {
                return true;
            }
        }
        false
    }

    /// Go `DomainCacheEntry.GetRetentionDays`.
    pub fn get_retention_days(&self, workflow_id: &str) -> i32 {
        if self.is_sampled_for_longer_retention(workflow_id) {
            if let Some(v) = self.data.get(SAMPLE_RETENTION_KEY) {
                return match v.parse::<i64>() {
                    Ok(d) if d >= self.retention_days as i64 => d as i32,
                    _ => self.retention_days,
                };
            }
        }
        self.retention_days
    }
}

pub trait DomainCache: Send + Sync {
    fn get_domain_by_id(&self, id: &str) -> Result<DomainEntry, String>;
    fn get_domain_name(&self, id: &str) -> Result<String, String> {
        self.get_domain_by_id(id).map(|d| d.name)
    }
}

/// Persistence-backed cache; entries refresh after Go's 10s domain cache
/// refresh interval.
pub struct PersistenceDomainCache {
    md: Arc<dyn DomainMetadataPersistence>,
    entries: Mutex<HashMap<String, (Instant, DomainEntry)>>,
}

const REFRESH: Duration = Duration::from_secs(10);

impl PersistenceDomainCache {
    pub fn new(md: Arc<dyn DomainMetadataPersistence>) -> Self {
        Self { md, entries: Mutex::default() }
    }
}

impl DomainCache for PersistenceDomainCache {
    fn get_domain_by_id(&self, id: &str) -> Result<DomainEntry, String> {
        if let Some((at, e)) = self.entries.lock().unwrap().get(id) {
            if at.elapsed() < REFRESH {
                return Ok(e.clone());
            }
        }
        let d = self.md.get_domain(None, Some(id))?;
        let e = DomainEntry {
            id: id.to_string(),
            name: d.info.name.clone(),
            status: d.status_raw,
            retention_days: d.configuration.workflow_execution_retention_period_in_days,
            data: d.info.data.clone().unwrap_or_default(),
        };
        self.entries.lock().unwrap().insert(id.to_string(), (Instant::now(), e.clone()));
        Ok(e)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fnv_matches_go() {
        assert_eq!(fnv32a(b""), 0x811c9dc5);
        assert_eq!(fnv32a(b"a"), 0xe40c292c);
    }

    #[test]
    fn sampled_retention() {
        let mut e = DomainEntry { retention_days: 3, ..Default::default() };
        assert_eq!(e.get_retention_days("wf"), 3);
        e.data.insert(SAMPLE_RATE_KEY.into(), "1.0".into());
        e.data.insert(SAMPLE_RETENTION_KEY.into(), "30".into());
        assert_eq!(e.get_retention_days("wf"), 30);
        e.data.insert(SAMPLE_RETENTION_KEY.into(), "1".into());
        assert_eq!(e.get_retention_days("wf"), 3);
        e.data.insert(SAMPLE_RATE_KEY.into(), "0".into());
        assert_eq!(e.get_retention_days("wf"), 3);
    }
}
