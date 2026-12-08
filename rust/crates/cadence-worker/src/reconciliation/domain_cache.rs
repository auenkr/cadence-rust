//! The slice of Go `cache.DomainCache` used by the invariants.
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use cadence_persistence::matching_domain_metadata::{DomainMetadataPersistence, DomainReadError};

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
            let Ok(rate) = v.parse::<f64>() else {
                return false;
            };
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
    fn get_domain(&self, id: &str) -> Result<DomainEntry, DomainReadError>;

    fn get_domain_by_id(&self, id: &str) -> Result<DomainEntry, String> {
        self.get_domain(id).map_err(|error| match error {
            DomainReadError::NotFound(message) | DomainReadError::Other(message) => message,
        })
    }

    fn get_domain_name(&self, id: &str) -> Result<String, String> {
        self.get_domain_by_id(id).map(|d| d.name)
    }
}

const NEGATIVE_TTL: Duration = Duration::from_secs(10);
const MAX_NEGATIVE_ENTRIES: usize = 1000;

/// One cache per scan or fix activity. Cache only typed misses.
pub struct NegativeDomainCache {
    inner: Arc<dyn DomainCache>,
    missing: Mutex<HashMap<String, MissingDomain>>,
}

struct MissingDomain {
    error: String,
    expires: Instant,
    last_used: Instant,
}

impl NegativeDomainCache {
    pub fn new(inner: Arc<dyn DomainCache>) -> Self {
        Self {
            inner,
            missing: Mutex::default(),
        }
    }
}

impl DomainCache for NegativeDomainCache {
    fn get_domain(&self, id: &str) -> Result<DomainEntry, DomainReadError> {
        let now = Instant::now();
        {
            let mut missing = self.missing.lock().expect("negative domain cache lock");
            if let Some(entry) = missing.get_mut(id) {
                if now < entry.expires {
                    entry.last_used = now;
                    return Err(DomainReadError::NotFound(entry.error.clone()));
                }
                missing.remove(id);
            }
        }
        let result = self.inner.get_domain(id);
        if let Err(DomainReadError::NotFound(error)) = &result {
            let now = Instant::now();
            let mut missing = self.missing.lock().expect("negative domain cache lock");
            if missing.len() == MAX_NEGATIVE_ENTRIES && !missing.contains_key(id) {
                let oldest = missing
                    .iter()
                    .min_by_key(|(_, entry)| (entry.expires > now, entry.last_used))
                    .expect("full negative domain cache")
                    .0
                    .clone();
                missing.remove(&oldest);
            }
            missing.insert(
                id.to_string(),
                MissingDomain {
                    error: error.clone(),
                    expires: now + NEGATIVE_TTL,
                    last_used: now,
                },
            );
        }
        result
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
        Self {
            md,
            entries: Mutex::default(),
        }
    }
}

impl DomainCache for PersistenceDomainCache {
    fn get_domain(&self, id: &str) -> Result<DomainEntry, DomainReadError> {
        if let Some((at, e)) = self.entries.lock().unwrap().get(id) {
            if at.elapsed() < REFRESH {
                return Ok(e.clone());
            }
        }
        let d = self.md.get_domain_typed(None, Some(id))?;
        let e = DomainEntry {
            id: id.to_string(),
            name: d.info.name.clone(),
            status: d.status_raw,
            retention_days: d.configuration.workflow_execution_retention_period_in_days,
            data: d.info.data.clone().unwrap_or_default(),
        };
        self.entries
            .lock()
            .unwrap()
            .insert(id.to_string(), (Instant::now(), e.clone()));
        Ok(e)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Default)]
    struct MissingDomains {
        reads: AtomicUsize,
    }

    impl DomainCache for MissingDomains {
        fn get_domain(&self, id: &str) -> Result<DomainEntry, DomainReadError> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            if id == "unavailable" {
                return Err(DomainReadError::Other(id.to_owned()));
            }
            Err(DomainReadError::NotFound(id.to_owned()))
        }
    }

    #[test]
    fn negative_cache_reuses_only_missing_domains_until_expiry() {
        let store = Arc::new(MissingDomains::default());
        let cache = NegativeDomainCache::new(store.clone());
        for _ in 0..2 {
            assert!(matches!(
                cache.get_domain("missing"),
                Err(DomainReadError::NotFound(_))
            ));
            assert!(matches!(
                cache.get_domain("unavailable"),
                Err(DomainReadError::Other(_))
            ));
        }
        assert_eq!(store.reads.load(Ordering::SeqCst), 3);
        cache
            .missing
            .lock()
            .unwrap()
            .get_mut("missing")
            .unwrap()
            .expires = Instant::now();
        assert!(cache.get_domain_by_id("missing").is_err());
        assert_eq!(store.reads.load(Ordering::SeqCst), 4);
    }

    #[test]
    fn fnv_matches_go() {
        assert_eq!(fnv32a(b""), 0x811c9dc5);
        assert_eq!(fnv32a(b"a"), 0xe40c292c);
    }

    #[test]
    fn sampled_retention() {
        let mut e = DomainEntry {
            retention_days: 3,
            ..Default::default()
        };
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
