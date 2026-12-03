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
        };
        self.entries.lock().unwrap().insert(id.to_string(), (Instant::now(), e.clone()));
        Ok(e)
    }
}
