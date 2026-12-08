//! Worker dynamic config: the Go file-based client (`dynamicconfig.filepath`,
//! re-read every `pollInterval`) feeding the typed property readers shared
//! with Frontend and Matching.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cadence_persistence::dynamic_config as dc;
use cadence_service_core::admin::DynamicConfigOverlay;
use cadence_service_core::config::{Config, DynamicConfigProvider};

#[derive(Clone, Default)]
pub struct WorkerDynamicConfig {
    overlay: Arc<Mutex<DynamicConfigOverlay>>,
}

impl std::fmt::Debug for WorkerDynamicConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("WorkerDynamicConfig")
    }
}

impl WorkerDynamicConfig {
    /// Load the configured file-based client; other providers fall back to defaults.
    pub fn load(svc: &Config) -> anyhow::Result<Self> {
        let this = Self::default();
        if let DynamicConfigProvider::FileBased(file) = svc.dynamic_config_provider()? {
            let path = file.filepath.clone();
            let config = DynamicConfigOverlay::from_file(&path)
                .map_err(|e| anyhow::anyhow!("loading dynamic config {path:?}: {e}"))?;
            *this.overlay.lock().unwrap_or_else(|e| e.into_inner()) = config;
            let poll = cadence_service_core::config::parse_go_duration(&file.poll_interval)
                .ok()
                .filter(|n| *n > 0)
                .map_or(Duration::from_secs(10), |n| Duration::from_nanos(n as u64));
            let overlay = this.overlay.clone();
            if tokio::runtime::Handle::try_current().is_ok() {
                tokio::spawn(async move {
                    loop {
                        tokio::time::sleep(poll).await;
                        if let Ok(o) = DynamicConfigOverlay::from_file(&path) {
                            *overlay.lock().unwrap_or_else(|e| e.into_inner()) = o;
                        }
                    }
                });
            }
        }
        Ok(this)
    }

    /// Test helper: overlay from Go file-based YAML text.
    #[cfg(test)]
    pub(crate) fn from_yaml_for_test(yaml: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "worker-dyn-{}-{}.yaml",
            std::process::id(),
            yaml.len()
        ));
        std::fs::write(&path, yaml).unwrap();
        let o = DynamicConfigOverlay::from_file(&path).unwrap();
        let _ = std::fs::remove_file(path);
        let this = Self::default();
        *this.overlay.lock().unwrap() = o;
        this
    }

    fn values(&self, key: &str) -> dc::PropertyValues {
        self.overlay
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .property_values(key)
    }

    pub fn int(&self, key: &str, default: i64) -> i64 {
        dc::integer(self.values(key), None, default)
    }

    pub fn bool(&self, key: &str, default: bool) -> bool {
        dc::boolean(self.values(key), None, default)
    }

    /// Go `IntPropertyFnWithDomainFilter`.
    pub fn int_domain(&self, key: &str, domain: &str, default: i64) -> i64 {
        dc::integer(self.values(key), Some(domain), default)
    }

    /// Go `BoolPropertyFnWithDomainFilter`.
    pub fn bool_domain(&self, key: &str, domain: &str, default: bool) -> bool {
        dc::boolean(self.values(key), Some(domain), default)
    }

    pub fn string(&self, key: &str, default: &str) -> String {
        dc::string(self.values(key), default)
    }

    pub fn duration(&self, key: &str, default: Duration) -> Duration {
        Duration::from_nanos(
            dc::duration(self.values(key), None, default.as_nanos() as i64).max(0) as u64,
        )
    }

    /// Go `frontend.validSearchAttributes` keys.
    pub fn valid_search_attributes(&self) -> BTreeSet<String> {
        let defaults = cadence_api::search_attributes::default_indexed_keys()
            .into_iter()
            .map(|(k, v)| (k, serde_json::Value::from(v.value())))
            .collect();
        dc::map_property(self.values("frontend.validSearchAttributes"), defaults)
            .into_keys()
            .collect()
    }
}
