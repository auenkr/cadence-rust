//! Worker persistence factory (Go `resource` managers used by the worker):
//! one default-store open shared by the replicator and the scanners, with the
//! same backend selection as the Rust History service (SQL or Cassandra).
use std::sync::Arc;

use cadence_matching::matching_task_store::{
    open_configured_default_store, ConfiguredMatchingStores,
};
use cadence_persistence::history_contract::{GoExecutionStore, GoHistoryV2Store};
use cadence_persistence::matching_domain_metadata::DomainMetadataPersistence;

#[derive(Clone)]
pub struct WorkerStores {
    /// Everything the shared default-store opener produced.
    pub raw: Arc<ConfiguredMatchingStores>,
    /// Go ExecutionManager (shard-agnostic store; scanners pass shard IDs).
    pub executions: Arc<dyn GoExecutionStore>,
    /// Go HistoryManager (history v2 branches).
    pub history_v2: Arc<dyn GoHistoryV2Store>,
    /// Go DomainManager mutation boundary (replicator, deprecation).
    pub domain_metadata: Arc<dyn DomainMetadataPersistence>,
}

impl WorkerStores {
    pub fn task_store(
        &self,
    ) -> Arc<dyn cadence_persistence::matching_task_store::MatchingTaskStore> {
        self.raw.task_store.clone()
    }
}

/// Opens the configured default store once. Blocking; call from
/// `spawn_blocking` inside async code.
pub fn open(svc: &cadence_service_core::config::Config) -> anyhow::Result<WorkerStores> {
    let current = svc
        .cluster_metadata
        .as_ref()
        .or(svc.legacy_cluster_metadata.as_ref())
        .map(|m| m.current_cluster_name.clone())
        .unwrap_or_default();
    let raw = open_configured_default_store(
        &svc.persistence,
        &current,
        Arc::new(|| false),
        Arc::new(|| "thriftrw".to_string()),
        false,
    )?;
    from_raw(raw)
}

pub fn from_raw(raw: ConfiguredMatchingStores) -> anyhow::Result<WorkerStores> {
    use cadence_persistence::sql_history_store::SqlHistoryV2Store;
    use cadence_persistence::sql_workflow_store::SqlWorkflowStore;
    let (executions, history_v2): (Arc<dyn GoExecutionStore>, Arc<dyn GoHistoryV2Store>) =
        if let Some(c) = raw.history_cassandra.clone() {
            (c.executions, c.history_v2)
        } else {
            let backend = raw.history_sql_backend.clone().ok_or_else(|| {
                anyhow::anyhow!("worker requires a MySQL, PostgreSQL or Cassandra default store")
            })?;
            let encoding = cadence_persistence::sqlblobs::Encoding::ThriftRW;
            (
                Arc::new(SqlWorkflowStore::new(backend.clone(), encoding, 0, 0)),
                Arc::new(SqlHistoryV2Store::new(backend, encoding)),
            )
        };
    let domain_metadata = raw
        .domain_metadata_persistence
        .clone()
        .ok_or_else(|| anyhow::anyhow!("domain metadata persistence unavailable"))?;
    Ok(WorkerStores {
        raw: Arc::new(raw),
        executions,
        history_v2,
        domain_metadata,
    })
}

/// Async wrapper around [`open`].
pub async fn open_async(
    svc: &cadence_service_core::config::Config,
) -> anyhow::Result<WorkerStores> {
    let svc = svc.clone();
    tokio::task::spawn_blocking(move || open(&svc)).await?
}
