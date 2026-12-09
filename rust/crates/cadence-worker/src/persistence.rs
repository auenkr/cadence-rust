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
    /// Go TaskManager/ConfigStore behind the worker persistence rate limiter.
    pub task_store: Arc<dyn cadence_persistence::matching_task_store::MatchingTaskStore>,
    /// History node reads behind the worker persistence rate limiter.
    pub history_nodes: Option<Arc<dyn cadence_persistence::history_reader::HistoryNodeStore>>,
}

impl WorkerStores {
    pub fn task_store(
        &self,
    ) -> Arc<dyn cadence_persistence::matching_task_store::MatchingTaskStore> {
        self.task_store.clone()
    }
}

/// Opens the configured default store once. Blocking; call from
/// `spawn_blocking` inside async code.
pub fn open(svc: &cadence_service_core::config::Config) -> anyhow::Result<WorkerStores> {
    open_with_limiter(svc, None, crate::dynconfig::WorkerDynamicConfig::default())
}

fn open_with_limiter(
    svc: &cadence_service_core::config::Config,
    limiter: Option<Arc<crate::persistence_ratelimit::DynamicLimiter>>,
    dynamic: crate::dynconfig::WorkerDynamicConfig,
) -> anyhow::Result<WorkerStores> {
    let current = svc
        .cluster_metadata
        .as_ref()
        .or(svc.legacy_cluster_metadata.as_ref())
        .map(|m| m.current_cluster_name.clone())
        .unwrap_or_default();
    let raw = open_configured_default_store(
        &svc.persistence,
        &current,
        Arc::new(move || dynamic.bool("system.enableCassandraAllConsistencyLevelDelete", false)),
        Arc::new(|| "thriftrw".to_string()),
        false,
    )?;
    from_raw_with_limiter(raw, limiter)
}

pub fn from_raw(raw: ConfiguredMatchingStores) -> anyhow::Result<WorkerStores> {
    from_raw_with_limiter(raw, None)
}

fn from_raw_with_limiter(
    raw: ConfiguredMatchingStores,
    limiter: Option<Arc<crate::persistence_ratelimit::DynamicLimiter>>,
) -> anyhow::Result<WorkerStores> {
    use cadence_persistence::sql_history_store::SqlHistoryV2Store;
    use cadence_persistence::sql_workflow_store::SqlWorkflowStore;
    let (executions, history_v2): (Arc<dyn GoExecutionStore>, Arc<dyn GoHistoryV2Store>) =
        if let Some(dynamo) = raw.history_dynamodb.as_ref() {
            (dynamo.executions.clone(), dynamo.history_v2.clone())
        } else if let Some(m) = raw.history_mongodb.as_ref() {
            (m.executions.clone(), m.history_v2.clone())
        } else if let Some(c) = raw.history_cassandra.clone() {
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
    // Go `client.NewFactory`: every manager of the datastore shares one
    // dynamic limiter built from worker.persistence(Global)MaxQPS.
    use crate::persistence_ratelimit as rl;
    let gate = rl::Gate(limiter);
    let history_nodes = raw.history_node_store.clone().map(|inner| {
        Arc::new(rl::LimitedNodes {
            inner,
            gate: gate.clone(),
        }) as Arc<dyn cadence_persistence::history_reader::HistoryNodeStore>
    });
    let task_store = Arc::new(rl::LimitedTasks {
        inner: raw.task_store.clone(),
        gate: gate.clone(),
    });
    Ok(WorkerStores {
        executions: Arc::new(rl::LimitedExecutions {
            inner: executions,
            gate: gate.clone(),
        }),
        history_v2: Arc::new(rl::LimitedHistory {
            inner: history_v2,
            gate: gate.clone(),
        }),
        domain_metadata: Arc::new(rl::LimitedDomains {
            inner: domain_metadata,
            gate,
        }),
        task_store,
        history_nodes,
        raw: Arc::new(raw),
    })
}

/// Async wrapper around [`open`].
pub async fn open_async(
    svc: &cadence_service_core::config::Config,
) -> anyhow::Result<WorkerStores> {
    let svc = svc.clone();
    tokio::task::spawn_blocking(move || open(&svc)).await?
}

pub(crate) async fn open_async_with_limiter(
    svc: &cadence_service_core::config::Config,
    limiter: Option<Arc<crate::persistence_ratelimit::DynamicLimiter>>,
    dynamic: crate::dynconfig::WorkerDynamicConfig,
) -> anyhow::Result<WorkerStores> {
    let svc = svc.clone();
    tokio::task::spawn_blocking(move || open_with_limiter(&svc, limiter, dynamic)).await?
}
