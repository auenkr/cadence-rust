//! Test harness: the real `HistoryEngine` (real execution cache, workflow updater, decision handler
//! and start host over `EngineMutableState`) on top of an in-memory `GoExecutionStore` /
//! `GoHistoryV2Store`. Used by `real_engine_tests` (ports of history_engine*_test.go flows).
#![cfg(test)]

use std::sync::atomic::{AtomicI32, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use cadence_persistence::history_contract as pc;
use pc::PersistenceError;

use crate::config::Config;
use crate::engine::deps::{
    DomainCache, DomainCacheEntry, DomainInfo, HResult, HistoryError, TimeSource,
};
use crate::engine::runtime::{ActiveClusterManager, HistoryEngine};
use crate::engine::test_support::nop_engine;
use crate::shard::ShardStore;
use crate::shard_context::{
    ClusterInfo, ShardContext, ShardContextError, ShardInfoData, ShardPersistence,
};
use crate::wiring::assembly::engine_cache::{
    EngineCore, EngineExecutionCache, EngineWorkflowUpdater,
};
use crate::wiring::assembly::engine_decision::EngineDecisionHandler;
use crate::wiring::assembly::engine_start::EngineStartHost;
use crate::wiring::assembly::engine_state::StateParams;
use crate::wiring::persistence::shard_events::{SqlShardPersistence, SqlShardStore};

pub(crate) use super::replay_execution_store::MemExecutions;
use super::replay_execution_store::PersistencePause;

pub const DOMAIN_ID: &str = "d0a1b2c3-0000-4000-8000-000000000001";
pub const DOMAIN_NAME: &str = "test-domain";
pub const CLUSTER: &str = "cluster-a";

/// In-memory history branch store: appended node batches per (tree, branch).
#[derive(Default)]
pub struct MemHistory {
    pub nodes: Mutex<Vec<pc::HistoryBranchRequest>>,
    pub append_pause: Mutex<Option<PersistencePause>>,
}

#[async_trait]
impl pc::GoHistoryV2Store for MemHistory {
    async fn append_history_nodes(
        &self,
        r: pc::HistoryBranchRequest,
    ) -> Result<(), PersistenceError> {
        if !r.is_new_branch {
            let pause = self.append_pause.lock().unwrap().take();
            if let Some((entered, resume)) = pause {
                entered.notify_one();
                resume.notified().await;
            }
        }
        self.nodes.lock().unwrap().push(r);
        Ok(())
    }
    async fn read_history_branch(
        &self,
        r: pc::HistoryBranchRequest,
    ) -> Result<pc::HistoryBranchPage, PersistenceError> {
        let g = self.nodes.lock().unwrap();
        let nodes = g
            .iter()
            .filter(|n| {
                n.tree_id == r.tree_id
                    && n.branch_id == r.branch_id
                    && n.node_id >= r.min_node_id
                    && (r.max_node_id == 0 || n.node_id < r.max_node_id)
            })
            .map(|n| n.data.clone())
            .collect();
        Ok(pc::HistoryBranchPage {
            nodes,
            ..Default::default()
        })
    }
    async fn fork_history_branch(
        &self,
        r: pc::HistoryBranchRequest,
        _: i64,
        new_branch_id: String,
    ) -> Result<pc::HistoryBranchRequest, PersistenceError> {
        Ok(pc::HistoryBranchRequest {
            branch_id: new_branch_id,
            ..r
        })
    }
    async fn delete_history_branch(
        &self,
        _: pc::HistoryBranchRequest,
    ) -> Result<(), PersistenceError> {
        Ok(())
    }
    async fn get_history_tree(
        &self,
        _: pc::HistoryBranchRequest,
    ) -> Result<Vec<pc::HistoryTreeBranch>, PersistenceError> {
        Ok(vec![])
    }
    async fn get_all_history_tree_branches(
        &self,
        _: i32,
        _: i32,
        _: Vec<u8>,
    ) -> Result<pc::HistoryTreePage, PersistenceError> {
        Ok(Default::default())
    }
}

pub type ActiveClusters = Arc<Mutex<Vec<(Option<cadence_api::types::ClusterAttribute>, String)>>>;
#[derive(Default)]
pub struct TestDomains(pub Arc<AtomicI32>, pub ActiveClusters);
impl DomainCache for TestDomains {
    fn get_domain_by_id(&self, id: &str) -> HResult<Arc<DomainCacheEntry>> {
        if id != DOMAIN_ID {
            return Err(HistoryError::internal(format!("domain {id} not found")));
        }
        Ok(Arc::new(DomainCacheEntry {
            info: DomainInfo {
                id: DOMAIN_ID.into(),
                name: DOMAIN_NAME.into(),
                status: self.0.load(Ordering::SeqCst),
            },
            active_clusters: {
                let mut a = self.1.lock().unwrap().clone();
                if !a.iter().any(|(k, _)| k.is_none()) {
                    a.insert(0, (None, CLUSTER.to_string()));
                }
                a
            },
            ..Default::default()
        }))
    }
    fn get_domain(&self, name: &str) -> HResult<Arc<DomainCacheEntry>> {
        if name != DOMAIN_NAME {
            return Err(HistoryError::internal(format!("domain {name} not found")));
        }
        self.get_domain_by_id(DOMAIN_ID)
    }
    fn get_domain_name(&self, id: &str) -> HResult<String> {
        self.get_domain_by_id(id).map(|d| d.info.name.clone())
    }
    fn unregister_domain_change_callback(&self, _: &str) {}
}

struct ActiveHere;
#[async_trait]
impl ActiveClusterManager for ActiveHere {
    async fn active_cluster_selection_policy_for_workflow(
        &self,
        _: &str,
        _: &str,
        _: &str,
    ) -> HResult<Option<cadence_api::types::ActiveClusterSelectionPolicy>> {
        Ok(None)
    }
    async fn active_cluster_by_workflow(&self, _: &str, _: &str, _: &str) -> HResult<String> {
        Ok(CLUSTER.to_string())
    }
}

struct NoopShardPersistence;
impl ShardPersistence for NoopShardPersistence {
    fn update_shard(&self, _: &ShardInfoData, _: i64) -> Result<(), ShardContextError> {
        Ok(())
    }
}
struct OneCluster;
impl ClusterInfo for OneCluster {
    fn current_cluster_name(&self) -> String {
        CLUSTER.into()
    }
    fn enabled_cluster_names(&self) -> Vec<String> {
        vec![CLUSTER.into()]
    }
}

pub struct TestClock(pub AtomicI64);
impl TimeSource for TestClock {
    fn now(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }
}

pub struct Harness {
    pub engine: Arc<HistoryEngine>,
    pub execs: Arc<MemExecutions>,
    pub history: Arc<MemHistory>,
    pub clock: Arc<TestClock>,
    pub cache: Arc<EngineExecutionCache>,
    /// Domain status served by the test domain cache (0 registered, 1 deprecated).
    pub domain_status: Arc<AtomicI32>,
    /// Active-active cluster attributes served by the test domain cache (empty == plain local domain).
    pub domain_active_clusters: ActiveClusters,
    /// `system.transactionSizeLimit` served to the engine (bytes).
    pub txn_size_limit: Arc<AtomicI64>,
    /// The engine core (shard, executions) for tests that inspect shard state.
    pub core: Arc<EngineCore>,
}

impl Default for Harness {
    fn default() -> Self {
        Self::new()
    }
}

impl Harness {
    pub fn new() -> Self {
        Self::build(|_| {})
    }

    /// Builds the harness, letting the caller override engine collaborators (matching client, config, ...).
    pub fn build(configure: impl FnOnce(&mut HistoryEngine)) -> Self {
        Self::build_with_config(configure, |_| {})
    }

    /// Like [`Harness::build`] but also lets the caller override the history `Config`.
    pub fn build_with_config(
        configure: impl FnOnce(&mut HistoryEngine),
        configure_config: impl FnOnce(&mut Config),
    ) -> Self {
        Self::build_engine(
            Arc::new(MemExecutions::default()),
            Arc::new(MemHistory::default()),
            "host",
            configure,
            configure_config,
        )
    }

    pub fn with_shared_shard_lease() -> Self {
        let execs = Arc::new(MemExecutions::with_shared_shard_lease());
        Self::build_engine(
            execs,
            Arc::new(MemHistory::default()),
            "original",
            |_| {},
            |_| {},
        )
    }

    pub fn acquire_as(&self, owner: &str) -> Self {
        Self::build_engine(
            self.execs.clone(),
            self.history.clone(),
            owner,
            |_| {},
            |_| {},
        )
    }

    fn build_engine(
        execs: Arc<MemExecutions>,
        history: Arc<MemHistory>,
        owner: &str,
        configure: impl FnOnce(&mut HistoryEngine),
        configure_config: impl FnOnce(&mut Config),
    ) -> Self {
        let clock = Arc::new(TestClock(AtomicI64::new(1_700_000_000_000_000_000)));
        let c = clock.clone();
        let fenced = execs.has_shared_shard_lease();
        let (lease, persistence): (_, Arc<dyn ShardPersistence>) = if fenced {
            let store = SqlShardStore::new(execs.clone());
            if store.get_shard(0).expect("load shard identity").is_none() {
                store.create_shard(0, owner).expect("create shard row");
            }
            let persistence = Arc::new(SqlShardPersistence::new(execs.clone()));
            let lease = persistence
                .get_shard(0)
                .expect("decode persisted shard row");
            (lease, persistence)
        } else {
            (
                ShardInfoData {
                    shard_id: 0,
                    range_id: 1,
                    owner: owner.into(),
                    ..Default::default()
                },
                Arc::new(NoopShardPersistence),
            )
        };
        let shard = ShardContext::acquire(
            lease,
            owner,
            4,
            0,
            0,
            persistence,
            Arc::new(OneCluster),
            Arc::new(move || c.0.load(Ordering::SeqCst)),
            Arc::new(|_| {}),
        )
        .unwrap_or_else(|_| panic!("shard"));
        let mut config = Config::new_for_test();
        configure_config(&mut config);
        let config = Arc::new(config);
        let txn_size_limit = Arc::new(AtomicI64::new(14 * 1024 * 1024));
        let limit = txn_size_limit.clone();
        let domain_status = Arc::new(AtomicI32::new(0));
        let domain_active_clusters = Arc::new(Mutex::new(Vec::new()));
        let domains: Arc<dyn DomainCache> = Arc::new(TestDomains(
            domain_status.clone(),
            domain_active_clusters.clone(),
        ));
        let core = Arc::new(EngineCore {
            metrics: Arc::new(crate::task::deps::NoopMetrics),
            cached_queue_reader_shadow: Arc::new(|| (false, false)),
            engine_slot: Arc::new(std::sync::OnceLock::new()),
            cluster_metadata: Arc::new(crate::engine::test_support::FixedClusterMetadata(
                CLUSTER.to_string(),
            )),
            enable_replication_task_generation: Arc::new(|_, _| true),
            strong_idempotency_sanity_check: Arc::new(|_| false),
            enable_strong_idempotency: Arc::new(|_| false),
            advanced_visibility_writing: Arc::new(|| false),
            transaction_size_limit: Arc::new(move || limit.load(Ordering::SeqCst)),
            active_cluster_manager: Arc::new(ActiveHere),
            remote_admin_clients: Arc::new(
                crate::wiring::resources::replication_clients::RemoteAdminClients::new(
                    Default::default(),
                    "test",
                ),
            ),
            shard,
            executions: execs.clone(),
            domains: domains.clone(),
            clock: clock.clone(),
            sticky_ttl_nanos: Arc::new(|_| 10_000_000_000),
            current_cluster: CLUSTER.to_string(),
            history_v2: history.clone(),
            state_params: {
                let nodes: Arc<dyn cadence_persistence::history_reader::HistoryNodeStore> =
                    Arc::new(MemNodeStore(history.clone()));
                Arc::new(move |_| StateParams {
                    retention_days: 1,
                    history_nodes: Some(nodes.clone()),
                    ..StateParams::default()
                })
            },
        });
        let cache = EngineExecutionCache::new(core.clone(), config.clone());
        let mut engine = nop_engine();
        engine.current_cluster_name = CLUSTER.into();
        engine.cluster_metadata = Arc::new(TestClusterMetadata);
        engine.domain_cache = domains;
        engine.active_cluster_manager = Arc::new(ActiveHere);
        engine.time_source = clock.clone();
        engine.updater = Arc::new(EngineWorkflowUpdater::new(cache.clone(), core.clone()));
        engine.start_host = EngineStartHost::new(core.clone(), config.clone());
        engine.decision_handler = Arc::new(EngineDecisionHandler::new(
            cache.clone(),
            core.clone(),
            config,
        ));
        engine.history_event_notifier = Arc::new(
            crate::wiring::assembly::engine_factory::NotifierAdapter::new(
                crate::events::Notifier::new(),
            ),
        );
        engine.execution_cache = cache.clone();
        configure(&mut engine);
        let engine = Arc::new(engine);
        let _ = core.engine_slot.set(Arc::downgrade(&engine));
        Self {
            engine,
            execs,
            history,
            clock,
            cache,
            domain_status,
            domain_active_clusters,
            txn_size_limit,
            core,
        }
    }
}

struct TestClusterMetadata;
impl crate::engine::deps::ClusterMetadata for TestClusterMetadata {
    fn get_current_cluster_name(&self) -> String {
        CLUSTER.into()
    }
    fn cluster_name_for_failover_version(&self, _: i64) -> crate::engine::deps::HResult<String> {
        Ok(CLUSTER.into())
    }
}

/// Row view over `MemHistory` for the sync `read_history_branch` path (mutable-state event reads).
#[derive(Debug)]
struct MemNodeStore(Arc<MemHistory>);
impl std::fmt::Debug for MemHistory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MemHistory")
    }
}
impl cadence_persistence::history_reader::HistoryNodeStore for MemNodeStore {
    fn select_nodes(
        &self,
        _shard_id: i32,
        tree_id: [u8; 16],
        branch_id: [u8; 16],
        min_node: i64,
        max_node: i64,
        limit: i64,
    ) -> Result<
        Vec<cadence_persistence::history_reader::HistoryNodeRow>,
        cadence_persistence::history_reader::HistoryReadError,
    > {
        let tree = uuid::Uuid::from_bytes(tree_id).to_string();
        let branch = uuid::Uuid::from_bytes(branch_id).to_string();
        let g = self.0.nodes.lock().unwrap();
        let mut rows: Vec<_> = g
            .iter()
            .filter(|n| {
                n.tree_id == tree
                    && n.branch_id == branch
                    && n.node_id >= min_node
                    && n.node_id < max_node
            })
            .map(|n| cadence_persistence::history_reader::HistoryNodeRow {
                node_id: n.node_id,
                txn_id: n.transaction_id,
                data: n.data.data.clone(),
                encoding: n.data.encoding.clone(),
            })
            .collect();
        rows.sort_by_key(|r| (r.node_id, r.txn_id));
        rows.truncate(limit.max(0) as usize);
        Ok(rows)
    }
}
