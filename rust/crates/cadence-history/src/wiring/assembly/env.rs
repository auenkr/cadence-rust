//! group: assembly/env
//!
//! `HistoryEnv`: every shared, process-wide dependency of the History service
//! (persistence bundle, resources, config), built once at start-up and shared by
//! all shards. Persistence is opened from the same `PersistenceConfig` the
//! Matching launcher uses (`open_configured_default_store`).

use std::collections::HashMap;
use std::sync::{Arc, OnceLock, Weak};

use cadence_common::cluster::Metadata;
use cadence_common::dynamic_rate_limiter::DynamicRateLimiter;
use cadence_common::membership::Host;
use cadence_matching::matching_domain_cache::MatchingDomainCache;
use cadence_matching::matching_task_store::open_configured_default_store;
use cadence_persistence::history_contract::{GoExecutionStore, GoHistoryV2Store};
use cadence_persistence::history_reader::HistoryNodeStore;
use cadence_persistence::history_sql::ShardStore as RowShardStore;
use cadence_persistence::isolation_group_store::{
    go_isolation_client_config, isolation_client_config, GlobalIsolationGroupStore,
};
use cadence_persistence::sql_history_store::SqlHistoryV2Store;
use cadence_persistence::sql_workflow_store::SqlWorkflowStore;
use cadence_persistence::sqlblobs::Encoding;
use cadence_service_core::config::PersistenceConfig;

use crate::config::Config;
use crate::config_collection::{Collection, DynamicClient};
use crate::engine::deps::HistoryTaskCategory;
use crate::engine::runtime::{
    HistoryEngine, QueueProcessor, ReplicationAckManager, ReplicationDLQHandler,
    ReplicationHydrator, Replicator,
};
use crate::shard_context::ShardContext;
use crate::wiring::persistence::shard_events::{SqlShardPersistence, SqlShardStore};
use crate::wiring::resources::client_checker::VersionChecker;
use crate::wiring::resources::clock::SystemClock;
use crate::wiring::resources::cluster::ClusterMetadataImpl;
use crate::wiring::resources::config_adapters::ConfigAdapter;
use crate::wiring::resources::domain_cache::HistoryDomainCache;
use crate::wiring::resources::membership::MembershipResolver;
use crate::wiring::resources::metrics::{
    DomainMetricsScopeCacheImpl, MetricsClientImpl, MetricsRegistry,
};
use crate::wiring::resources::query_matching::{ChannelResolver, GrpcQueryMatchingClient};

/// SQL persistence bundle shared by all shards (MySQL / PostgreSQL).
#[derive(Clone)]
pub struct HistoryPersistence {
    pub task_dlq_manager: Arc<dyn crate::taskdlq::processor::HistoryTaskDLQManager>,
    pub task_dlq_writer: Arc<dyn crate::task::standby_task_util::TaskDLQWriter>,
    pub async_workflow_queue:
        Arc<cadence_persistence::async_workflow_queue::AsyncWorkflowQueueManager>,
    pub shard_rows: Arc<dyn RowShardStore>,
    /// `request.range_id` / `request.shard_id` are passed per call, so one
    /// instance serves every shard.
    pub executions: Arc<dyn GoExecutionStore>,
    pub history_v2: Arc<dyn GoHistoryV2Store>,
    pub history_nodes: Arc<dyn HistoryNodeStore>,
    pub shard_store: Arc<SqlShardStore>,
    pub shard_persistence: Arc<SqlShardPersistence>,
}

/// Inputs to [`HistoryEnv::build`].
pub struct HistoryEnvParams {
    pub config: Arc<Config>,
    pub persistence: PersistenceConfig,
    pub cluster: Metadata,
    /// Membership identity of this host (`Host::identity`).
    pub who_am_i: String,
    pub hosts: Vec<Host>,
    /// Resolves a Matching address to a gRPC channel (query forwarding).
    pub matching_resolver: ChannelResolver,
    pub dynamic_client: Option<Arc<dyn DynamicClient>>,
    /// Go `provider.ArchiverProvider` built from the service config `archival` section.
    pub archiver_provider: Arc<cadence_common::archiver::ArchiverProvider>,
    /// Go `config.Kafka` (advanced visibility producer topics/brokers).
    pub kafka: cadence_service_core::config::KafkaConfig,
}

/// All process-wide shared dependencies.
pub struct HistoryEnv {
    /// Go `resource.GetArchiverClient`.
    pub archiver_client: Arc<super::archiver_client::ArchiverClient>,
    pub config: Arc<Config>,
    pub config_adapter: Arc<ConfigAdapter>,
    pub persistence: HistoryPersistence,
    pub clock: Arc<SystemClock>,
    pub cluster: Arc<ClusterMetadataImpl>,
    pub matching_domain_cache: Arc<MatchingDomainCache>,
    pub domain_cache: Arc<HistoryDomainCache>,
    /// Go `resource.GetActiveClusterManager` (one shared manager and policy cache).
    pub active_cluster_manager: Arc<super::shard_factory::DomainActiveClusterManager>,
    pub metrics_registry: Arc<MetricsRegistry>,
    pub metrics: Arc<MetricsClientImpl>,
    pub domain_scope_cache: Arc<DomainMetricsScopeCacheImpl>,
    pub membership: Arc<MembershipResolver>,
    pub client_checker: Arc<VersionChecker>,
    pub query_matching: Arc<GrpcQueryMatchingClient>,
    /// Visibility (`executions_visibility`) writer shared by the transfer / timer executors.
    pub visibility: Arc<dyn crate::wiring::persistence::visibility::VisibilityWriter>,
    /// Matching channel resolver (add-task RPCs of the transfer executors).
    pub matching_resolver: ChannelResolver,
    /// Go matching client `multiLoadBalancer` (partition selection for add-task).
    pub matching_lb: Arc<cadence_common::matching_lb::MatchingLoadBalancer>,
    pub dynamic_client: Option<Arc<dyn DynamicClient>>,
    /// Go `resource.GetIsolationGroupStore`, shared for the service lifetime.
    pub isolation_group_store: Option<Arc<GlobalIsolationGroupStore>>,
    pub identity: String,
    /// Go `failover.NewCoordinator` (handler-level; started by the handler).
    pub failover_coordinator: Arc<crate::failover::CoordinatorImpl>,
    /// This History host's share of the cluster-wide budget, shared by every shard.
    pub dlq_host_budget: Arc<DynamicRateLimiter>,
    /// Go `shard.GetService().GetSemaphoreMetadataManager()`: SQL returns Go's
    /// "not supported on SQL" error, Cassandra reads `semaphore_metadata`.
    pub semaphore_metadata: Arc<dyn cadence_persistence::SemaphorePersistence>,
}

/// Go Frontend reads event nodes directly. A mixed deployment keeps the
/// existing event store connected to both services while Rust History owns
/// shard leases, mutable state and history queues together.
async fn open_dynamo_execution_store(
    config: cadence_service_core::config::HistoryExecutionDynamoConfig,
    active_cluster: &str,
) -> anyhow::Result<(Arc<dyn RowShardStore>, Arc<dyn GoExecutionStore>)> {
    #[cfg(feature = "dynamodb")]
    {
        use cadence_persistence::dynamodb::{DynamoExecutionStore, DynamoShardStore, DynamoTable};
        anyhow::ensure!(
            !config.table.trim().is_empty(),
            "historyExecutionDynamoDB.table is required"
        );
        let mut table = DynamoTable::from_aws_environment(config.table).await;
        if config.bootstrap {
            table.bootstrap().await?;
        } else {
            table.verify().await?;
        }
        table.recover_history_staging();
        Ok((
            Arc::new(DynamoShardStore::new(table.clone())),
            Arc::new(
                DynamoExecutionStore::new(table).with_queue_scope(0, active_cluster.to_owned()),
            ),
        ))
    }
    #[cfg(not(feature = "dynamodb"))]
    {
        let _ = (config, active_cluster);
        anyhow::bail!(
            "historyExecutionDynamoDB requires a cadence-history build with the dynamodb feature"
        )
    }
}

impl HistoryEnv {
    /// Opens persistence and builds every shared resource.
    pub async fn build(params: HistoryEnvParams) -> anyhow::Result<Arc<Self>> {
        let HistoryEnvParams {
            config,
            persistence,
            cluster,
            who_am_i,
            hosts,
            matching_resolver,
            dynamic_client,
            archiver_provider,
            kafka,
        } = params;
        let membership = Arc::new(MembershipResolver::new(who_am_i.clone(), hosts));
        let advanced_visibility_store = persistence.advanced_visibility_store.clone();
        let pinot_visibility = persistence.pinot_visibility().cloned();
        let active = cluster.current_cluster_name.clone();
        let history_execution_dynamodb = persistence.history_execution_dynamodb.clone();
        let semaphore_metadata =
            cadence_matching::matching_task_store::open_configured_semaphore_store(&persistence)
                .await?;

        let stores = tokio::task::spawn_blocking(move || {
            open_configured_default_store(
                &persistence,
                &active,
                Arc::new(|| false),
                Arc::new(|| "thriftrw".to_string()),
                false,
            )
        })
        .await??;

        let isolation_config = match dynamic_client.as_ref() {
            Some(client) => {
                let collection = Collection::new(client.clone());
                isolation_client_config(
                    |key, default| collection.prop(key, default)(),
                    |key, default| collection.prop(key, default)(),
                )
            }
            None => go_isolation_client_config(),
        };
        let task_store = stores.task_store.clone();
        // Go creates the operational config store in every service
        // (dynamicconfigfx) and polls it from both the constructor and
        // resource.Start; reuse Matching's settings and the shared client.
        let operational_config = match dynamic_client.as_ref() {
            Some(client) => {
                let collection = Collection::new(client.clone());
                cadence_matching::launcher::operational_config_settings(
                    |key, default| collection.prop(key, default)(),
                    |key, default| collection.prop(key, default)(),
                )
            }
            None => cadence_matching::launcher::operational_config_settings(|_, d| d, |_, d| d),
        };
        {
            use cadence_persistence::config_store as store;
            let fetch_store = task_store.clone();
            let fetch: store::ConfigRowFetcher =
                Arc::new(move |row_type| fetch_store.fetch_latest_config(row_type));
            for _ in 0..2 {
                let (fetch, config) = (fetch.clone(), operational_config.clone());
                let client = tokio::task::spawn_blocking(move || {
                    store::ConfigStoreClient::for_row_type(
                        &config,
                        fetch,
                        store::CONFIG_TYPE_OPERATIONAL_DYNAMIC_CONFIG,
                    )
                })
                .await?;
                match client {
                    Ok(client) => {
                        let _ = std::thread::Builder::new()
                            .name("operational-config-store".into())
                            .spawn(move || loop {
                                std::thread::sleep(client.poll_interval());
                                if let Err(e) = client.update() {
                                    eprintln!("Failed to update operational dynamic config: {e}");
                                }
                            });
                    }
                    Err(error) => {
                        tracing::warn!(%error, "creating operational dynamic config store")
                    }
                }
            }
        }
        let isolation_group_store = match tokio::task::spawn_blocking(move || {
            GlobalIsolationGroupStore::from_task_store(isolation_config, task_store)
        })
        .await?
        {
            Ok(store) => Some(Arc::new(store)),
            Err(error) => {
                tracing::warn!(%error, "not instantiating Isolation group config store, this feature will not be enabled");
                None
            }
        };

        let shard_rows = stores
            .history_shard_store
            .clone()
            .ok_or_else(|| anyhow::anyhow!("History requires a shard store"))?;
        let history_nodes = stores
            .history_node_store
            .clone()
            .ok_or_else(|| anyhow::anyhow!("History requires a history_node store"))?;
        let source = stores.domain_metadata_source.clone().ok_or_else(|| {
            anyhow::anyhow!("configured default store has no domain metadata source")
        })?;

        #[cfg(feature = "dynamodb")]
        let dynamodb = stores.history_dynamodb.as_ref().map(|store| {
            let visibility = crate::wiring::persistence::visibility::DynamoVisibilityWriter::new(
                store.visibility.clone(),
            );
            (
                store.executions.clone(),
                store.history_v2.clone(),
                Arc::new(visibility)
                    as Arc<dyn crate::wiring::persistence::visibility::VisibilityWriter>,
            )
        });
        #[cfg(not(feature = "dynamodb"))]
        let dynamodb = None;
        let (executions, history_v2, visibility): (
            Arc<dyn GoExecutionStore>,
            Arc<dyn GoHistoryV2Store>,
            Arc<dyn crate::wiring::persistence::visibility::VisibilityWriter>,
        ) = if let Some(dynamo) = dynamodb {
            dynamo
        } else if let Some(m) = stores.history_mongodb.as_ref() {
            #[cfg(not(feature = "mongodb"))]
            {
                let _ = m;
                anyhow::bail!("MongoDB backend is disabled in this build");
            }
            #[cfg(feature = "mongodb")]
            {
                let visibility = stores
                    .mongodb_visibility
                    .clone()
                    .ok_or_else(|| anyhow::anyhow!("MongoDB requires a basic visibility store"))?;
                (
                    m.executions.clone(),
                    m.history_v2.clone(),
                    Arc::new(
                        crate::wiring::persistence::visibility::MongoVisibilityWriter::new(
                            visibility,
                        ),
                    ),
                )
            }
        } else if let Some(c) = stores.history_cassandra.clone() {
            #[cfg(not(feature = "cassandra"))]
            {
                let _ = c;
                anyhow::bail!("Cassandra persistence is unavailable in this build");
            }
            #[cfg(feature = "cassandra")]
            {
                (
                    c.executions,
                    c.history_v2,
                    Arc::new(
                        crate::wiring::persistence::visibility::CassandraVisibilityWriter::new(
                            c.visibility,
                        ),
                    ),
                )
            }
        } else {
            let backend = stores.history_sql_backend.clone().ok_or_else(|| {
                anyhow::anyhow!("History requires a MySQL, PostgreSQL or Cassandra default store")
            })?;
            let visibility_backend = stores
                .history_visibility_sql_backend
                .clone()
                .unwrap_or_else(|| backend.clone());
            (
                Arc::new(SqlWorkflowStore::new(
                    backend.clone(),
                    Encoding::ThriftRW,
                    0,
                    0,
                )),
                Arc::new(SqlHistoryV2Store::new(backend, Encoding::ThriftRW)),
                Arc::new(
                    crate::wiring::persistence::visibility::SqlVisibilityWriter::new(
                        visibility_backend,
                    ),
                ),
            )
        };
        #[cfg(feature = "mongodb")]
        let visibility = stores
            .mongodb_visibility
            .as_ref()
            .map_or(visibility, |store| {
                Arc::new(
                    crate::wiring::persistence::visibility::MongoVisibilityWriter::new(
                        store.clone(),
                    ),
                )
            });
        let (shard_rows, executions) = match history_execution_dynamodb {
            Some(dynamo) => {
                open_dynamo_execution_store(dynamo, &cluster.current_cluster_name).await?
            }
            None => (shard_rows, executions),
        };
        let visibility = super::visibility_wiring::build_visibility_writer(
            visibility,
            &advanced_visibility_store,
            &kafka,
            {
                let cfg = config.clone();
                Arc::new(move || (cfg.write_visibility_store_name)())
            },
            pinot_visibility.as_ref(),
        )
        .await?;
        // Go persistence/client/factory.go: every manager is wrapped by the
        // datastore limiter built from history.persistenceMaxQPS/GlobalMaxQPS.
        {
            let rules = (config.header_forwarding_rules)();
            cadence_service_core::header_forwarding::install_from_dynamic(Some(&rules))
                .map_err(anyhow::Error::msg)?;
        }
        let persistence_limiter = {
            use cadence_persistence::rate_limited::PersistenceLimiter;
            let (host, global, members, bypass) = (
                config.clone(),
                config.clone(),
                membership.clone(),
                config.clone(),
            );
            PersistenceLimiter::build_with_bypass(
                Arc::new(move || (host.persistence_max_qps)()),
                Arc::new(move || (global.persistence_global_max_qps)()),
                Arc::new(move || Ok(members.members().len())),
                Some(Arc::new(move || {
                    (bypass.rate_limiter_bypass_caller_types)()
                        .iter()
                        .filter_map(|v| v.as_str().map(str::to_owned))
                        .collect()
                })),
            )
        };
        let shard_rows = cadence_persistence::rate_limited::RateLimitedShardStore::wrap(
            shard_rows,
            persistence_limiter.clone(),
        );
        let history_nodes = cadence_persistence::rate_limited::RateLimitedNodeStore::wrap(
            history_nodes,
            persistence_limiter.clone(),
        );
        let executions = cadence_persistence::rate_limited::RateLimitedExecutionStore::wrap(
            executions,
            persistence_limiter.clone(),
        );
        let history_v2 = cadence_persistence::rate_limited::RateLimitedHistoryV2Store::wrap(
            history_v2,
            persistence_limiter.clone(),
        );
        let visibility: Arc<dyn crate::wiring::persistence::visibility::VisibilityWriter> =
            crate::wiring::persistence::visibility::RateLimitedVisibilityWriter::wrap(
                visibility,
                persistence_limiter.clone(),
            );
        use crate::task::standby_task_util::TaskDLQWriter;
        use crate::taskdlq::processor::HistoryTaskDLQManager;
        use crate::wiring::persistence::domain_dlq::SqlTaskDlqWriter;
        use crate::wiring::persistence::shard_events::SqlHistoryTaskDLQManager;
        #[cfg(any(feature = "cassandra", feature = "mongodb", feature = "dynamodb"))]
        use crate::wiring::persistence::task_dlq::CassandraHistoryTaskDlqManager;
        use cadence_persistence::async_workflow_queue::{
            AsyncWorkflowQueueManager, UnsupportedAsyncWorkflowQueueStore,
        };

        #[cfg(any(feature = "cassandra", feature = "mongodb", feature = "dynamodb"))]
        let (task_dlq_manager, task_dlq_writer): (
            Arc<dyn HistoryTaskDLQManager>,
            Arc<dyn TaskDLQWriter>,
        ) = if stores.history_mongodb.is_some()
            || stores.history_cassandra.is_some()
            || stores.history_dynamodb.is_some()
        {
            let encoding = dynamic_client
                .as_ref()
                .map(|client| {
                    Collection::new(client.clone())
                        .prop("history.serializationEncoding", "thriftrw".to_owned())
                })
                .unwrap_or_else(|| Arc::new(|| "thriftrw".to_owned()));
            #[cfg(feature = "dynamodb")]
            let dynamodb_dlq = stores.history_dynamodb.as_ref().map(|dynamo| {
                CassandraHistoryTaskDlqManager::dynamodb(
                    dynamo.task_dlq.clone(),
                    persistence_limiter.clone(),
                    encoding.clone(),
                )
            });
            #[cfg(not(feature = "dynamodb"))]
            let dynamodb_dlq = None;
            let manager = dynamodb_dlq
                .or_else(|| {
                    #[cfg(feature = "mongodb")]
                    {
                        stores.history_mongodb.as_ref().map(|mongodb| {
                            CassandraHistoryTaskDlqManager::mongodb(
                                mongodb.task_dlq.clone(),
                                persistence_limiter.clone(),
                                encoding.clone(),
                            )
                        })
                    }
                    #[cfg(not(feature = "mongodb"))]
                    {
                        None
                    }
                })
                .or_else(|| {
                    #[cfg(feature = "cassandra")]
                    {
                        stores.history_cassandra.as_ref().map(|cassandra| {
                            CassandraHistoryTaskDlqManager::new(
                                cassandra.task_dlq.clone(),
                                persistence_limiter.clone(),
                                encoding,
                            )
                        })
                    }
                    #[cfg(not(feature = "cassandra"))]
                    {
                        None
                    }
                })
                .ok_or_else(|| anyhow::anyhow!("History task DLQ store is missing"))?;
            let manager = Arc::new(manager);
            (manager.clone(), manager)
        } else {
            (
                Arc::new(SqlHistoryTaskDLQManager),
                Arc::new(SqlTaskDlqWriter),
            )
        };
        #[cfg(not(any(feature = "cassandra", feature = "mongodb", feature = "dynamodb")))]
        let (task_dlq_manager, task_dlq_writer): (
            Arc<dyn HistoryTaskDLQManager>,
            Arc<dyn TaskDLQWriter>,
        ) = (
            Arc::new(SqlHistoryTaskDLQManager),
            Arc::new(SqlTaskDlqWriter),
        );
        let persistence = HistoryPersistence {
            task_dlq_manager,
            task_dlq_writer,
            async_workflow_queue: Arc::new(AsyncWorkflowQueueManager::new(
                Arc::new(UnsupportedAsyncWorkflowQueueStore),
                persistence_limiter.clone(),
            )),
            shard_store: Arc::new(SqlShardStore::new(shard_rows.clone())),
            shard_persistence: Arc::new(SqlShardPersistence::new(shard_rows.clone())),
            shard_rows,
            executions,
            history_v2,
            history_nodes,
        };

        let source = crate::wiring::resources::domain_source::RateLimitedDomainSource::wrap(
            source,
            persistence_limiter.clone(),
        );
        let matching_domain_cache = Arc::new(MatchingDomainCache::new(source));
        {
            let cache = matching_domain_cache.clone();
            tokio::task::spawn_blocking(move || cache.start())
                .await?
                .map_err(|e| anyhow::anyhow!("start domain cache: {e:?}"))?;
        }

        let domain_persistence = stores.domain_metadata_persistence.clone().ok_or_else(|| {
            anyhow::anyhow!("configured default store has no domain metadata persistence")
        })?;
        let domain_persistence = cadence_persistence::rate_limited::RateLimitedDomainMetadata::wrap(
            domain_persistence,
            persistence_limiter,
        );
        let metrics_registry = MetricsRegistry::new();
        // Go archiver container `MetricsClient`: the cloud archivers report into this registry.
        let archiver_provider = Arc::new(archiver_provider.as_ref().clone().with_archive_options(
            super::archiver_wiring::inline_archive_options(Arc::new(
                crate::wiring::resources::metrics::ArchiverMetricsAdapter(metrics_registry.clone()),
            )),
        ));
        let config_adapter = Arc::new(ConfigAdapter::new(config.clone()));
        let clock = Arc::new(SystemClock);
        let domain_cache = Arc::new(HistoryDomainCache::new(matching_domain_cache.clone()));
        let metrics = Arc::new(MetricsClientImpl::new(metrics_registry.clone()));
        let active_cluster_manager =
            Arc::new(super::shard_factory::DomainActiveClusterManager::new(
                domain_cache.clone(),
                persistence.executions.clone(),
                config.number_of_shards.clamp(1, i64::from(i32::MAX)) as i32,
            ));
        let failover_coordinator = super::failover::build_failover_coordinator(super::failover::FailoverDeps {
            domain_manager: Arc::new(crate::wiring::resources::failover_domain_manager::PersistenceDomainManager::new(
                domain_persistence,
            )),
            time_source: clock.clone(),
            domain_cache: domain_cache.clone(),
            config: config_adapter.clone(),
            metrics: metrics.clone(),
            history_client: Some(super::failover_client::RoutingFailoverHistoryClient::new(Arc::new(
                super::failover_client::MembershipPeerResolver {
                    membership: membership.clone(),
                    number_of_shards: config.number_of_shards.clamp(1, i64::from(i32::MAX)) as i32,
                },
            ))),
        })
        .coordinator;
        let dlq_host_budget = {
            let membership = membership.clone();
            let global_qps = config.history_task_dlq_processor_global_max_qps.clone();
            Arc::new(DynamicRateLimiter::new(Box::new(move || {
                let members = membership.member_count();
                if members == 0 {
                    return 1.0;
                }
                (global_qps() as f64 / members as f64).max(1.0)
            })))
        };
        let cluster = Arc::new(ClusterMetadataImpl::new(cluster));
        let archiver_client = Arc::new(
            super::archiver_wiring::build_client(
                &config,
                membership.clone(),
                cluster.clone(),
                persistence.history_nodes.clone(),
                archiver_provider,
            )
            .with_metrics(crate::task::deps::MetricsClient::scope(
                &*metrics,
                "ArchiverClient",
                vec![],
            )),
        );
        let matching_lb = Arc::new(cadence_common::matching_lb::MatchingLoadBalancer::new(
            Arc::new(super::matching_lb_config::HistoryLbConfig {
                dynamic: dynamic_client.clone(),
                domains: domain_cache.clone(),
            }),
        ));
        Ok(Arc::new(Self {
            archiver_client,
            dlq_host_budget,
            semaphore_metadata,
            isolation_group_store,
            config_adapter,
            config,
            persistence,
            clock,
            cluster,
            domain_cache,
            active_cluster_manager,
            matching_domain_cache,
            metrics,
            metrics_registry,
            domain_scope_cache: Arc::new(DomainMetricsScopeCacheImpl::default()),
            membership,
            client_checker: Arc::new(VersionChecker),
            query_matching: Arc::new(
                GrpcQueryMatchingClient::new(matching_resolver.clone())
                    .with_load_balancer(matching_lb.clone()),
            ),
            visibility,
            matching_resolver,
            matching_lb,
            dynamic_client,
            identity: who_am_i,
            failover_coordinator,
        }))
    }
}

/// Per-shard context handed to the queue and replication factories.
#[derive(Clone)]
pub struct ShardBuildCtx {
    pub env: Arc<HistoryEnv>,
    pub shard: Arc<ShardContext>,
    /// Filled with the engine once it is built, so queue processors that need the
    /// engine can resolve it lazily.
    pub engine_slot: Arc<OnceLock<Weak<HistoryEngine>>>,
    /// Execution core and cache of the shard, shared with the engine.
    pub core: Arc<super::engine_cache::EngineCore>,
    pub cache: Arc<super::engine_cache::EngineExecutionCache>,
}

/// Implemented by the queue unit (D2): builds the per-shard transfer / timer
/// (and cross-cluster) queue processors.
pub trait QueueFactory: Send + Sync {
    fn build_queue_processors(
        &self,
        ctx: &ShardBuildCtx,
    ) -> anyhow::Result<HashMap<HistoryTaskCategory, Arc<dyn QueueProcessor>>>;
}

/// The replication components of one engine.
pub struct ReplicationParts {
    pub dlq_handler: Arc<dyn ReplicationDLQHandler>,
    pub ack_manager: Arc<dyn ReplicationAckManager>,
    pub hydrator: Arc<dyn ReplicationHydrator>,
    pub replicator: Arc<dyn Replicator>,
    /// `replication.TaskStore` of the shard (engine pre-hydration cache).
    pub task_store: Arc<dyn crate::engine::runtime::ReplicationTaskStore>,
    /// Go `replicationDLQHandler` Start/Stop.
    pub dlq_daemon: Arc<dyn crate::replication::deps::Daemon>,
    /// Go `replicationMetricsEmitter` Start/Stop.
    pub metrics_emitter: Arc<dyn crate::replication::deps::Daemon>,
    /// Go `replicationTaskProcessors` Start/Stop.
    pub task_processors: Vec<Arc<dyn crate::replication::deps::Daemon>>,
}

/// Implemented by the replication unit (D3).
pub trait ReplicationFactory: Send + Sync {
    fn build_replication(&self, ctx: &ShardBuildCtx) -> anyhow::Result<ReplicationParts>;
}
