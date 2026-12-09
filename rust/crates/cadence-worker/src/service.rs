//! Worker process lifecycle boundary.

use crate::asyncworkflow::queue::Provider as AsyncQueueProvider;
use crate::runtime::{Lifecycle, WorkflowRegistry};
use std::sync::Arc;
use tokio::sync::{watch, Semaphore};
use tokio::task::JoinHandle;

#[derive(Debug)]
pub struct WorkerService {
    lifecycle: Lifecycle,
    registry: WorkflowRegistry,
}

impl Default for WorkerService {
    fn default() -> Self {
        let mut registry = WorkflowRegistry::default();
        let _ = registry.register(crate::parentclosepolicy::registration());
        let _ = registry.register(crate::archiver::registrations());
        let _ = registry.register(crate::domaindeprecation::registration());
        for registration in crate::failovermanager::registrations() {
            let _ = registry.register(registration);
        }
        let _ = registry.register(crate::scheduler::registration());
        for registration in crate::batcher::registrations() {
            let _ = registry.register(registration);
        }
        for registration in crate::scanner::registrations() {
            let _ = registry.register(registration);
        }
        Self {
            lifecycle: Lifecycle::default(),
            registry,
        }
    }
}

impl WorkerService {
    pub fn registrations(&self) -> impl Iterator<Item = &crate::runtime::WorkflowRegistration> {
        self.registry.iter()
    }

    /// Start the enabled pollers in Go `service.go` order and block until the
    /// process receives SIGINT/SIGTERM or `stop()` is called. Modules whose
    /// Go workflows are not yet ported to the SDK runtime stay disabled and
    /// are logged.
    pub fn start(&self, svc: &cadence_service_core::config::Config) -> anyhow::Result<()> {
        self.start_with_config(svc, &crate::config::Config::default())
    }

    pub fn start_with_config(
        &self,
        svc: &cadence_service_core::config::Config,
        config: &crate::config::Config,
    ) -> anyhow::Result<()> {
        svc.persistence.validate_mongodb_roles()?;
        if !self.lifecycle.start() {
            anyhow::bail!("worker service is already started or stopped")
        }
        let result = tokio::runtime::Runtime::new()
            .map_err(anyhow::Error::from)
            .and_then(|runtime| runtime.block_on(self.run(svc, config)));
        self.lifecycle.stop();
        result
    }

    async fn run(
        &self,
        svc: &cadence_service_core::config::Config,
        config: &crate::config::Config,
    ) -> anyhow::Result<()> {
        eprintln!("worker starting");
        let endpoint = frontend_endpoint(svc)?;
        let client = crate::client::CadenceClient::connect_lazy(&endpoint)?;
        // Go constructs the provider in server parameters before starting resources.
        let async_queue_provider = Arc::new(
            AsyncQueueProvider::new(&svc.async_workflow_queues)
                .map_err(|e| anyhow::anyhow!("failed to create async queue provider: {e}"))?,
        );
        let dynamic = crate::dynconfig::WorkerDynamicConfig::load(svc)?;
        let metrics = crate::metrics::worker_metrics_sink(svc);
        // Go starts the resource (including worker membership) before checking
        // that the system domain exists.
        let membership = crate::membership::start(svc).await?;
        let (stop_tx, stop_rx) = watch::channel(false);
        let mut tasks = Vec::new();
        let mut indexers = Vec::new();
        let result = self
            .start_modules(
                svc,
                config,
                &endpoint,
                client,
                async_queue_provider,
                dynamic,
                &membership,
                metrics,
                stop_rx,
                &mut tasks,
                &mut indexers,
            )
            .await;

        if result.is_ok() {
            eprintln!("worker started");
            wait_for_shutdown(&self.lifecycle).await;
        }
        stop_modules(stop_tx, indexers, tasks).await;
        membership.stop().await;
        eprintln!("worker stopped");
        result
    }

    #[allow(clippy::too_many_arguments)]
    async fn start_modules(
        &self,
        svc: &cadence_service_core::config::Config,
        config: &crate::config::Config,
        endpoint: &str,
        client: crate::client::CadenceClient,
        async_queue_provider: Arc<AsyncQueueProvider>,
        dynamic: crate::dynconfig::WorkerDynamicConfig,
        membership: &Arc<crate::membership::WorkerMembership>,
        metrics: crate::metrics::Sink,
        stop_rx: watch::Receiver<bool>,
        tasks: &mut Vec<JoinHandle<()>>,
        indexers: &mut Vec<IndexerHandle>,
    ) -> anyhow::Result<()> {
        let identity = format!("{}@cadence-worker", std::process::id());
        let cluster_name = current_cluster(svc);
        let limiter = {
            // Go resource_impl.go: PerMember(worker, global QPS, instance QPS, resolver).
            let dynamic = dynamic.clone();
            let membership = membership.clone();
            crate::persistence_ratelimit::new_limiter(Arc::new(move || {
                crate::persistence_ratelimit::per_member(
                    dynamic.int("worker.persistenceGlobalMaxQPS", 0) as f64,
                    dynamic.int("worker.persistenceMaxQPS", 500) as f64,
                    membership.member_count(),
                )
            }))
        };
        let domain_stores =
            crate::persistence::open_async_with_limiter(svc, limiter, dynamic.clone()).await?;
        let fenced_cassandra_queue = svc
            .persistence
            .datastores
            .get(&svc.persistence.default_store)
            .and_then(|store| store.nosql.as_ref())
            .is_some_and(|nosql| nosql.domain_replication_queue_fencing);
        if domain_stores.raw.history_sql_backend.is_some()
            || domain_stores.raw.history_mongodb.is_some()
            || domain_stores.raw.history_dynamodb.is_some()
            || fenced_cassandra_queue
        {
            tasks.push(crate::replicator::purge::start(
                domain_stores.domain_metadata.clone(),
                metrics.clone(),
                svc.persistence.enable_persistence_latency_histogram_metrics,
                stop_rx.clone(),
            ));
        }
        ensure_domain_exists(
            &domain_stores,
            &cluster_name,
            crate::workercommon::SYSTEM_DOMAIN,
        )
        .await?;
        let config = &gates_from_dynamic(&dynamic, config);
        for module in startup_plan(config) {
            match module.state {
                ModuleState::Disabled => {
                    eprintln!("worker module {} disabled by config", module.name)
                }
                ModuleState::NotPorted => {
                    eprintln!(
                        "worker module {} not started: not ported to the Rust runtime",
                        module.name
                    )
                }
                ModuleState::Run => {
                    if module.name == "indexer" {
                        match start_indexer(svc, &dynamic, &metrics).await {
                            Ok(Some(h)) => {
                                indexers.push(h);
                                eprintln!("worker module indexer started");
                            }
                            Ok(None) => eprintln!("worker module indexer not configured"),
                            Err(e) => anyhow::bail!("fail to start indexer: {e}"),
                        }
                    }
                    if module.name == "fixer" {
                        tasks.extend(start_fixer_workflow_worker(
                            &domain_stores,
                            client.clone(),
                            &identity,
                            metrics.clone(),
                            &stop_rx,
                        ));
                        eprintln!("worker module fixer started");
                    }
                    if module.name == "scanner" {
                        tasks.extend(
                            start_scanner(
                                svc,
                                &domain_stores,
                                membership,
                                client.clone(),
                                &identity,
                                &dynamic,
                                metrics.clone(),
                                &stop_rx,
                            )
                            .map_err(|e| anyhow::anyhow!("fail to start scanner: {e}"))?,
                        );
                        eprintln!("worker module scanner started");
                    }
                    if module.name == "replicator" {
                        let d = dynamic.clone();
                        tasks.extend(crate::replicator::runner::start(
                            svc,
                            &domain_stores,
                            membership.clone(),
                            dynamic.duration(
                                "worker.replicationTaskMaxRetryDuration",
                                std::time::Duration::from_secs(600),
                            ),
                            std::sync::Arc::new(move || {
                                d.bool("system.enableDomainAuditLogging", false)
                            }),
                            metrics.clone(),
                            stop_rx.clone(),
                        ));
                        eprintln!("worker module replicator started");
                    }
                    if module.name == "archiver" {
                        let section = crate::archiver::client_worker::ArchivalSection::from_yaml(
                            svc.archival.as_ref(),
                        );
                        if crate::archiver::client_worker::cluster_configured_for_archival(
                            &section, &dynamic,
                        ) {
                            verify_system_sdk_worker(&client, "archiver").await?;
                            tasks.extend(crate::archiver::client_worker::start(
                                section,
                                &domain_stores,
                                client.clone(),
                                &identity,
                                &dynamic,
                                metrics.clone(),
                                &stop_rx,
                            ));
                            eprintln!("worker module archiver started");
                        } else {
                            eprintln!("worker module archiver not started: cluster not configured for archival");
                        }
                    }
                    if module.name == "asyncworkflow" {
                        let manager = crate::asyncworkflow::ConsumerManager::new(
                            async_queue_provider.clone(),
                            domain_stores.domain_metadata.clone(),
                            client.clone(),
                            metrics.clone(),
                            dynamic.clone(),
                            config.enable_async_workflow_consumption,
                        );
                        tasks.push(manager.start(stop_rx.clone()));
                    }
                    if module.name == "scheduler" {
                        tasks.extend(crate::scheduler::client_worker::start(
                            Some(domain_stores.domain_metadata.clone()),
                            Some(membership.clone()),
                            client.clone(),
                            &identity,
                            &dynamic,
                            metrics.clone(),
                            &stop_rx,
                        ));
                        eprintln!("worker module scheduler started");
                    }
                    if module.name == "batcher" {
                        ensure_domain_exists(&domain_stores, &cluster_name, BATCHER_DOMAIN).await?;
                        let batcher = self
                            .start_batcher(
                                svc,
                                endpoint,
                                client.clone(),
                                &identity,
                                &metrics,
                                &stop_rx,
                            )
                            .await?;
                        tasks.extend(batcher);
                        eprintln!("worker module batcher started");
                    }
                    if module.name == "domaindeprecation" {
                        verify_system_sdk_worker(&client, "domain deprecator").await?;
                        tasks.extend(self.start_domain_deprecation(
                            svc,
                            endpoint,
                            client.clone(),
                            &identity,
                            &metrics,
                            &stop_rx,
                        )?);
                        eprintln!("worker module domaindeprecation started");
                    }
                    if module.name == "diagnostics" {
                        // Go: messagingClient exists only with advanced visibility.
                        let kafka = (dynamic.string("system.writeVisibilityStoreName", "db")
                            != "off"
                            && !svc.persistence.advanced_visibility_store.is_empty())
                        .then(|| svc.kafka.clone());
                        let dc = crate::diagnostics::workflow::DiagnosticsContext {
                            client: client.clone(),
                            metrics: metrics.clone(),
                            kafka,
                            cluster: current_cluster(svc),
                        };
                        let mut workflows = crate::sdk::registry::Registry::default();
                        let mut activities = crate::sdk::activity::ActivityRegistry::default();
                        crate::diagnostics::workflow::register_sdk(
                            &mut workflows,
                            &mut activities,
                            dc,
                        );
                        verify_system_sdk_worker(&client, "diagnostics").await?;
                        tasks.extend(spawn_worker_pool(
                            client.clone(),
                            (
                                crate::workercommon::SYSTEM_DOMAIN,
                                crate::diagnostics::TASK_LIST,
                            ),
                            workflows,
                            activities,
                            &identity,
                            &stop_rx,
                            WorkerConcurrency {
                                task_slots: SDK_TASK_SLOTS_PER_TASK_TYPE,
                                poll_limit: Some(crate::diagnostics::POLLERS_PER_TASK_TYPE),
                            },
                        ));
                        eprintln!("worker module diagnostics started");
                    }
                    if module.name == "failovermanager" {
                        verify_system_sdk_worker(&client, "failoverManager").await?;
                        let fc = crate::failovermanager::workflow::FailoverContext {
                            frontend: client.clone(),
                            current_cluster: current_cluster(svc),
                            remote_frontends: remote_endpoints(svc),
                        };
                        let mut workflows = crate::sdk::registry::Registry::default();
                        let mut activities = crate::sdk::activity::ActivityRegistry::default();
                        crate::failovermanager::register_sdk(&mut workflows, &mut activities, fc);
                        tasks.extend(spawn_worker_pool(
                            client.clone(),
                            (
                                crate::workercommon::SYSTEM_DOMAIN,
                                crate::failovermanager::TASK_LIST,
                            ),
                            workflows,
                            activities,
                            &identity,
                            &stop_rx,
                            WorkerConcurrency {
                                task_slots: SDK_TASK_SLOTS_PER_TASK_TYPE,
                                poll_limit: Some(SDK_POLLERS_PER_TASK_TYPE),
                            },
                        ));
                        eprintln!("worker module failovermanager started");
                    }
                    if module.name == "esanalyzer" {
                        // Go: `if s.config.EnableESAnalyzer() { s.startESAnalyzer() }`.
                        {
                            let analyzer =
                                std::sync::Arc::new(crate::esanalyzer::workflow::Analyzer {
                                    client: client.clone(),
                                    domains: Some(domain_stores.domain_metadata.clone()),
                                    http: reqwest::Client::new(),
                                    es: es_analyzer_store(svc),
                                    pinot: es_analyzer_pinot(svc),
                                    dynamic: dynamic.clone(),
                                    metrics: metrics.clone(),
                                });
                            let mut workflows = crate::sdk::registry::Registry::default();
                            let mut activities = crate::sdk::activity::ActivityRegistry::default();
                            crate::esanalyzer::workflow::register_sdk(
                                &mut workflows,
                                &mut activities,
                                analyzer,
                            );
                            crate::esanalyzer::workflow::spawn_start(client.clone());
                            tasks.extend(spawn_worker(
                                client.clone(),
                                crate::workercommon::SYSTEM_DOMAIN,
                                crate::esanalyzer::TASK_LIST,
                                workflows,
                                activities,
                                &identity,
                                &stop_rx,
                            ));
                            eprintln!("worker module esanalyzer started");
                        }
                    }
                    if module.name == "parentclosepolicy" {
                        let history = crate::parentclosepolicy::HistoryClient::Routed(
                            membership.history_resolver(svc.persistence.num_history_shards)?,
                        );
                        tasks.extend(Self::start_parent_close_policy(
                            svc,
                            history,
                            client.clone(),
                            config,
                            &identity,
                            &stop_rx,
                            metrics.clone(),
                        ));
                        eprintln!("worker module parentclosepolicy started");
                    }
                }
            }
        }
        Ok(())
    }

    /// Go `startBatcher`: one worker on the batcher domain and task list.
    async fn start_batcher(
        &self,
        svc: &cadence_service_core::config::Config,
        frontend: &str,
        client: crate::client::CadenceClient,
        identity: &str,
        metrics: &crate::metrics::Sink,
        stop: &tokio::sync::watch::Receiver<bool>,
    ) -> anyhow::Result<Vec<tokio::task::JoinHandle<()>>> {
        let backend = batcher_backend(svc, frontend, metrics)?;
        let mut activities = crate::sdk::activity::ActivityRegistry::default();
        crate::batcher::activity::register_activities(&mut activities, backend);
        let mut workflows = crate::sdk::registry::Registry::default();
        crate::batcher::workflow::register_sdk(&mut workflows);

        // The Go SDK verifies the domain on the public Frontend before polling.
        verify_sdk_domain(&client, BATCHER_DOMAIN, "batcher").await?;

        Ok(spawn_worker(
            client,
            BATCHER_DOMAIN,
            crate::batcher::TASK_LIST,
            workflows,
            activities,
            identity,
            stop,
        ))
    }

    /// Go `startDomainDeprecation`. The Go worker also serves the batcher
    /// workflows and activities through the SDK's global registry, because the
    /// deprecation workflow starts `BatchWorkflowV2` as a child on its own
    /// task list.
    fn start_domain_deprecation(
        &self,
        svc: &cadence_service_core::config::Config,
        frontend: &str,
        client: crate::client::CadenceClient,
        identity: &str,
        metrics: &crate::metrics::Sink,
        stop: &tokio::sync::watch::Receiver<bool>,
    ) -> anyhow::Result<Vec<tokio::task::JoinHandle<()>>> {
        use crate::domaindeprecation as dd;
        let channel = crate::client::endpoint_with_user_agent(frontend)?.connect_lazy();
        let remotes = remote_endpoints(svc);
        let backend = std::sync::Arc::new(dd::activity::GrpcBackend::new(
            channel,
            current_cluster(svc),
            std::sync::Arc::new(move |cluster: &str| {
                let endpoint = remotes.get(cluster)?;
                Some(
                    crate::client::endpoint_with_user_agent(endpoint)
                        .ok()?
                        .connect_lazy(),
                )
            }),
        ));
        let mut activities = crate::sdk::activity::ActivityRegistry::default();
        dd::activity::register_activities(&mut activities, backend);
        crate::batcher::activity::register_activities(
            &mut activities,
            batcher_backend(svc, frontend, metrics)?,
        );
        let mut workflows = crate::sdk::registry::Registry::default();
        dd::workflow::register_sdk(&mut workflows);
        crate::batcher::workflow::register_sdk(&mut workflows);
        Ok(spawn_worker_pool(
            client,
            (crate::workercommon::SYSTEM_DOMAIN, dd::TASK_LIST),
            workflows,
            activities,
            identity,
            stop,
            WorkerConcurrency {
                task_slots: SDK_TASK_SLOTS_PER_TASK_TYPE,
                poll_limit: Some(dd::POLLER_COUNT),
            },
        ))
    }

    fn start_parent_close_policy(
        svc: &cadence_service_core::config::Config,
        history: crate::parentclosepolicy::HistoryClient,
        client: crate::client::CadenceClient,
        config: &crate::config::Config,
        identity: &str,
        stop: &tokio::sync::watch::Receiver<bool>,
        metrics: crate::metrics::Sink,
    ) -> Vec<tokio::task::JoinHandle<()>> {
        use crate::parentclosepolicy as pcp;
        let remotes = remote_endpoints(svc);
        let backend = std::sync::Arc::new(
            crate::parentclosepolicy_processor::GrpcBackend::with_history(
                history,
                client.clone(),
                std::sync::Arc::new(move |cluster: &str| {
                    remotes
                        .get(cluster)
                        .and_then(|e| crate::client::CadenceClient::connect_lazy(e).ok())
                }),
            )
            .with_metrics(metrics),
        );
        let mut activities = crate::sdk::activity::ActivityRegistry::default();
        crate::parentclosepolicy_processor::register_activity(
            &mut activities,
            backend,
            config.parent_close_policy_system_workflows.max(1) as usize,
        );
        let mut workflows = crate::sdk::registry::Registry::default();
        pcp::register_sdk(&mut workflows);
        let decision = crate::sdk::decision_poller::DecisionWorker::new(
            client.clone(),
            std::sync::Arc::new(workflows),
            crate::sdk::decision_poller::PollerOptions {
                domain: crate::workercommon::SYSTEM_DOMAIN.to_owned(),
                task_list: pcp::TASK_LIST.to_owned(),
                identity: identity.to_owned(),
                binary_checksum: String::new(),
            },
        );
        let activity = crate::sdk::activity::ActivityWorker::new(
            client,
            std::sync::Arc::new(activities),
            crate::sdk::activity::ActivityPollerOptions {
                domain: crate::workercommon::SYSTEM_DOMAIN.to_owned(),
                task_list: pcp::TASK_LIST.to_owned(),
                identity: identity.to_owned(),
            },
        );
        vec![
            tokio::spawn(decision.run(stop.clone())),
            tokio::spawn(activity.run(stop.clone())),
        ]
    }

    pub fn stop(&self) -> bool {
        self.lifecycle.stop()
    }
}

enum IndexerHandle {
    Single(crate::indexer::Indexer),
    Dual(crate::indexer::DualIndexer),
}

impl IndexerHandle {
    fn start(&self) -> Result<(), String> {
        match self {
            Self::Single(indexer) => indexer.start(),
            Self::Dual(indexer) => indexer.start(),
        }
    }

    async fn stop(&self) {
        match self {
            Self::Single(indexer) => indexer.stop().await,
            Self::Dual(indexer) => indexer.stop().await,
        }
    }
}

async fn stop_modules(
    stop: watch::Sender<bool>,
    indexers: Vec<IndexerHandle>,
    tasks: Vec<JoinHandle<()>>,
) {
    stop.send_replace(true);
    for indexer in indexers {
        indexer.stop().await;
    }
    for task in tasks {
        if let Err(e) = task.await {
            eprintln!("worker module task failed: {e}");
        }
    }
}

/// Go `startESAnalyzer` client selection: the ES visibility store, or the
/// OS store when no ES client is configured (OS migration). `None` is Go's
/// Pinot / no-client mode.
fn es_analyzer_store(
    svc: &cadence_service_core::config::Config,
) -> Option<cadence_service_core::config::ElasticSearchConfig> {
    let p = &svc.persistence;
    let es_of = |name: &str| p.datastores.get(name).and_then(|d| d.elasticsearch.clone());
    match p.advanced_visibility_store.as_str() {
        "" => None,
        // Go `setupPinotClient`: the ES client exists only when migrating;
        // otherwise ESConfig stays nil (Pinot read mode).
        "pinot-visibility" => pinot_indexer_enabled(p)
            .then(|| es_of("es-visibility"))
            .flatten(),
        // Go `setupOSClient`: migration uses es-visibility as ES; without it
        // the OS config doubles as the ES config.
        "os-visibility" => {
            let os = es_of("os-visibility");
            match &os {
                Some(o) if o.migration.enabled => es_of("es-visibility"),
                _ => os,
            }
        }
        // Go default: `setupESClient` always reads es-visibility.
        _ => es_of("es-visibility"),
    }
}

/// Go `startESAnalyzer` Pinot client: built by `setupPinotClient` for the
/// `pinot-visibility` store (`pinot.NewPinotClient` with its table).
fn es_analyzer_pinot(
    svc: &cadence_service_core::config::Config,
) -> Option<cadence_service_core::pinot::client::PinotClient> {
    let c = svc.persistence.pinot_visibility()?;
    Some(
        cadence_service_core::pinot::client::PinotClient::from_config(
            &c.broker,
            &c.table,
            &c.service_name,
        ),
    )
}

/// True when Go's `PinotConfig.Migration.Enabled` is set (the inverse of the
/// `shouldStartIndexer` Pinot exclusion).
fn pinot_indexer_enabled(p: &cadence_service_core::config::PersistenceConfig) -> bool {
    p.pinot_visibility().is_some_and(|c| c.migration.enabled)
}

type VisibilityIndexerStores<'a> = (
    &'a cadence_service_core::config::ElasticSearchConfig,
    Option<&'a cadence_service_core::config::ElasticSearchConfig>,
);

/// Go `shouldStartIndexer` and `shouldStartMigrationIndexer`, using the
/// client configuration selected by `setupVisibilityClients`.
fn indexer_stores<'a>(
    persistence: &'a cadence_service_core::config::PersistenceConfig,
    write_store: &str,
) -> Result<Option<VisibilityIndexerStores<'a>>, String> {
    let advanced = persistence.advanced_visibility_store.as_str();
    if write_store == "off" || advanced.is_empty() {
        return Ok(None);
    }
    let store = |name: &str| {
        persistence
            .datastores
            .get(name)
            .and_then(|d| d.elasticsearch.as_ref())
            .ok_or_else(|| format!("missing {name} elasticsearch config"))
    };
    let (primary, secondary) = match advanced {
        "pinot-visibility" if !pinot_indexer_enabled(persistence) => return Ok(None),
        "os-visibility" => {
            let os = store("os-visibility")?;
            if os.migration.enabled {
                (store("es-visibility")?, Some(os))
            } else {
                (os, None)
            }
        }
        _ => (store("es-visibility")?, None),
    };
    for config in std::iter::once(primary).chain(secondary) {
        if config
            .indices
            .get("visibility")
            .is_none_or(String::is_empty)
        {
            return Err("visibility index is missing in config".into());
        }
    }
    Ok(Some((primary, secondary)))
}

/// Go `startIndexer` with the `shouldStartIndexer` gate and ES/OS selection.
async fn start_indexer(
    svc: &cadence_service_core::config::Config,
    dynamic: &crate::dynconfig::WorkerDynamicConfig,
    metrics: &crate::metrics::Sink,
) -> Result<Option<IndexerHandle>, String> {
    use crate::indexer::{DualIndexer, Indexer, IndexerConfig};
    let write_store = dynamic.string("system.writeVisibilityStoreName", "db");
    let Some((primary, secondary)) = indexer_stores(&svc.persistence, &write_store)? else {
        return Ok(None);
    };
    let d = dynamic.clone();
    let mut config = IndexerConfig::with_defaults(std::sync::Arc::new(move || {
        (
            d.bool("frontend.enableQueryAttributeValidation", true),
            d.valid_search_attributes(),
        )
    }));
    config.indexer_concurrency = dynamic.int("worker.indexerConcurrency", 1000).max(1) as usize;
    config.es_processor_num_of_workers =
        dynamic.int("worker.ESProcessorNumOfWorkers", 1).max(1) as usize;
    config.es_processor_bulk_actions = dynamic.int("worker.ESProcessorBulkActions", 1000);
    config.es_processor_bulk_size = dynamic.int("worker.ESProcessorBulkSize", 2 << 24);
    config.es_processor_flush_interval = dynamic.duration(
        "worker.ESProcessorFlushInterval",
        std::time::Duration::from_secs(1),
    );
    config.metrics = metrics.clone();
    let vis = |es: &cadence_service_core::config::ElasticSearchConfig| {
        es.indices.get("visibility").cloned().unwrap_or_default()
    };
    let handle = match secondary {
        Some(sec) => {
            let i = DualIndexer::new(
                config,
                &svc.kafka,
                primary,
                sec,
                &vis(primary),
                &vis(sec),
                &primary.consumer_name,
                &sec.consumer_name,
            )
            .await?;
            IndexerHandle::Dual(i)
        }
        None => {
            let i = Indexer::new(
                config,
                &svc.kafka,
                primary,
                &vis(primary),
                &primary.consumer_name,
                "visibility-processor",
            )?;
            IndexerHandle::Single(i)
        }
    };
    if let Err(e) = handle.start() {
        handle.stop().await;
        return Err(e);
    }
    Ok(Some(handle))
}

fn current_cluster(svc: &cadence_service_core::config::Config) -> String {
    svc.cluster_metadata
        .as_ref()
        .or(svc.legacy_cluster_metadata.as_ref())
        .map(|m| m.current_cluster_name.clone())
        .unwrap_or_default()
}

fn batcher_backend(
    svc: &cadence_service_core::config::Config,
    frontend: &str,
    metrics: &crate::metrics::Sink,
) -> anyhow::Result<std::sync::Arc<crate::batcher::grpc::GrpcBackend>> {
    let channel = crate::client::endpoint_with_user_agent(frontend)?.connect_lazy();
    let remotes = remote_endpoints(svc);
    Ok(std::sync::Arc::new(
        crate::batcher::grpc::GrpcBackend::new(
            channel,
            current_cluster(svc),
            std::sync::Arc::new(move |cluster: &str| {
                let endpoint = remotes.get(cluster)?;
                Some(
                    tonic::transport::Endpoint::from_shared(endpoint.clone())
                        .ok()?
                        .connect_lazy(),
                )
            }),
        )
        .with_metrics(metrics.clone()),
    ))
}

/// Go `scanner.Start` (task-list scanner part): SQL default store and
/// `worker.taskListScannerEnabled`, shard scanners and the history scanner.
#[allow(clippy::too_many_arguments)]
fn start_scanner(
    svc: &cadence_service_core::config::Config,
    stores: &crate::persistence::WorkerStores,
    membership: &crate::membership::WorkerMembership,
    client: crate::client::CadenceClient,
    identity: &str,
    dynamic: &crate::dynconfig::WorkerDynamicConfig,
    metrics: crate::metrics::Sink,
    stop: &watch::Receiver<bool>,
) -> anyhow::Result<Vec<JoinHandle<()>>> {
    use crate::scanner as sc;
    let history_resolver = dynamic
        .bool("worker.historyScannerEnabled", false)
        .then(|| membership.history_resolver(svc.persistence.num_history_shards))
        .transpose()?;
    let supports_task_list_scans = stores.raw.history_sql_backend.is_some()
        || stores.raw.history_mongodb.is_some()
        || stores.raw.history_dynamodb.is_some();
    let mut handles = start_shard_scanners(
        svc,
        stores,
        client.clone(),
        identity,
        dynamic,
        metrics.clone(),
        stop,
    )?;
    if supports_task_list_scans && dynamic.bool("worker.taskListScannerEnabled", true) {
        sc::spawn_start(
            client.clone(),
            sc::TASK_LIST_START,
            sc::TASK_LIST_WORKFLOW_TYPE,
        );
        let db = stores.task_store();
        let mut opts = sc::tasklist_scavenger::Options::from_dynconfig(dynamic.clone());
        opts.manual_latency_histogram =
            svc.persistence.enable_persistence_latency_histogram_metrics;
        opts.domain_name =
            sc::tasklist_scavenger::domain_name_lookup(stores.domain_metadata.clone());
        let metrics = metrics.clone();
        let mut activities = crate::sdk::activity::ActivityRegistry::default();
        let scavenger_stop = stop.clone();
        activities.register(sc::SCAVENGER_ACTIVITY_TYPE, move |ctx, _| {
            sc::tasklist_scavenger::activity(
                ctx,
                db.clone(),
                metrics.clone(),
                opts.clone(),
                scavenger_stop.clone(),
            )
        });
        let mut workflows = crate::sdk::registry::Registry::default();
        sc::daemon_workflows::register_sdk(&mut workflows);
        handles.extend(spawn_scanner_worker(
            client.clone(),
            crate::workercommon::SYSTEM_DOMAIN,
            sc::TASK_LIST,
            workflows,
            activities,
            identity,
            stop,
        ));
    }
    if let Some(resolver) = history_resolver {
        sc::spawn_start(client.clone(), sc::HISTORY_START, sc::HISTORY_WORKFLOW_TYPE);
        let deps = std::sync::Arc::new(sc::history_scavenger::Deps {
            db: stores.history_v2.clone(),
            describe: sc::history_scavenger::grpc_describe(resolver),
            domain_name: sc::tasklist_scavenger::domain_name_lookup(stores.domain_metadata.clone()),
            metrics: metrics.clone(),
            manual_latency_histogram: svc.persistence.enable_persistence_latency_histogram_metrics,
            max_retention_days: {
                let d = dynamic.clone();
                std::sync::Arc::new(move || d.int("system.maxRetentionDays", 30))
            },
        });
        let d = dynamic.clone();
        let mut activities = crate::sdk::activity::ActivityRegistry::default();
        activities.register(sc::HISTORY_SCAVENGER_ACTIVITY_TYPE, move |ctx, _| {
            let rps = d.int("worker.scannerPersistenceMaxQPS", 5);
            sc::history_scavenger::activity(ctx, deps.clone(), rps)
        });
        let mut workflows = crate::sdk::registry::Registry::default();
        sc::daemon_workflows::register_sdk(&mut workflows);
        handles.extend(spawn_scanner_worker(
            client.clone(),
            crate::workercommon::SYSTEM_DOMAIN,
            sc::HISTORY_TASK_LIST,
            workflows,
            activities,
            identity,
            stop,
        ));
    }
    Ok(handles)
}

/// Go `Service.startFixerWorkflowWorker`: a cadence-system worker on
/// `CheckDataCorruptionWorkflowTaskList` with the data corruption workflow.
fn start_fixer_workflow_worker(
    stores: &crate::persistence::WorkerStores,
    client: crate::client::CadenceClient,
    identity: &str,
    metrics: crate::metrics::Sink,
    stop: &tokio::sync::watch::Receiver<bool>,
) -> Vec<JoinHandle<()>> {
    use crate::scanner::data_corruption as dc;
    let domain_cache: std::sync::Arc<dyn crate::reconciliation::domain_cache::DomainCache> =
        std::sync::Arc::new(
            crate::reconciliation::domain_cache::PersistenceDomainCache::new(
                stores.domain_metadata.clone(),
            ),
        );
    let context = std::sync::Arc::new(dc::DataCorruptionContext {
        exec: stores.executions.clone(),
        history: stores.history_nodes.clone(),
        domain_cache,
        sink: metrics,
    });
    let mut activities = crate::sdk::activity::ActivityRegistry::default();
    dc::register_activities(&mut activities, context);
    let mut workflows = crate::sdk::registry::Registry::default();
    dc::register_workflows(&mut workflows);
    spawn_scanner_worker(
        client,
        crate::workercommon::SYSTEM_DOMAIN,
        dc::TASK_LIST,
        workflows,
        activities,
        identity,
        stop,
    )
}

/// Go `Scanner.Start` shard-scanner loop (`startShardScanner` per
/// `ShardScanners` entry: concrete, current, timers). Go registers every
/// shardscanner workflow/activity globally and keys the activity contexts by
/// workflow type, so each task-list worker gets the full registry.
fn start_shard_scanners(
    svc: &cadence_service_core::config::Config,
    stores: &crate::persistence::WorkerStores,
    client: crate::client::CadenceClient,
    identity: &str,
    dynamic: &crate::dynconfig::WorkerDynamicConfig,
    metrics: crate::metrics::Sink,
    stop: &tokio::sync::watch::Receiver<bool>,
) -> anyhow::Result<Vec<tokio::task::JoinHandle<()>>> {
    use crate::scanner as sc;
    use crate::scanner::shardscanner::activities::{Kind, ShardScannerContext};
    use std::sync::Arc;
    let blobstore: Option<Arc<dyn crate::reconciliation::blobstore::Client>> =
        match crate::reconciliation::blobstore::FileClient::from_config(svc.blobstore.as_ref()) {
            Ok(c) => Some(Arc::new(c)),
            Err(e) => {
                eprintln!("shardscanner blobstore unavailable: {e}");
                None
            }
        };
    let domain_cache: Arc<dyn crate::reconciliation::domain_cache::DomainCache> = Arc::new(
        crate::reconciliation::domain_cache::PersistenceDomainCache::new(
            stores.domain_metadata.clone(),
        ),
    );
    let mut contexts = std::collections::HashMap::new();
    let mut task_lists = Vec::new();
    for (i, t) in sc::shardscanner::hooks::ScanType::ALL
        .into_iter()
        .enumerate()
    {
        let (scan_opts, fix_opts) = (
            sc::EXECUTIONS_START_OPTIONS[2 * i],
            sc::EXECUTIONS_START_OPTIONS[2 * i + 1],
        );
        let ctx = |kind, operation| {
            Arc::new(ShardScannerContext {
                kind,
                scan_type: t,
                dynamic: dynamic.clone(),
                sink: metrics.clone(),
                operation,
                exec: stores.executions.clone(),
                history: stores.history_nodes.clone(),
                blobstore: blobstore.clone(),
                domain_cache: domain_cache.clone(),
                client: client.clone(),
            })
        };
        if t.scanner_enabled(dynamic) {
            contexts.insert(
                t.scanner_wf_type().to_owned(),
                ctx(Kind::Scanner, "ExecutionsScanner"),
            );
            let params = sc::executions::ScannerWorkflowParams {
                shards: sc::shards::Shards {
                    list: None,
                    range: Some(sc::shards::ShardRange {
                        min: 0,
                        max: svc.persistence.num_history_shards,
                    }),
                },
                ..Default::default()
            };
            sc::spawn_start_with_input(
                client.clone(),
                scan_opts,
                t.scanner_wf_type(),
                Some(crate::sdk::converter::encode(&params)?),
            );
            task_lists.push(scan_opts.task_list);
        }
        if t.fixer_enabled(dynamic) {
            contexts.insert(
                t.fixer_wf_type().to_owned(),
                ctx(Kind::Fixer, "ExecutionsFixer"),
            );
            let params = sc::executions::FixerWorkflowParams {
                scanner_workflow_workflow_id: scan_opts.workflow_id.to_owned(),
                ..Default::default()
            };
            sc::spawn_start_with_input(
                client.clone(),
                fix_opts,
                t.fixer_wf_type(),
                Some(crate::sdk::converter::encode(&params)?),
            );
            task_lists.push(fix_opts.task_list);
        }
    }
    let contexts = Arc::new(contexts);
    let mut handles = Vec::new();
    for tl in task_lists {
        let mut activities = crate::sdk::activity::ActivityRegistry::default();
        sc::shardscanner::activities::register(&mut activities, contexts.clone());
        let mut workflows = crate::sdk::registry::Registry::default();
        sc::shardscanner::workflows::register(&mut workflows);
        handles.extend(spawn_scanner_worker(
            client.clone(),
            crate::workercommon::SYSTEM_DOMAIN,
            tl,
            workflows,
            activities,
            identity,
            stop,
        ));
    }
    Ok(handles)
}

/// One decision worker plus one activity worker on a domain and task list.
pub(crate) fn spawn_worker(
    client: crate::client::CadenceClient,
    domain: &str,
    task_list: &str,
    workflows: crate::sdk::registry::Registry,
    activities: crate::sdk::activity::ActivityRegistry,
    identity: &str,
    stop: &tokio::sync::watch::Receiver<bool>,
) -> Vec<tokio::task::JoinHandle<()>> {
    spawn_worker_pool(
        client,
        (domain, task_list),
        workflows,
        activities,
        identity,
        stop,
        WorkerConcurrency {
            task_slots: 1,
            poll_limit: None,
        },
    )
}

// Defaults from the pinned Go SDK internal_worker.go.
const SDK_TASK_SLOTS_PER_TASK_TYPE: usize = 1000;
const SDK_POLLERS_PER_TASK_TYPE: usize = 2;

/// The Go workflow and activity workers each check the system domain on start.
async fn verify_system_sdk_worker(
    client: &crate::client::CadenceClient,
    module: &str,
) -> anyhow::Result<()> {
    for _ in 0..2 {
        verify_sdk_domain(client, crate::workercommon::SYSTEM_DOMAIN, module).await?;
    }
    Ok(())
}

/// Go SDK `verifyDomainExist` accepts other errors. The two errors it returns
/// are both non-retryable under `isServiceTransientError`.
async fn verify_sdk_domain(
    client: &crate::client::CadenceClient,
    domain: &str,
    module: &str,
) -> anyhow::Result<()> {
    use cadence_proto::api::{describe_domain_request::DescribeBy, DescribeDomainRequest};
    use tonic::Code;
    let request = DescribeDomainRequest {
        describe_by: Some(DescribeBy::Name(domain.to_owned())),
    };
    if let Err(error) = client.domain_api().describe_domain(request).await {
        match (
            error.code(),
            crate::parentclosepolicy_processor::detail_name(&error).as_str(),
        ) {
            (Code::NotFound, "uber.cadence.api.v1.EntityNotExistsError")
            | (Code::InvalidArgument, "") => {
                return Err(anyhow::Error::new(error)
                    .context(format!("error starting {module} in {domain}")));
            }
            _ => eprintln!("unable to verify {module} domain {domain}: {error}"),
        }
    }
    Ok(())
}

pub(crate) fn spawn_default_sdk_worker(
    client: crate::client::CadenceClient,
    task_list: &str,
    workflows: crate::sdk::registry::Registry,
    activities: crate::sdk::activity::ActivityRegistry,
    identity: &str,
    stop: &watch::Receiver<bool>,
) -> Vec<JoinHandle<()>> {
    spawn_worker_pool(
        client,
        (crate::workercommon::SYSTEM_DOMAIN, task_list),
        workflows,
        activities,
        identity,
        stop,
        WorkerConcurrency {
            task_slots: SDK_TASK_SLOTS_PER_TASK_TYPE,
            poll_limit: Some(SDK_POLLERS_PER_TASK_TYPE),
        },
    )
}

struct WorkerConcurrency {
    task_slots: usize,
    poll_limit: Option<usize>,
}

fn spawn_worker_pool(
    client: crate::client::CadenceClient,
    (domain, task_list): (&str, &str),
    workflows: crate::sdk::registry::Registry,
    activities: crate::sdk::activity::ActivityRegistry,
    identity: &str,
    stop: &tokio::sync::watch::Receiver<bool>,
    concurrency: WorkerConcurrency,
) -> Vec<tokio::task::JoinHandle<()>> {
    let mut decision = crate::sdk::decision_poller::DecisionWorker::new(
        client.clone(),
        std::sync::Arc::new(workflows),
        crate::sdk::decision_poller::PollerOptions {
            domain: domain.to_owned(),
            task_list: task_list.to_owned(),
            identity: identity.to_owned(),
            binary_checksum: String::new(),
        },
    );
    let mut activity = crate::sdk::activity::ActivityWorker::new(
        client,
        std::sync::Arc::new(activities),
        crate::sdk::activity::ActivityPollerOptions {
            domain: domain.to_owned(),
            task_list: task_list.to_owned(),
            identity: identity.to_owned(),
        },
    );
    if let Some(limit) = concurrency.poll_limit {
        decision = decision.with_poll_limit(Arc::new(Semaphore::new(limit)));
        activity = activity.with_poll_limit(Arc::new(Semaphore::new(limit)));
    }
    let mut tasks = Vec::with_capacity(2 * concurrency.task_slots);
    for _ in 0..concurrency.task_slots {
        tasks.push(tokio::spawn(decision.clone().run(stop.clone())));
        tasks.push(if task_list == crate::scanner::TASK_LIST {
            tokio::spawn(activity.clone().run_draining(stop.clone()))
        } else {
            tokio::spawn(activity.clone().run(stop.clone()))
        });
    }
    tasks
}

// Go scanner.Start sets the execution limits. The pinned SDK supplies the
// independent poller defaults.
pub(crate) const SCANNER_TASK_SLOTS_PER_TASK_TYPE: usize = 10;
pub(crate) const SCANNER_POLLERS_PER_TASK_TYPE: usize = SDK_POLLERS_PER_TASK_TYPE;

fn spawn_scanner_worker(
    client: crate::client::CadenceClient,
    domain: &str,
    task_list: &str,
    workflows: crate::sdk::registry::Registry,
    activities: crate::sdk::activity::ActivityRegistry,
    identity: &str,
    stop: &tokio::sync::watch::Receiver<bool>,
) -> Vec<tokio::task::JoinHandle<()>> {
    spawn_worker_pool(
        client,
        (domain, task_list),
        workflows,
        activities,
        identity,
        stop,
        WorkerConcurrency {
            task_slots: SCANNER_TASK_SLOTS_PER_TASK_TYPE,
            poll_limit: Some(SCANNER_POLLERS_PER_TASK_TYPE),
        },
    )
}

/// Go `constants.BatcherLocalDomainName`.
pub const BATCHER_DOMAIN: &str = "cadence-batcher";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ModuleState {
    Run,
    Disabled,
    NotPorted,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Module {
    pub name: &'static str,
    pub state: ModuleState,
}

/// Go `NewConfig`: every `Enable*` gate is read from dynamic config with the
/// Go key; the facade value is only the fallback default.
pub fn gates_from_dynamic(
    dynamic: &crate::dynconfig::WorkerDynamicConfig,
    base: &crate::config::Config,
) -> crate::config::Config {
    let mut c = base.clone();
    c.enable_batcher = dynamic.bool("worker.enableBatcher", base.enable_batcher);
    c.enable_parent_close_policy_worker = dynamic.bool(
        "system.enableParentClosePolicyWorker",
        base.enable_parent_close_policy_worker,
    );
    // Go `NumParentClosePolicySystemWorkflows` (history.numParentClosePolicySystemWorkflows, 10).
    c.parent_close_policy_system_workflows = dynamic.int(
        "history.numParentClosePolicySystemWorkflows",
        base.parent_close_policy_system_workflows as i64,
    ) as i32;
    c.enable_es_analyzer = dynamic.bool("system.enableESAnalyzer", base.enable_es_analyzer);
    c.enable_failover_manager =
        dynamic.bool("system.enableFailoverManager", base.enable_failover_manager);
    c.enable_domain_audit_logging = dynamic.bool(
        "system.enableDomainAuditLogging",
        base.enable_domain_audit_logging,
    );
    c
}

/// Go `service.go` startup order with its config gates. Only modules whose
/// workflows run on the SDK runtime are `Run`.
pub fn startup_plan(config: &crate::config::Config) -> Vec<Module> {
    use ModuleState::*;
    vec![
        Module {
            name: "scanner",
            state: Run,
        },
        Module {
            name: "fixer",
            state: Run,
        },
        Module {
            name: "indexer",
            state: Run,
        },
        Module {
            name: "replicator",
            state: Run,
        },
        Module {
            name: "diagnostics",
            state: Run,
        },
        Module {
            name: "domaindeprecation",
            state: Run,
        },
        Module {
            name: "archiver",
            state: Run,
        },
        Module {
            name: "batcher",
            state: if config.enable_batcher { Run } else { Disabled },
        },
        // Go `startSchedulerWorkerManager` always runs; per-domain gate is
        // dynamic `worker.enableScheduler`.
        Module {
            name: "scheduler",
            state: Run,
        },
        Module {
            name: "parentclosepolicy",
            state: if config.enable_parent_close_policy_worker {
                Run
            } else {
                Disabled
            },
        },
        // Go gate is the dynamic `system.enableESAnalyzer` (default false),
        // checked when the module starts.
        Module {
            name: "esanalyzer",
            state: if config.enable_es_analyzer {
                Run
            } else {
                Disabled
            },
        },
        Module {
            name: "failovermanager",
            state: if config.enable_failover_manager {
                Run
            } else {
                Disabled
            },
        },
        Module {
            name: "asyncworkflow",
            // The manager reads its dynamic enable flag on every refresh.
            state: Run,
        },
    ]
}

/// Go builds the public client from the current cluster's `rpcAddress`.
pub fn frontend_endpoint(svc: &cadence_service_core::config::Config) -> anyhow::Result<String> {
    let meta = svc
        .cluster_metadata
        .as_ref()
        .or(svc.legacy_cluster_metadata.as_ref())
        .ok_or_else(|| anyhow::anyhow!("ClusterGroupMetadata cannot be empty"))?;
    let info = meta
        .cluster_group
        .get(&meta.current_cluster_name)
        .or_else(|| meta.cluster_information.get(&meta.current_cluster_name))
        .ok_or_else(|| {
            anyhow::anyhow!(
                "current cluster {} not in cluster group",
                meta.current_cluster_name
            )
        })?;
    Ok(endpoint_url(&info.rpc_address))
}

fn endpoint_url(address: &str) -> String {
    if address.contains("://") {
        address.to_owned()
    } else {
        format!("http://{address}")
    }
}

/// Remote clusters' frontend addresses keyed by cluster name.
pub fn remote_endpoints(
    svc: &cadence_service_core::config::Config,
) -> std::collections::HashMap<String, String> {
    let mut out = std::collections::HashMap::new();
    if let Some(meta) = svc
        .cluster_metadata
        .as_ref()
        .or(svc.legacy_cluster_metadata.as_ref())
    {
        for (name, info) in meta
            .cluster_group
            .iter()
            .chain(meta.cluster_information.iter())
        {
            // Go cluster.NewMetadata drops disabled clusters before
            // computing remote clusters.
            if info.enabled && *name != meta.current_cluster_name && !info.rpc_address.is_empty() {
                out.entry(name.clone())
                    .or_insert_with(|| endpoint_url(&info.rpc_address));
            }
        }
    }
    out
}

/// Configured History address for callers using a fixed channel.
pub fn history_endpoint(svc: &cadence_service_core::config::Config) -> String {
    let rpc = svc
        .services
        .get("history")
        .map(|s| s.rpc.clone())
        .unwrap_or_default();
    let host = if rpc.bind_on_ip.is_empty() || rpc.bind_on_ip == "0.0.0.0" {
        "127.0.0.1".to_owned()
    } else {
        rpc.bind_on_ip
    };
    let port = if rpc.grpc_port == 0 {
        7934
    } else {
        rpc.grpc_port
    };
    format!("http://{host}:{port}")
}

/// Go `Service.ensureDomainExists`: DomainManager.GetDomain by name; on
/// EntityNotExists register the local system domain through persistence;
/// any other error is fatal.
async fn ensure_domain_exists(
    stores: &crate::persistence::WorkerStores,
    current_cluster: &str,
    domain: &str,
) -> anyhow::Result<()> {
    use cadence_persistence::matching_domain_metadata::DomainReadError;
    let dm = stores.domain_metadata.clone();
    let name = domain.to_owned();
    let read = tokio::task::spawn_blocking(move || dm.get_domain_typed(Some(&name), None)).await?;
    match read {
        Ok(_) => Ok(()),
        Err(DomainReadError::NotFound(_)) => {
            eprintln!("domain {domain} does not exist, attempting to register domain");
            register_system_domain(stores, current_cluster, domain).await
        }
        Err(DomainReadError::Other(e)) => {
            anyhow::bail!("failed to verify if system domain exists: {e}")
        }
    }
}

/// Go `common/constants`: SystemDomainID / BatcherDomainID / ShadowerDomainID.
fn system_domain_id(domain: &str) -> &'static str {
    match domain {
        crate::workercommon::SYSTEM_DOMAIN => "32049b68-7872-4094-8e63-d0dd59896a83",
        BATCHER_DOMAIN => "3116607e-419b-4783-85fc-47726a4c3fe9",
        "cadence-shadower" => "59c51119-1b41-4a28-986d-d6e377716f82",
        _ => "",
    }
}

/// Go `Service.registerSystemDomain`.
async fn register_system_domain(
    stores: &crate::persistence::WorkerStores,
    current_cluster: &str,
    domain: &str,
) -> anyhow::Result<()> {
    use cadence_api::types::{
        ClusterReplicationConfiguration, DomainConfiguration, DomainInfo,
        DomainReplicationConfiguration,
    };
    use cadence_persistence::matching_domain_metadata::MatchingDomainMetadata;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as i64)
        .unwrap_or_default();
    let dm = stores.domain_metadata.clone();
    let mut metadata = MatchingDomainMetadata {
        info: DomainInfo {
            name: domain.to_owned(),
            uuid: system_domain_id(domain).to_owned(),
            description: "Cadence internal system domain".to_owned(),
            status: Some(cadence_api::enums::DomainStatus::Registered),
            ..DomainInfo::default()
        },
        configuration: DomainConfiguration {
            // constants.SystemDomainRetentionDays
            workflow_execution_retention_period_in_days: 7,
            emit_metric: true,
            ..DomainConfiguration::default()
        },
        replication: DomainReplicationConfiguration {
            active_cluster_name: current_cluster.to_owned(),
            // cluster.GetOrUseDefaultClusters(current, nil)
            clusters: vec![ClusterReplicationConfiguration {
                cluster_name: current_cluster.to_owned(),
            }],
            active_clusters: None,
        },
        is_global_domain: false,
        archival_bucket: String::new(),
        status_raw: 0,
        archival_status_raw: 0,
        history_archival_status_raw: 0,
        visibility_archival_status_raw: 0,
        config_version: 0,
        notification_version: 0,
        failover_notification_version: 0,
        // constants.EmptyVersion
        failover_version: -24,
        // common.InitialPreviousFailoverVersion
        previous_failover_version: -1,
        failover_end_time_nanos: None,
        last_updated_time_nanos: now,
        bad_binaries: None,
        isolation_groups: None,
        async_workflow_config: None,
        active_clusters_config: None,
        decoded_bad_binaries: None,
        decoded_isolation_groups: None,
        decoded_async_workflow_config: None,
        config_decode_error: None,
    };
    let name = domain.to_owned();
    let result = tokio::task::spawn_blocking(move || {
        let version = dm.metadata_version()?;
        metadata.notification_version = version;
        match dm.create_domain(&metadata, version) {
            Ok(()) => Ok(()),
            // Go: *types.DomainAlreadyExistsError -> return
            Err(e) if dm.get_domain(Some(&name), None).is_ok() => {
                eprintln!("system domain {name} already exists: {e}");
                Ok(())
            }
            Err(e) => Err(e),
        }
    })
    .await?;
    result.map_err(|e| anyhow::anyhow!("failed to register system domain: {e}"))
}

async fn wait_for_shutdown(lifecycle: &Lifecycle) {
    use tokio::signal::unix::{signal, SignalKind};
    let mut term = signal(SignalKind::terminate()).ok();
    let mut tick = tokio::time::interval(std::time::Duration::from_millis(500));
    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => return,
            _ = async { match term.as_mut() { Some(t) => { t.recv().await; } None => std::future::pending().await } } => return,
            _ = tick.tick() => {
                if lifecycle.state() != crate::runtime::State::Running { return; }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn scanner_workers_start_twenty_task_slots_each() {
        let (_stop, stopped) = tokio::sync::watch::channel(true);
        for task_list in [
            crate::scanner::TASK_LIST,
            crate::scanner::HISTORY_TASK_LIST,
            crate::scanner::data_corruption::TASK_LIST,
        ] {
            let handles = spawn_scanner_worker(
                crate::client::CadenceClient::connect_lazy("http://127.0.0.1:1").unwrap(),
                crate::workercommon::SYSTEM_DOMAIN,
                task_list,
                Default::default(),
                Default::default(),
                "scanner-test",
                &stopped,
            );
            assert_eq!(handles.len(), 20);
            for handle in handles {
                handle.await.unwrap();
            }
        }
    }

    #[test]
    fn plan_follows_go_order_and_gates() {
        let mut c = crate::config::Config {
            enable_batcher: false,
            ..Default::default()
        };
        let plan = startup_plan(&c);
        let names: Vec<_> = plan.iter().map(|m| m.name).collect();
        assert_eq!(names[0], "scanner");
        assert_eq!(names[9], "parentclosepolicy");
        assert_eq!(plan[7].state, ModuleState::Disabled);
        assert_eq!(state(&plan, "domaindeprecation"), ModuleState::Run);
        assert_eq!(plan[9].state, ModuleState::Run);
        c.enable_parent_close_policy_worker = false;
        assert_eq!(startup_plan(&c)[9].state, ModuleState::Disabled);
    }

    fn state(plan: &[Module], name: &str) -> ModuleState {
        plan.iter().find(|m| m.name == name).unwrap().state
    }

    #[tokio::test]
    async fn batcher_start_checks_domain_before_spawning_pollers() {
        use cadence_proto::api::domain_api_server::DomainApiServer;
        use tonic::transport::server::TcpIncoming;
        use tonic::{transport::Server, Status};

        let worker = WorkerService::default();
        let (_stop_tx, stop_rx) = watch::channel(true);
        for (frontend_error, expected_error) in [
            (None, Some("Domain cadence-batcher does not exist.")),
            (
                Some(Status::invalid_argument("invalid domain")),
                Some("invalid domain"),
            ),
            (Some(Status::unavailable("frontend starting")), None),
            (Some(Status::not_found("service unavailable")), None),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = format!("http://{}", listener.local_addr().unwrap());
            let incoming = TcpIncoming::from_listener(listener, true, None).unwrap();
            let frontend = cadence_matching::grpc::Frontend {
                state: Default::default(),
            };
            // Tonic's interceptor trait requires returning Status by value.
            #[allow(clippy::result_large_err)]
            let domain_api =
                DomainApiServer::with_interceptor(frontend, move |request| match &frontend_error {
                    Some(error) => Err(error.clone()),
                    None => Ok(request),
                });
            let server = tokio::spawn(
                Server::builder()
                    .add_service(domain_api)
                    .serve_with_incoming(incoming),
            );
            let result = worker
                .start_batcher(
                    &Default::default(),
                    &endpoint,
                    crate::client::CadenceClient::connect_lazy(&endpoint).unwrap(),
                    "test-worker",
                    &crate::metrics::noop(),
                    &stop_rx,
                )
                .await;
            match expected_error {
                Some(message) => {
                    let error = result.unwrap_err();
                    assert_eq!(
                        error.to_string(),
                        "error starting batcher in cadence-batcher"
                    );
                    assert!(error.root_cause().to_string().contains(message));
                }
                None => {
                    let tasks = result.unwrap();
                    assert_eq!(tasks.len(), 2);
                    for task in tasks {
                        task.await.unwrap();
                    }
                }
            }
            server.abort();
        }
    }

    #[tokio::test]
    async fn domain_deprecation_poller_pool_observes_shutdown() {
        let endpoint = "http://127.0.0.1:1";
        let (_stop_tx, stop_rx) = tokio::sync::watch::channel(true);
        let tasks = WorkerService::default()
            .start_domain_deprecation(
                &Default::default(),
                endpoint,
                crate::client::CadenceClient::connect_lazy(endpoint).unwrap(),
                "test-worker",
                &crate::metrics::noop(),
                &stop_rx,
            )
            .unwrap();
        assert_eq!(tasks.len(), 2 * SDK_TASK_SLOTS_PER_TASK_TYPE);
        for task in tasks {
            tokio::time::timeout(std::time::Duration::from_secs(1), task)
                .await
                .expect("pollers must exit on shutdown")
                .expect("poller panicked");
        }
    }

    #[tokio::test]
    async fn archiver_uses_the_default_sdk_execution_slots() {
        let (_stop_tx, stop_rx) = watch::channel(true);
        let tasks = spawn_default_sdk_worker(
            crate::client::CadenceClient::connect_lazy("http://127.0.0.1:1").unwrap(),
            crate::archiver::TASK_LIST,
            Default::default(),
            Default::default(),
            "test-worker",
            &stop_rx,
        );
        assert_eq!(tasks.len(), 2 * SDK_TASK_SLOTS_PER_TASK_TYPE);
        for task in tasks {
            task.await.unwrap();
        }
    }

    #[tokio::test]
    async fn system_sdk_worker_checks_both_pools_and_rejects_bad_requests() {
        use cadence_proto::api::domain_api_server::DomainApiServer;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tonic::transport::{server::TcpIncoming, Server};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let incoming = TcpIncoming::from_listener(listener, true, None).unwrap();
        let frontend = cadence_matching::grpc::Frontend {
            state: Default::default(),
        };
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        #[allow(clippy::result_large_err)]
        let api = DomainApiServer::with_interceptor(frontend, move |_request| {
            match count.fetch_add(1, Ordering::Relaxed) {
                0 => Err(tonic::Status::not_found("untyped transport error")),
                _ => Err(tonic::Status::invalid_argument("invalid domain")),
            }
        });
        let server = tokio::spawn(
            Server::builder()
                .add_service(api)
                .serve_with_incoming(incoming),
        );
        let client = crate::client::CadenceClient::connect_lazy(endpoint).unwrap();
        let error = verify_system_sdk_worker(&client, "diagnostics")
            .await
            .unwrap_err();
        assert!(error.root_cause().to_string().contains("invalid domain"));
        assert_eq!(calls.load(Ordering::Relaxed), 2);
        server.abort();
    }

    #[test]
    fn dynamic_gates_default_like_go() {
        let d = crate::dynconfig::WorkerDynamicConfig::default();
        let plan = startup_plan(&gates_from_dynamic(&d, &Default::default()));
        assert_eq!(state(&plan, "batcher"), ModuleState::Run);
        assert_eq!(state(&plan, "parentclosepolicy"), ModuleState::Run);
        assert_eq!(state(&plan, "failovermanager"), ModuleState::Run);
        assert_eq!(state(&plan, "asyncworkflow"), ModuleState::Run);
        assert_eq!(state(&plan, "esanalyzer"), ModuleState::Disabled);
    }

    #[test]
    fn dynamic_gates_toggle_each_module() {
        let off = crate::dynconfig::WorkerDynamicConfig::from_yaml_for_test(
            "worker.enableBatcher:\n- value: false\nsystem.enableParentClosePolicyWorker:\n- value: false\nsystem.enableFailoverManager:\n- value: false\nworker.enableAsyncWorkflowConsumption:\n- value: false\nsystem.enableESAnalyzer:\n- value: true\n",
        );
        let plan = startup_plan(&gates_from_dynamic(&off, &Default::default()));
        assert_eq!(state(&plan, "batcher"), ModuleState::Disabled);
        assert_eq!(state(&plan, "parentclosepolicy"), ModuleState::Disabled);
        assert_eq!(state(&plan, "failovermanager"), ModuleState::Disabled);
        assert_eq!(state(&plan, "asyncworkflow"), ModuleState::Run);
        assert_eq!(state(&plan, "esanalyzer"), ModuleState::Run);
    }

    #[test]
    fn parent_close_policy_workflow_count_is_dynamic() {
        let d = crate::dynconfig::WorkerDynamicConfig::from_yaml_for_test(
            "history.numParentClosePolicySystemWorkflows:\n- value: 4\n",
        );
        assert_eq!(
            gates_from_dynamic(&d, &Default::default()).parent_close_policy_system_workflows,
            4
        );
        assert_eq!(
            gates_from_dynamic(
                &crate::dynconfig::WorkerDynamicConfig::from_yaml_for_test(""),
                &Default::default()
            )
            .parent_close_policy_system_workflows,
            10
        );
    }

    fn pinot_cfg(migration: bool) -> cadence_service_core::config::Config {
        let yaml = format!(
            "persistence:\n  advancedVisibilityStore: pinot-visibility\n  datastores:\n    pinot-visibility:\n      pinot:\n        broker: localhost:8099\n        table: tbl\n        migration:\n          enabled: {migration}\n"
        );
        serde_yaml::from_str(&yaml).unwrap()
    }

    #[test]
    fn pinot_without_migration_skips_indexer_and_uses_pinot_read_mode() {
        let svc = pinot_cfg(false);
        assert!(!pinot_indexer_enabled(&svc.persistence));
        assert!(es_analyzer_store(&svc).is_none());
        let p = es_analyzer_pinot(&svc).unwrap();
        assert_eq!(p.table_name(), "tbl");
        assert!(indexer_stores(&svc.persistence, "es").unwrap().is_none());
    }

    #[test]
    fn pinot_migration_enables_indexer_gate() {
        assert!(pinot_indexer_enabled(&pinot_cfg(true).persistence));
    }

    #[test]
    fn open_search_migration_requires_elasticsearch_as_primary() {
        let mut svc: cadence_service_core::config::Config = serde_yaml::from_str(
            r#"
persistence:
  advancedVisibilityStore: os-visibility
  datastores:
    es-visibility:
      elasticsearch:
        indices: {visibility: es-index}
    os-visibility:
      elasticsearch:
        indices: {visibility: os-index}
        migration: {enabled: true}
"#,
        )
        .unwrap();
        let (primary, secondary) = indexer_stores(&svc.persistence, "es").unwrap().unwrap();
        assert_eq!(primary.indices["visibility"], "es-index");
        assert_eq!(secondary.unwrap().indices["visibility"], "os-index");

        svc.persistence.datastores.remove("es-visibility");
        assert!(indexer_stores(&svc.persistence, "es").is_err());
        assert!(indexer_stores(&svc.persistence, "off").unwrap().is_none());
    }

    #[test]
    fn failed_worker_start_transitions_to_stopped() {
        let worker = WorkerService::default();
        let error = worker.start(&Default::default()).unwrap_err();
        assert!(error.to_string().contains("ClusterGroupMetadata"));
        assert_eq!(worker.lifecycle.state(), crate::runtime::State::Stopped);
        assert!(!worker.stop());
    }

    #[test]
    fn malformed_async_queue_fails_before_worker_resource_startup() {
        let mut svc: cadence_service_core::config::Config = serde_yaml::from_str(
            r#"
clusterGroupMetadata:
  currentClusterName: active
  clusterGroup:
    active: {rpcAddress: '127.0.0.1:7833'}
services:
  worker:
    rpc: {bindOnLocalHost: true, bindOnIP: '127.0.0.1'}
"#,
        )
        .unwrap();
        assert_eq!(
            WorkerService::default()
                .start(&svc)
                .unwrap_err()
                .to_string(),
            "bindOnLocalHost and bindOnIP are mutually exclusive"
        );

        for (queue, reason) in [
            ("{type: sqs}", "queue type sqs not registered"),
            (
                "{type: kafka, config: {connection: {brokers: {host: kafka}}}}",
                "bad config:",
            ),
        ] {
            svc.async_workflow_queues = serde_yaml::from_str(&format!("queue: {queue}")).unwrap();
            let worker = WorkerService::default();
            let error = worker.start(&svc).unwrap_err().to_string();
            assert!(
                error.starts_with(&format!("failed to create async queue provider: {reason}")),
                "{error}"
            );
            assert_eq!(worker.lifecycle.state(), crate::runtime::State::Stopped);
        }
    }

    #[tokio::test]
    async fn stop_modules_signals_and_joins_poller_tasks() {
        let (stop, mut stopped) = watch::channel(false);
        let (finished, mut joined) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            assert!(*stopped.wait_for(|stopping| *stopping).await.unwrap());
            tokio::task::yield_now().await;
            finished.send(()).unwrap();
        });

        stop_modules(stop, Vec::new(), vec![task]).await;
        joined.try_recv().unwrap();
    }

    #[test]
    fn endpoint_gets_http_scheme() {
        assert_eq!(endpoint_url("localhost:7833"), "http://localhost:7833");
        assert_eq!(endpoint_url("https://x:1"), "https://x:1");
    }
}
