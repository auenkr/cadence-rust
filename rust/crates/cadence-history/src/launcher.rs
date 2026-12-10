//! Startup of the `cadence-history` binary: the History role of Go `cmd/server`
//! (`cadence-server start --services history`) -- config load, resources, shard
//! registry, handler chain, Thrift/TChannel + gRPC servers, Ringpop membership,
//! health and graceful shutdown.
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use cadence_common::cluster::Metadata;
use cadence_common::membership::{Host, Ring};
use cadence_matching::matching_peer_provider::{MatchingPeerProvider, PeerMember};
use cadence_matching::matching_ringpop_provider::MatchingRingpopProvider;
use cadence_service_core::cli::{Cli, Command};
use cadence_service_core::config::{
    self as svc_config, Config as ServiceConfig, DynamicConfigProvider, RpcConfig,
};
use cadence_service_core::service::ServiceName;

use crate::config::Config;
use crate::config_collection::{Collection, DynamicClient};
use crate::service::{MembershipControl, Service};
use crate::wiring::assembly::controller::ShardRegistry;
use crate::wiring::assembly::env::{HistoryEnv, HistoryEnvParams};
use crate::wiring::assembly::queue_factory::ExecQueueFactory;
use crate::wiring::assembly::queue_provider::HistoryQueueExecProvider;
use crate::wiring::assembly::replication_builders::{
    RegistryHistoryClient, ReplicationFactoryImpl,
};
use crate::wiring::resources::dynconfig::FileDynamicClient;
use crate::wiring::resources::membership_feed::{refresh_from_snapshot, spawn_membership_feed};
use crate::wiring::resources::query_matching::ChannelResolver;

/// Go role label gossiped through Ringpop (`service.History` full name).
pub const HISTORY_RINGPOP_SERVICE: &str = "cadence-history";
const MATCHING_RINGPOP_SERVICE: &str = "cadence-matching";
const DEFAULT_HISTORY_TCHANNEL_PORT: u16 = 7934;
const DEFAULT_HISTORY_GRPC_PORT: u16 = 7834;
const DEFAULT_MAX_MESSAGE_SIZE: usize = 4 * 1024 * 1024;

/// `membership.Resolver.EvictSelf` over the Ringpop provider.
struct RingpopMembership(Arc<MatchingRingpopProvider>);

#[async_trait]
impl MembershipControl for RingpopMembership {
    async fn evict_self(&self) {
        if let Err(e) = self.0.self_evict().await {
            tracing::warn!(error = %e, "evicting self from the Ringpop membership failed");
        }
    }
}

fn bind_ip(rpc: &RpcConfig) -> anyhow::Result<IpAddr> {
    if !rpc.bind_on_ip.is_empty() {
        return rpc.bind_on_ip.parse().map_err(|e| {
            anyhow::anyhow!("invalid history rpc.bindOnIP {:?}: {e}", rpc.bind_on_ip)
        });
    }
    Ok(if rpc.bind_on_local_host {
        IpAddr::from([127, 0, 0, 1])
    } else {
        IpAddr::from([0, 0, 0, 0])
    })
}

fn hostname() -> String {
    std::env::var("HOSTNAME")
        .ok()
        .filter(|h| !h.is_empty())
        .or_else(|| {
            std::fs::read_to_string("/etc/hostname")
                .ok()
                .map(|h| h.trim().to_string())
        })
        .filter(|h| !h.is_empty())
        .unwrap_or_else(|| "localhost".to_string())
}

async fn shutdown_signal() -> anyhow::Result<()> {
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {
        r = tokio::signal::ctrl_c() => r.map_err(anyhow::Error::from),
        _ = terminate.recv() => Ok(()),
    }
}

/// Go `--auto-setup`: run the schema helper (see the Matching launcher).
fn run_schema_helper() -> anyhow::Result<()> {
    let helper = std::env::var("CADENCE_SCHEMA_HELPER")
        .unwrap_or_else(|_| "/usr/local/bin/cadence-auto-setup.sh".into());
    let status = std::process::Command::new(&helper)
        .status()
        .map_err(|e| anyhow::anyhow!("auto-setup: cannot run schema helper {helper}: {e}"))?;
    anyhow::ensure!(
        status.success(),
        "auto-setup: schema helper {helper} failed: {status}"
    );
    Ok(())
}

fn load_config(
    config: Option<String>,
    env: Option<String>,
    zone: Option<String>,
    root: Option<String>,
) -> anyhow::Result<ServiceConfig> {
    let root = root
        .map(std::path::PathBuf::from)
        .unwrap_or(std::env::current_dir()?);
    let config = match config {
        Some(path) if std::path::Path::new(&path).is_relative() => {
            let joined = root.join(&path);
            Some(if joined.exists() {
                joined.to_string_lossy().into_owned()
            } else {
                path
            })
        }
        Some(path) => Some(path),
        None => {
            let dir = root.join("config");
            dir.is_dir().then(|| dir.to_string_lossy().into_owned())
        }
    };
    let cfg = match config {
        Some(path) if std::path::Path::new(&path).is_dir() => {
            let var = |names: &[&str]| names.iter().find_map(|n| std::env::var(n).ok());
            let env = env
                .or_else(|| var(&["CADENCE_ENVIRONMENT"]))
                .unwrap_or_default();
            let zone = zone
                .or_else(|| var(&["CADENCE_AVAILABILITY_ZONE", "CADENCE_AVAILABILTY_ZONE"]))
                .unwrap_or_default();
            ServiceConfig::from_layers(&path, &env, &zone)?
        }
        Some(path) => ServiceConfig::from_file(path)?,
        None => ServiceConfig::development()?,
    };
    cfg.validate()?;
    cfg.persistence.validate_go().map_err(anyhow::Error::msg)?;
    Ok(cfg)
}

/// Go `dynamicconfig.NewFileBasedClient` (path resolution + poll interval).
fn file_based_client(
    p: &svc_config::DynamicConfigClientConfig,
    root: &std::path::Path,
) -> anyhow::Result<Arc<dyn DynamicClient>> {
    let path = std::path::PathBuf::from(&p.filepath);
    let path = if path.is_absolute() {
        path
    } else {
        root.join(path)
    };
    let client = FileDynamicClient::from_file(&path)?;
    let interval = if p.poll_interval.is_empty() {
        Duration::from_secs(5)
    } else {
        let nanos = svc_config::parse_go_duration(&p.poll_interval).map_err(anyhow::Error::msg)?;
        Duration::from_nanos(nanos.max(5_000_000_000) as u64)
    };
    client.spawn_reloader(interval);
    Ok(client)
}

/// Builds the dynamic-config client selected by the config (Go `dynamicconfigfx`).
/// OpenFeature registers the process-wide provider (Go fx OnStart hook).
/// Go fx OnStop hook: `openfeatureclient.DeregisterProvider()`.
pub struct OpenFeatureGuard;

impl Drop for OpenFeatureGuard {
    fn drop(&mut self) {
        cadence_service_core::openfeature::client::deregister_provider();
    }
}

async fn dynamic_client_with_guard(
    cfg: &ServiceConfig,
    root: &std::path::Path,
) -> anyhow::Result<(Arc<dyn DynamicClient>, Option<OpenFeatureGuard>)> {
    if let DynamicConfigProvider::OpenFeature(feature) = cfg.dynamic_config_provider()? {
        use cadence_service_core::openfeature::{client::register_provider, provider, unleash};
        // Go's server binary blank-imports the unleash plugin, whose init registers the constructor.
        if provider::get(unleash::PROVIDER_NAME).is_none() {
            provider::register(unleash::PROVIDER_NAME, unleash::constructor())?;
        }
        eprintln!("initialising OpenFeature dynamic config client");
        // Go RegisterProvider failure aborts startup (fx OnStart error).
        register_provider(&feature.provider_name, feature.provider.as_ref())?;
        let cluster = cfg
            .cluster_metadata
            .as_ref()
            .map(|m| m.current_cluster_name.clone())
            .unwrap_or_default();
        let client: Arc<dyn DynamicClient> = Arc::new(
            crate::openfeature_dynamic::OpenFeatureDynamicClient::new(cluster),
        );
        return Ok((client, Some(OpenFeatureGuard)));
    }
    dynamic_client_inner(cfg, root).await.map(|c| (c, None))
}

async fn dynamic_client_inner(
    cfg: &ServiceConfig,
    root: &std::path::Path,
) -> anyhow::Result<Arc<dyn DynamicClient>> {
    match cfg.dynamic_config_provider()? {
        DynamicConfigProvider::FileBased(p) => file_based_client(p, root),
        DynamicConfigProvider::Nop => Ok(FileDynamicClient::empty()),
        DynamicConfigProvider::ConfigStore(store) => {
            eprintln!("initialising ConfigStore dynamic config client");
            let client_config = cadence_persistence::config_store::ClientConfig {
                poll_interval: Duration::from_nanos(store.poll_interval_nanos as u64),
                update_retry_attempts: store.update_retry_attempts,
                fetch_timeout: Duration::from_nanos(store.fetch_timeout_nanos as u64),
                update_timeout: Duration::from_nanos(store.update_timeout_nanos as u64),
            };
            let persistence = cfg.persistence.clone();
            let created = tokio::task::spawn_blocking(move || {
                let (fetch, _) =
                    cadence_matching::matching_task_store::open_config_store(&persistence, &store)
                        .map_err(|e| e.to_string())?;
                cadence_persistence::config_store::ConfigStoreClient::new(&client_config, fetch)
            })
            .await
            .map_err(|e| anyhow::anyhow!("joining config store startup: {e}"))?;
            match created {
                Ok(client) => {
                    let client = crate::wiring::resources::dynconfig::ConfigStoreDynamicClient::new(
                        Arc::new(client),
                    );
                    client.spawn_poller();
                    Ok(client as Arc<dyn DynamicClient>)
                }
                Err(e) => anyhow::bail!("initialising ConfigStore dynamic config client: {e}"),
            }
        }
        DynamicConfigProvider::OpenFeature(_) => {
            unreachable!("handled by dynamic_client_with_guard")
        }
    }
}

/// Per-address channel cache; entries for hosts that left the membership are evicted when the snapshot
/// generation changes.
#[derive(Default)]
struct ChannelCache {
    generation: Option<u64>,
    map: std::collections::HashMap<String, tonic::transport::Channel>,
}

impl ChannelCache {
    fn prune_for_generation(&mut self, generation: u64, live: &std::collections::HashSet<String>) {
        if self.generation == Some(generation) {
            return;
        }
        self.generation = Some(generation);
        self.map.retain(|addr, _| live.contains(addr));
    }
}

/// Resolves the Matching host owning a task list (Ringpop members labelled
/// `cadence-matching`, hashed with the shared ring) to a lazy gRPC channel.
fn matching_resolver(
    provider: Arc<MatchingRingpopProvider>,
    tls: Option<cadence_service_core::grpc_tls::ClientTls>,
) -> ChannelResolver {
    // Go's yarpc dispatcher keeps one pooled connection per peer; reuse one lazy channel per
    // address instead of opening a new TCP/HTTP2 connection for every AddDecisionTask/AddActivityTask.
    let channels: std::sync::Mutex<ChannelCache> = std::sync::Mutex::new(ChannelCache::default());
    Arc::new(move |task_list: &str| {
        let snapshot = provider.snapshot();
        let hosts: Vec<Host> = snapshot
            .members
            .iter()
            .filter_map(|m: &PeerMember| m.matching_host(MATCHING_RINGPOP_SERVICE))
            .collect();
        let live: std::collections::HashSet<String> =
            hosts.iter().map(|h| h.grpc_address.clone()).collect();
        let ring = Ring::new(hosts);
        let host = ring
            .lookup(task_list)
            .ok_or_else(|| "no matching hosts in the membership ring".to_string())?;
        if host.grpc_address.is_empty() {
            return Err(format!(
                "matching host {} has no gRPC address",
                host.address
            ));
        }
        // Go dials Matching with the matching service's rpc.tls client config.
        let mut cache = channels.lock().unwrap_or_else(|e| e.into_inner());
        cache.prune_for_generation(snapshot.generation, &live);
        if let Some(c) = cache.map.get(&host.grpc_address) {
            return Ok(c.clone());
        }
        let c = cadence_service_core::grpc_tls::endpoint_channel(&host.grpc_address, tls.as_ref())
            .map_err(|e| e.to_string())?;
        cache.map.insert(host.grpc_address.clone(), c.clone());
        Ok(c)
    })
}

fn rpc_for<'a>(cfg: &'a ServiceConfig, name: &str) -> Option<&'a RpcConfig> {
    cfg.services.get(name).map(|s| &s.rpc)
}

/// Entry point of the `cadence-history` binary.
pub async fn run(bin_name: &'static str) -> anyhow::Result<()> {
    // `version` / `check-config` behave exactly like the shared launcher.
    if !matches!(Cli::parse_as(bin_name).command, Command::Start { .. }) {
        return cadence_matching::launcher::run(bin_name, Some(&[ServiceName::History])).await;
    }
    run_start(Cli::parse_as(bin_name), None).await
}

pub struct ColocatedHistory {
    pub ready: tokio::sync::oneshot::Sender<()>,
    pub stop: tokio::sync::watch::Receiver<bool>,
}

pub async fn run_colocated(cli: Cli, signals: ColocatedHistory) -> anyhow::Result<()> {
    run_start(cli, Some(signals)).await
}

async fn colocated_stop(
    stop: &mut Option<tokio::sync::watch::Receiver<bool>>,
) -> anyhow::Result<()> {
    match stop {
        Some(stop) => {
            let _ = stop.wait_for(|stopped| *stopped).await;
            Ok(())
        }
        None => shutdown_signal().await,
    }
}

async fn run_start(cli: Cli, colocated: Option<ColocatedHistory>) -> anyhow::Result<()> {
    cadence_service_core::grpc_tls::install_tls_crypto_provider();
    let (ready, mut stop) = match colocated {
        Some(signals) => (Some(signals.ready), Some(signals.stop)),
        None => (None, None),
    };
    let Command::Start {
        services,
        history_grpc_port,
        tchannel_port: _,
        auto_setup,
        ..
    } = cli.command
    else {
        unreachable!("checked above")
    };
    if let Some(other) = services
        .iter()
        .find(|s| ServiceName::parse(s) != Some(ServiceName::History))
    {
        anyhow::bail!("cadence-history only runs the history service, got --services {other}");
    }
    if auto_setup {
        run_schema_helper()?;
    }
    let root = cli
        .root
        .clone()
        .map(std::path::PathBuf::from)
        .unwrap_or(std::env::current_dir()?);
    let cfg = load_config(cli.config, cli.env, cli.zone, cli.root)?;
    cadence_service_core::header_forwarding::set_static_rules(cfg.header_forwarding_rules.clone());
    let metadata = cfg
        .cluster_metadata
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("ClusterGroupMetadata cannot be empty"))?;
    let cluster: Metadata = metadata.metadata();

    let rpc = rpc_for(&cfg, "history").cloned().unwrap_or_default();
    // Go rpc.NewParams: History's own rpc.tls secures the gRPC listener.
    let grpc_tls = crate::service::GrpcTls {
        tls: match cadence_service_core::grpc_tls::server_tls_custom_incoming(&rpc.tls)? {
            Some(_) => None,
            None => cadence_service_core::grpc_tls::server_tls(&rpc.tls)?,
        },
        custom: cadence_service_core::grpc_tls::server_tls_custom_incoming(&rpc.tls)?,
    };
    let ip = bind_ip(&rpc)?;
    let tchannel_port = if rpc.port > 0 {
        rpc.port
    } else {
        DEFAULT_HISTORY_TCHANNEL_PORT
    };
    let grpc_port = history_grpc_port
        .or(Some(rpc.grpc_port).filter(|p| *p > 0))
        .unwrap_or(DEFAULT_HISTORY_GRPC_PORT);
    let max_message_size = if rpc.grpc_max_msg_size > 0 {
        rpc.grpc_max_msg_size
    } else {
        DEFAULT_MAX_MESSAGE_SIZE
    };

    // Reserve both endpoints before Ringpop publishes them.
    let thrift_listener = tokio::net::TcpListener::bind(SocketAddr::new(ip, tchannel_port)).await?;
    let grpc_listener = tokio::net::TcpListener::bind(SocketAddr::new(ip, grpc_port)).await?;
    let thrift_addr = thrift_listener.local_addr()?;
    let grpc_addr = grpc_listener.local_addr()?;
    println!("Cadence internal history gRPC listening on {grpc_addr}");
    println!("Cadence internal history Thrift/TChannel listening on {thrift_addr}");

    let provider = Arc::new(MatchingRingpopProvider::new(
        cfg.ringpop.clone(),
        HISTORY_RINGPOP_SERVICE,
        thrift_addr,
        grpc_addr.port(),
    )?);

    if ready.is_some() {
        // Start the History seed before the other roles. OpenFeature owns a
        // process-global provider, so these launchers cannot start it twice.
        anyhow::ensure!(
            cfg.ringpop.bootstrap_hosts.as_slice() == [provider.local_identity()],
            "co-located History requires its advertised TChannel address as the only bootstrap host"
        );
        anyhow::ensure!(
            !matches!(
                cfg.dynamic_config_provider()?,
                DynamicConfigProvider::OpenFeature(_)
            ),
            "co-located History cannot share the OpenFeature provider"
        );
    }
    let (client, _openfeature_guard) = dynamic_client_with_guard(&cfg, &root).await?;
    let collection = Collection::new(client.clone());
    let service_config = Arc::new(Config::new(
        &collection,
        i64::from(cfg.persistence.num_history_shards),
        max_message_size as i64,
        !cfg.persistence.advanced_visibility_store.is_empty(),
        &hostname(),
    ));

    let matching_client_tls = match rpc_for(&cfg, "matching") {
        Some(m) => cadence_service_core::grpc_tls::client_tls(&m.tls)?,
        None => None,
    };
    // Go's History client dials peer History hosts with the history rpc.tls client config.
    crate::client_tls::set_history_client_tls(match rpc_for(&cfg, "history") {
        Some(h) => cadence_service_core::grpc_tls::client_tls(&h.tls)?,
        None => None,
    });
    let env = HistoryEnv::build(HistoryEnvParams {
        config: service_config.clone(),
        persistence: cfg.persistence.clone(),
        cluster,
        who_am_i: provider.local_identity().to_owned(),
        hosts: Vec::new(),
        matching_resolver: matching_resolver(provider.clone(), matching_client_tls),
        dynamic_client: Some(client),
        archiver_provider: Arc::new(
            cadence_service_core::cloud_store::archiver_provider_from_yaml(cfg.archival.as_ref()),
        ),
        kafka: cfg.kafka.clone(),
    })
    .await?;

    if let Some(store) = env.isolation_group_store.as_ref() {
        // Go resource.Start performs a second fetch and starts a second ticker.
        let second = store.clone();
        if let Err(e) = tokio::task::spawn_blocking(move || second.update()).await? {
            anyhow::bail!("{e}");
        }
        store.start_polling();
        store.start_polling();
    }

    let history_client = RegistryHistoryClient::new();
    let replication = Arc::new(ReplicationFactoryImpl::new(history_client.clone()));
    let queue_provider = HistoryQueueExecProvider::new(history_client.clone());
    let registry = ShardRegistry::new(
        env.clone(),
        Arc::new(ExecQueueFactory::new(queue_provider.clone())),
        replication.clone(),
    );
    history_client.bind(&registry);
    queue_provider.bind(&registry);

    let service = Arc::new(Service::new(
        env.clone(),
        registry.clone(),
        Arc::new(RingpopMembership(provider.clone())),
    ));
    service.set_grpc_tls(grpc_tls);
    // The TChannel listener must accept Ringpop JOIN before the provider bootstraps.
    service
        .start(
            thrift_listener,
            grpc_listener,
            Some(provider.handler()),
            max_message_size,
        )
        .await?;

    let start_result = tokio::select! {
        r = provider.start() => r.map_err(|e| anyhow::anyhow!("starting History Ringpop membership: {e}")),
        s = colocated_stop(&mut stop) => { s?; Err(anyhow::anyhow!("shutdown requested during History Ringpop bootstrap")) }
    };
    if let Err(e) = start_result {
        service.stop().await;
        let _ = provider.stop().await;
        return Err(e);
    }
    let feed = match spawn_membership_feed(
        env.membership.clone(),
        provider.clone(),
        HISTORY_RINGPOP_SERVICE.to_string(),
    )
    .await
    {
        Ok(handle) => handle,
        Err(e) => {
            service.stop().await;
            let _ = provider.stop().await;
            anyhow::bail!("subscribing to History Ringpop membership: {e}");
        }
    };
    // Close shards whose ownership moved on every ring change (Go controller subscription).
    // Go `shardManagementPump`: periodic acquire ticker + ring-change events.
    let shutting_down = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (change_tx, change_rx) = tokio::sync::mpsc::unbounded_channel::<(usize, usize, usize)>();
    // Go `controller.Start`: one synchronous acquireShards before the pump starts.
    registry.acquire_shards(&shutting_down).await;
    let pump_task = tokio::spawn(
        registry
            .clone()
            .shard_management_pump(change_rx, shutting_down.clone()),
    );
    let ownership_task = {
        let provider = provider.clone();
        let env = env.clone();
        tokio::spawn(async move {
            let mut last = env.membership.members();
            loop {
                tokio::time::sleep(Duration::from_secs(1)).await;
                refresh_from_snapshot(&env.membership, &provider, HISTORY_RINGPOP_SERVICE);
                let now = env.membership.members();
                if now != last {
                    // Go `membership.ChangedEvent`: HostsAdded / HostsRemoved / HostsUpdated counts.
                    let added = now
                        .iter()
                        .filter(|h| !last.iter().any(|o| o.identity == h.identity))
                        .count();
                    let removed = last
                        .iter()
                        .filter(|o| !now.iter().any(|h| h.identity == o.identity))
                        .count();
                    let _ = change_tx.send((added, removed, 0));
                    last = now;
                }
            }
        })
    };

    let grpc_registration = ready
        .is_some()
        .then(|| service.grpc_registration().expect("History gRPC started"));
    let mut grpc_lifecycle = grpc_registration
        .as_ref()
        .map(|(_, lifecycle)| lifecycle.clone());
    let local = if let Some((handler, lifecycle)) = grpc_registration.filter(|_| {
        std::env::var_os("CADENCE_LOCAL_HISTORY").as_deref() == Some("1".as_ref())
            && !cfg.authorization.oauth_authorizer.enable
            && !rpc.tls.enabled
    }) {
        let advertised: SocketAddr = provider.local_identity().parse()?;
        let registry = registry.clone();
        Some(cadence_service_core::local_history::LocalHistory::register(
            advertised.to_string(),
            SocketAddr::new(advertised.ip(), grpc_addr.port()).to_string(),
            Arc::new(handler),
            max_message_size,
            move |workflow_id| {
                if lifecycle.has_changed().is_err() {
                    return false;
                }
                let shard = registry.shard_id_for_workflow(workflow_id);
                let membership = &registry.env().membership;
                membership
                    .lookup(&crate::lookup::shard_key(shard as i32))
                    .is_some_and(|host| host.identity() == membership.who_am_i())
            },
        )?)
    } else {
        None
    };
    let mut report_signal = if local.is_some() {
        Some(tokio::signal::unix::signal(
            tokio::signal::unix::SignalKind::user_defined1(),
        )?)
    } else {
        None
    };
    // The benchmark asks for a snapshot after its measurement window.
    let report_calls = async {
        if let (Some(local), Some(signal)) = (&local, &mut report_signal) {
            while signal.recv().await.is_some() {
                local.report();
            }
        }
        std::future::pending::<()>().await
    };
    if let Some(ready) = ready {
        let _ = ready.send(());
    }
    let grpc_stopped = async {
        match &mut grpc_lifecycle {
            Some(lifecycle) => {
                let _ = lifecycle.changed().await;
            }
            None => std::future::pending::<()>().await,
        }
    };
    let unexpected_exit = tokio::select! {
        r = colocated_stop(&mut stop) => { r?; false },
        _ = service.wait_stopped() => true,
        _ = grpc_stopped => true,
        _ = report_calls => unreachable!("the counter reporter never completes"),
    };
    drop(local);
    tracing::info!("History shutdown: stopping service");
    service.stop().await;
    tracing::info!("History shutdown: stopping task processor");
    queue_provider.stop().await;
    tracing::info!("History shutdown: stopping membership");
    shutting_down.store(true, std::sync::atomic::Ordering::SeqCst);
    // Go `controller.Stop`: stop the pump, wait (shutdownWG, 1 min) for it and its in-flight acquire
    // workers, then shut every shard down. Aborting the ownership task drops the change channel
    // sender, which makes the pump exit; `acquire_shards` joins its workers before the pump returns.
    ownership_task.abort();
    if tokio::time::timeout(Duration::from_secs(60), pump_task)
        .await
        .is_err()
    {
        tracing::warn!("History shutdown: shard controller pump did not stop within 1m");
    }
    registry.close_all();
    feed.abort();
    replication.stop_fetchers();
    provider
        .stop()
        .await
        .map_err(|e| anyhow::anyhow!("stopping History Ringpop membership: {e}"))?;
    tracing::info!("History shutdown complete");
    anyhow::ensure!(
        !unexpected_exit || stop.is_none(),
        "co-located History listener stopped"
    );
    Ok(())
}

#[cfg(test)]
mod dynamic_client_startup_tests {
    use super::*;

    #[tokio::test]
    async fn missing_configured_file_fails_client_startup() {
        let cfg = ServiceConfig::from_yaml(
            "dynamicconfig: {client: filebased, filebased: {filepath: /nonexistent/dir/dynamicconfig.yaml}}",
        )
        .unwrap();
        assert!(dynamic_client_with_guard(&cfg, std::path::Path::new("/"))
            .await
            .is_err());
    }
}

#[cfg(test)]
mod channel_cache_tests {
    use super::ChannelCache;
    use std::collections::HashSet;

    fn ch(addr: &str) -> tonic::transport::Channel {
        cadence_service_core::grpc_tls::endpoint_channel(addr, None).expect("lazy channel")
    }

    #[tokio::test]
    async fn departed_host_channel_is_evicted_on_membership_change() {
        let mut c = ChannelCache::default();
        let both: HashSet<String> = ["127.0.0.1:1".to_string(), "127.0.0.1:2".to_string()].into();
        c.prune_for_generation(1, &both);
        c.map.insert("127.0.0.1:1".into(), ch("127.0.0.1:1"));
        c.map.insert("127.0.0.1:2".into(), ch("127.0.0.1:2"));
        let only_a: HashSet<String> = ["127.0.0.1:1".to_string()].into();
        // Same generation: nothing pruned.
        c.prune_for_generation(1, &only_a);
        assert_eq!(c.map.len(), 2);
        c.prune_for_generation(2, &only_a);
        assert!(c.map.contains_key("127.0.0.1:1"));
        assert!(!c.map.contains_key("127.0.0.1:2"));
    }
}
