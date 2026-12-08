//! Async-workflow consumer manager (Go `service/worker/asyncworkflow`) and
//! the queue consumer it runs (Go `common/asyncworkflow/queue`).

pub mod consumer;
pub mod consumer_manager;
pub mod queue;

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Duration;

use cadence_api::types::AsyncWorkflowConfiguration;
use cadence_persistence::matching_domain_metadata::DomainMetadataPersistence;
use tokio::sync::watch;

use crate::client::CadenceClient;
use crate::dynconfig::WorkerDynamicConfig;
use crate::metrics::{self, Sink};
use consumer::DefaultConsumer;
use consumer_manager::{DomainQueue, DEFAULT_REFRESH_INTERVAL};
use queue::{Provider, Queue};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum State {
    Disabled,
    Running,
    Stopping,
    Stopped,
}

/// Go `ConsumerManager`.
pub struct ConsumerManager {
    provider: Arc<Provider>,
    domains: Arc<dyn DomainMetadataPersistence>,
    frontend: CadenceClient,
    metrics: Sink,
    dynamic: WorkerDynamicConfig,
    enabled_default: bool,
    domain_configs: DomainConfigs,
    active: BTreeSet<String>,
    consumers: HashMap<String, DefaultConsumer>,
}

const DOMAIN_CACHE_REFRESH_INTERVAL: Duration = Duration::from_secs(10);
const DOMAIN_CACHE_PAGE_SIZE: i32 = 200;

type DomainConfigs = HashMap<String, (String, Option<AsyncWorkflowConfiguration>)>;

/// The async manager needs only the name and queue configuration from the Go
/// domain cache. Fetch the metadata fence before taking the paginated snapshot.
fn read_domain_configs(
    store: &dyn DomainMetadataPersistence,
    stop: &watch::Receiver<bool>,
) -> Result<DomainConfigs, String> {
    let version = store.metadata_version()?;
    let mut out = HashMap::new();
    let mut token: Option<Vec<u8>> = None;
    loop {
        if *stop.borrow() {
            return Err("domain cache refresh canceled".to_owned());
        }
        let page = store.list_domains(DOMAIN_CACHE_PAGE_SIZE, token.as_deref())?;
        for domain in page.domains {
            if let Some(error) = domain.config_decode_error {
                return Err(error);
            }
            if domain.notification_version < version {
                out.insert(
                    domain.info.uuid,
                    (domain.info.name, domain.decoded_async_workflow_config),
                );
            }
        }
        match page.next_page_token {
            Some(t) if !t.is_empty() => token = Some(t),
            _ => return Ok(out),
        }
    }
}

impl ConsumerManager {
    pub fn new(
        provider: Arc<Provider>,
        domains: Arc<dyn DomainMetadataPersistence>,
        frontend: CadenceClient,
        metrics: Sink,
        dynamic: WorkerDynamicConfig,
        enabled_default: bool,
    ) -> Self {
        Self {
            provider,
            domains,
            frontend,
            metrics,
            dynamic,
            enabled_default,
            domain_configs: HashMap::new(),
            active: BTreeSet::new(),
            consumers: HashMap::new(),
        }
    }

    fn enabled(&self) -> bool {
        self.dynamic.bool(
            "worker.enableAsyncWorkflowConsumption",
            self.enabled_default,
        )
    }

    /// Go `Start` + `run` + `Stop`: initial refresh when enabled, then every
    /// refresh interval refresh (enabled) or stop all consumers (disabled).
    pub fn start(mut self, stop: watch::Receiver<bool>) -> tokio::task::JoinHandle<()> {
        eprintln!("Starting ConsumerManager");
        tokio::spawn(async move {
            let mut stop = stop;
            let mut ticker = tokio::time::interval_at(
                tokio::time::Instant::now() + DEFAULT_REFRESH_INTERVAL,
                DEFAULT_REFRESH_INTERVAL,
            );
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut cache_ticker = tokio::time::interval_at(
                tokio::time::Instant::now() + DOMAIN_CACHE_REFRESH_INTERVAL,
                DOMAIN_CACHE_REFRESH_INTERVAL,
            );
            cache_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            eprintln!(
                "ConsumerManager background loop started refresh-interval={DEFAULT_REFRESH_INTERVAL:?}"
            );
            self.refresh_domain_configs(&mut stop).await;
            let mut enabled = self.enabled();
            if enabled && !*stop.borrow() {
                self.refresh_consumers(&stop).await;
            } else {
                eprintln!("ConsumerManager is disabled at the moment so skipping initial refresh");
            }
            loop {
                tokio::select! {
                    biased;
                    _ = async {
                        let _ = stop.wait_for(|stopping| *stopping).await;
                    } => {
                        eprintln!("ConsumerManager background loop stopped because context is done");
                        break;
                    }
                    _ = ticker.tick() => {
                        let previously = enabled;
                        enabled = self.enabled();
                        if enabled != previously {
                            eprintln!("ConsumerManager enabled state changed enabled={enabled}");
                        }
                        if enabled {
                            self.refresh_consumers(&stop).await;
                        } else {
                            self.stop_consumers().await;
                        }
                    }
                    _ = cache_ticker.tick() => self.refresh_domain_configs(&mut stop).await,
                }
            }
            eprintln!("Stopping ConsumerManager");
            self.stop_consumers().await;
            eprintln!("Stopped ConsumerManager");
        })
    }

    async fn refresh_domain_configs(&mut self, stop: &mut watch::Receiver<bool>) {
        let store = self.domains.clone();
        let read_stop = stop.clone();
        tokio::select! {
            biased;
            _ = stop.wait_for(|stopping| *stopping) => {},
            result = tokio::task::spawn_blocking(move || read_domain_configs(store.as_ref(), &read_stop)) => {
                match result {
                    Ok(Ok(configs)) => self.domain_configs.extend(configs),
                    Ok(Err(error)) => eprintln!("Error refreshing async workflow domain cache: {error}"),
                    Err(error) => eprintln!("Error joining async workflow domain cache refresh: {error}"),
                }
            }
        }
    }

    /// Go `refreshConsumers`.
    async fn refresh_consumers(&mut self, stop: &watch::Receiver<bool>) {
        let domains = &self.domain_configs;
        eprintln!(
            "Refreshing consumers domain-count={} consumer-count={}",
            domains.len(),
            self.active.len()
        );
        let mut queues: HashMap<usize, Queue> = HashMap::new();
        let mut entries = Vec::with_capacity(domains.len());
        for (name, cfg) in domains.values() {
            if *stop.borrow() {
                return;
            }
            let cfg = match cfg {
                Some(c) if *c != AsyncWorkflowConfiguration::default() => c,
                _ => {
                    entries.push(None);
                    continue;
                }
            };
            match self.provider.queue_for(cfg) {
                Ok(q) => {
                    let id = q.id();
                    queues.insert(entries.len(), q);
                    entries.push(Some(DomainQueue {
                        queue_id: id,
                        enabled: cfg.enabled,
                    }));
                }
                Err(e) => {
                    eprintln!("Failed to get queue wf-domain-name={name}: {e}");
                    entries.push(None);
                }
            }
        }
        let mut started: HashMap<String, DefaultConsumer> = HashMap::new();
        let mut to_stop = Vec::new();
        let count = consumer_manager::refresh_consumers(
            &entries,
            &mut self.active,
            |index, id| -> Result<(), ()> {
                eprintln!("Starting consumer async-wf-queue-id={id}");
                let q = &queues[&index];
                let inner = q.create_consumer().map_err(|e| {
                    eprintln!("Failed to create consumer async-wf-queue-id={id}: {e}");
                })?;
                if let Some(inner) = inner {
                    let c = DefaultConsumer::new(
                        id.to_owned(),
                        inner,
                        self.frontend.clone(),
                        self.metrics.clone(),
                    );
                    c.start().map_err(|e| {
                        eprintln!("Failed to start consumer async-wf-queue-id={id}: {e}");
                    })?;
                    started.insert(id.to_owned(), c);
                }
                eprintln!("Created and started consumer async-wf-queue-id={id}");
                Ok(())
            },
            |id| to_stop.push(id.to_owned()),
        );
        self.consumers.extend(started);
        for id in to_stop {
            eprintln!("Stopping consumer because it's not needed async-wf-queue-id={id}");
            if let Some(c) = self.consumers.remove(&id) {
                c.stop().await;
            }
            eprintln!("Stopped consumer async-wf-queue-id={id}");
        }
        eprintln!("Refreshed consumers consumer-count={count}");
        metrics::update_gauge(
            &*self.metrics,
            consumer::SCOPE,
            consumer::CONSUMER_COUNT,
            count as f64,
        );
    }

    /// Go `stopConsumers`.
    async fn stop_consumers(&mut self) {
        if self.active.is_empty() {
            return;
        }
        eprintln!(
            "Stopping all active consumers consumer-count={}",
            self.active.len()
        );
        let mut ids = Vec::new();
        consumer_manager::stop_all(&mut self.active, |id| ids.push(id.to_owned()));
        for id in ids {
            if let Some(c) = self.consumers.remove(&id) {
                c.stop().await;
            }
            eprintln!("Stopped consumer async-wf-queue-id={id}");
        }
        metrics::update_gauge(
            &*self.metrics,
            consumer::SCOPE,
            consumer::CONSUMER_COUNT,
            0.0,
        );
        eprintln!("Stopped all active consumers consumer-count=0");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cadence_persistence::matching_domain_metadata::{
        MatchingDomainMetadata, MatchingDomainPage,
    };

    #[derive(Debug)]
    struct Domains;

    impl DomainMetadataPersistence for Domains {
        fn metadata_version(&self) -> Result<i64, String> {
            Ok(4)
        }

        fn list_domains(
            &self,
            size: i32,
            token: Option<&[u8]>,
        ) -> Result<MatchingDomainPage, String> {
            assert_eq!(size, 200);
            let (name, version, next_page_token) = match token {
                None => ("pending", 4, Some(vec![1])),
                Some([1]) => ("committed", 3, None),
                _ => panic!("unexpected cursor {token:?}"),
            };
            Ok(MatchingDomainPage {
                domains: vec![MatchingDomainMetadata {
                    info: cadence_api::types::DomainInfo {
                        name: name.to_owned(),
                        uuid: format!("{name}-id"),
                        ..Default::default()
                    },
                    configuration: Default::default(),
                    replication: Default::default(),
                    is_global_domain: false,
                    archival_bucket: String::new(),
                    status_raw: 0,
                    archival_status_raw: 0,
                    history_archival_status_raw: 0,
                    visibility_archival_status_raw: 0,
                    config_version: 0,
                    notification_version: version,
                    failover_notification_version: 0,
                    failover_version: 0,
                    previous_failover_version: 0,
                    failover_end_time_nanos: None,
                    last_updated_time_nanos: 0,
                    bad_binaries: None,
                    isolation_groups: None,
                    async_workflow_config: None,
                    active_clusters_config: None,
                    decoded_bad_binaries: None,
                    decoded_isolation_groups: None,
                    decoded_async_workflow_config: Some(AsyncWorkflowConfiguration {
                        enabled: true,
                        ..Default::default()
                    }),
                    config_decode_error: None,
                }],
                next_page_token,
            })
        }

        fn create_domain(&self, _: &MatchingDomainMetadata, _: i64) -> Result<(), String> {
            unreachable!()
        }

        fn update_domain(&self, _: &MatchingDomainMetadata, _: i64) -> Result<(), String> {
            unreachable!()
        }

        fn delete_domain(&self, _: &str) -> Result<(), String> {
            unreachable!()
        }
    }

    #[test]
    fn queue_config_refresh_applies_the_go_metadata_fence_across_pages() {
        let (stop, receiver) = watch::channel(false);
        let mut snapshot = read_domain_configs(&Domains, &receiver).unwrap();
        assert_eq!(snapshot.len(), 1);
        let (name, config) = snapshot.remove("committed-id").unwrap();
        assert_eq!(name, "committed");
        assert!(config.unwrap().enabled);
        stop.send_replace(true);
        assert!(read_domain_configs(&Domains, &receiver).is_err());
    }
}
