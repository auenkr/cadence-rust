//! Async-workflow consumer manager (Go `service/worker/asyncworkflow`) and
//! the queue consumer it runs (Go `common/asyncworkflow/queue`).

pub mod consumer;
pub mod consumer_manager;
pub mod queue;

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use cadence_persistence::matching_domain_metadata::DomainMetadataPersistence;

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
    active: BTreeSet<String>,
    consumers: HashMap<String, DefaultConsumer>,
}

/// Go domain cache `GetAllDomain`: async config of every domain row.
fn all_domain_configs(
    store: &dyn DomainMetadataPersistence,
) -> Result<
    Vec<(
        String,
        Option<cadence_api::types::AsyncWorkflowConfiguration>,
    )>,
    String,
> {
    let mut out = Vec::new();
    let mut token: Option<Vec<u8>> = None;
    loop {
        let page = store
            .list_domains(1000, token.as_deref())
            .map_err(|e| format!("{e:?}"))?;
        out.extend(
            page.domains
                .into_iter()
                .map(|d| (d.info.name, d.decoded_async_workflow_config)),
        );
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
    pub fn start(
        mut self,
        stop: tokio::sync::watch::Receiver<bool>,
    ) -> tokio::task::JoinHandle<()> {
        eprintln!("Starting ConsumerManager");
        tokio::spawn(async move {
            let mut stop = stop;
            let mut ticker = tokio::time::interval_at(
                tokio::time::Instant::now() + DEFAULT_REFRESH_INTERVAL,
                DEFAULT_REFRESH_INTERVAL,
            );
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            eprintln!(
                "ConsumerManager background loop started refresh-interval={DEFAULT_REFRESH_INTERVAL:?}"
            );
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
                }
            }
            eprintln!("Stopping ConsumerManager");
            self.stop_consumers().await;
            eprintln!("Stopped ConsumerManager");
        })
    }

    /// Go `refreshConsumers`.
    async fn refresh_consumers(&mut self, stop: &tokio::sync::watch::Receiver<bool>) {
        let domains = match all_domain_configs(&*self.domains) {
            Ok(d) => d,
            Err(e) => {
                eprintln!("Refreshing consumers: domain list failed: {e}");
                // Go reads its last successful cache snapshot on refresh failures.
                return;
            }
        };
        eprintln!(
            "Refreshing consumers domain-count={} consumer-count={}",
            domains.len(),
            self.active.len()
        );
        let mut queues: HashMap<usize, Queue> = HashMap::new();
        let mut entries = Vec::with_capacity(domains.len());
        for (name, cfg) in domains {
            if *stop.borrow() {
                return;
            }
            let cfg = match cfg {
                Some(c) if c != cadence_api::types::AsyncWorkflowConfiguration::default() => c,
                _ => {
                    entries.push(None);
                    continue;
                }
            };
            match self.provider.queue_for(&cfg) {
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
