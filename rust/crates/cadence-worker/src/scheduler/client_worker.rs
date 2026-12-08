//! Go `scheduler/client_worker.go` (`WorkerManager`): one SDK worker per
//! enabled, owned domain on task list `cadence-scheduler`.
//!
//! Ownership is Go `LookupN(service.Worker, domain, redundancy)` on the
//! worker Ringpop ring (`crate::membership`); with no ring this host owns
//! every domain. The domain list is Go `DomainCache.GetAllDomain`: a
//! persistence `ListDomains` snapshot that is kept on read failure.
//! `spawn_worker` cannot fail, so `scheduler_worker_start_errors_count_per_domain`
//! is never emitted (Go only emits it when `worker.Start` fails).

use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;
use std::time::{Duration, Instant};

use std::sync::Arc;

use cadence_persistence::matching_domain_metadata::DomainMetadataPersistence;
use cadence_service_core::matching_metrics::HistogramSpec;

use super::activity::{self, SchedulerContext};
use super::workflow::{scheduler_workflow, CounterFn, ProcessFireFn, RECOUNT_BACKFILL_ACTIVITY};
use super::{TASK_LIST, WATCH_WORKFLOW_ACTIVITY, WORKFLOW_TYPE};
use crate::dynconfig::WorkerDynamicConfig;
use crate::membership::WorkerMembership;
use crate::metrics::{self, Sink};
use crate::sdk::features::LocalFailure;

const DEFAULT_REFRESH_INTERVAL: Duration = Duration::from_secs(60);
const SCOPE: &str = "SchedulerWorker";

const ACTIVE_GAUGE: &str = "scheduler_worker_active_gauge";
const STARTED_COUNT: &str = "scheduler_worker_started_count";
const STOPPED_COUNT: &str = "scheduler_worker_stopped_count";
const REFRESH_LATENCY: &str = "scheduler_worker_refresh_latency_ns";
const DOMAIN_COVERAGE: &str = "scheduler_worker_domain_coverage_count";

const LOOKUP_FAILURES: &str = "scheduler_worker_lookup_failures_count";

/// Go `workerRedundancyFactor`.
const WORKER_REDUNDANCY_FACTOR: i64 = 2;

// Go persistence DomainStatusDeprecated / DomainStatusDeleted.
const DOMAIN_STATUS_DEPRECATED: i32 = 1;
const DOMAIN_STATUS_DELETED: i32 = 2;

struct WorkerHandle {
    stop: tokio::sync::watch::Sender<bool>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl WorkerHandle {
    async fn stop(self) {
        self.stop.send_replace(true);
        for task in self.tasks {
            if let Err(e) = task.await {
                eprintln!("scheduler poller task failed: {e}");
            }
        }
    }
}

/// Go `defaultCreateWorker`.
fn create_worker(sc: &SchedulerContext, domain: &str, identity: &str) -> WorkerHandle {
    let mut workflows = crate::sdk::registry::Registry::default();
    let wsc = sc.clone();
    let worker_domain = domain.to_owned();
    workflows.register_workflow(WORKFLOW_TYPE, move |ctx, input| {
        let sink = wsc.metrics.clone();
        let d = worker_domain.clone();
        let counter: CounterFn = Rc::new(move |name, delta, extra| {
            let mut tags: Vec<(&str, &str)> = vec![("domain", d.as_str())];
            tags.extend(extra.iter().map(|(k, v)| (*k, v.as_str())));
            metrics::add_counter_untagged_op(sink.as_ref(), name, delta, &tags);
        });
        let fsc = wsc.clone();
        let fire: ProcessFireFn = Rc::new(move |req| {
            let handle = tokio::runtime::Handle::current();
            tokio::task::block_in_place(|| {
                handle.block_on(activity::process_schedule_fire_activity(&fsc, req))
            })
            .map_err(|reason| LocalFailure {
                reason,
                details: Vec::new(),
            })
        });
        scheduler_workflow(ctx, input, counter, fire)
    });
    let mut acts = crate::sdk::activity::ActivityRegistry::default();
    let asc = sc.clone();
    acts.register(WATCH_WORKFLOW_ACTIVITY, move |ctx, input| {
        activity::watch_workflow_activity(asc.clone(), ctx, input)
    });
    acts.register(
        RECOUNT_BACKFILL_ACTIVITY,
        activity::recount_backfill_activity,
    );
    let (stop, rx) = tokio::sync::watch::channel(false);
    let tasks = crate::service::spawn_worker(
        sc.frontend.clone(),
        domain,
        TASK_LIST,
        workflows,
        acts,
        identity,
        &rx,
    );
    WorkerHandle { stop, tasks }
}

/// Go domain cache `GetAllDomain` source: every persisted domain row.
fn list_domains(store: &dyn DomainMetadataPersistence) -> Result<Vec<(String, i32)>, String> {
    let mut out = Vec::new();
    let mut token: Option<Vec<u8>> = None;
    loop {
        let page = store.list_domains(1000, token.as_deref())?;
        out.extend(
            page.domains
                .into_iter()
                .map(|d| (d.info.name, d.status_raw)),
        );
        match page.next_page_token {
            Some(t) if !t.is_empty() => token = Some(t),
            _ => return Ok(out),
        }
    }
}

struct Manager {
    sc: SchedulerContext,
    identity: String,
    dynamic: WorkerDynamicConfig,
    active: BTreeMap<String, WorkerHandle>,
    domains_store: Option<Arc<dyn DomainMetadataPersistence>>,
    domain_cache: Vec<(String, i32)>,
    membership: Option<Arc<WorkerMembership>>,
}

impl Manager {
    async fn refresh_domain_cache(&mut self) {
        let Some(store) = self.domains_store.clone() else {
            return;
        };
        match tokio::task::spawn_blocking(move || list_domains(store.as_ref())).await {
            Ok(Ok(d)) => self.domain_cache = d,
            Ok(Err(e)) => eprintln!("scheduler worker manager: domain cache refresh failed: {e}"),
            Err(e) => eprintln!("scheduler worker manager: domain cache refresh failed: {e}"),
        }
    }

    /// Go `refreshWorkers`.
    async fn refresh(&mut self) {
        let start = Instant::now();
        let sink = self.sc.metrics.clone();
        self.refresh_domain_cache().await;
        let mut owned = BTreeSet::new();
        let mut lookup_failed = BTreeSet::new();
        for (name, status) in self.domain_cache.clone() {
            if status == DOMAIN_STATUS_DEPRECATED || status == DOMAIN_STATUS_DELETED {
                continue;
            }
            let mut redundancy = self.dynamic.int_domain(
                "worker.schedulerWorkerRedundancyFactor",
                &name,
                WORKER_REDUNDANCY_FACTOR,
            );
            if redundancy < 1 {
                redundancy = WORKER_REDUNDANCY_FACTOR;
            }
            if let Some(m) = &self.membership {
                match m.lookup_n(&name, redundancy as usize) {
                    Err(e) => {
                        eprintln!("failed to look up domain owners, skipping domain={name}: {e}");
                        metrics::inc_counter(sink.as_ref(), SCOPE, LOOKUP_FAILURES, &[]);
                        lookup_failed.insert(name.clone());
                        continue;
                    }
                    Ok(owners) => {
                        if !owners.iter().any(|h| h.identity() == m.local_identity()) {
                            continue;
                        }
                    }
                }
            }
            if !self
                .dynamic
                .bool_domain("worker.enableScheduler", &name, false)
            {
                continue;
            }
            owned.insert(name.clone());
            if self.active.contains_key(&name) {
                continue;
            }
            let w = create_worker(&self.sc, &name, &self.identity);
            self.active.insert(name.clone(), w);
            metrics::inc_counter(sink.as_ref(), SCOPE, STARTED_COUNT, &[]);
            eprintln!("started scheduler worker for domain {name}");
        }
        let names: Vec<String> = self.active.keys().cloned().collect();
        for name in names {
            if owned.contains(&name) {
                metrics::inc_counter(
                    sink.as_ref(),
                    SCOPE,
                    DOMAIN_COVERAGE,
                    &[("domain", name.as_str())],
                );
                continue;
            }
            // Go keeps workers whose lookup failed (transient ring issues).
            if lookup_failed.contains(&name) {
                continue;
            }
            eprintln!("stopping scheduler worker for domain no longer owned {name}");
            if let Some(w) = self.active.remove(&name) {
                w.stop().await;
            }
            metrics::inc_counter(sink.as_ref(), SCOPE, STOPPED_COUNT, &[]);
        }
        self.emit_tail(start);
    }

    fn emit_tail(&self, start: Instant) {
        let sink = self.sc.metrics.as_ref();
        metrics::record_histogram_tagged(
            sink,
            SCOPE,
            REFRESH_LATENCY,
            start.elapsed(),
            HistogramSpec::GoDefault1ms100s,
            &[],
        );
        metrics::update_gauge(sink, SCOPE, ACTIVE_GAUGE, self.active.len() as f64);
    }

    async fn stop_all(&mut self) {
        for (name, w) in std::mem::take(&mut self.active) {
            w.stop().await;
            eprintln!("stopped scheduler worker for domain {name}");
        }
    }
}

/// Go `NewWorkerManager(...).Start()`; stops (Go `Stop`) when `stop` fires.
pub fn start(
    domains_store: Option<Arc<dyn DomainMetadataPersistence>>,
    membership: Option<Arc<WorkerMembership>>,
    client: crate::client::CadenceClient,
    identity: &str,
    dynamic: &WorkerDynamicConfig,
    metrics: Sink,
    stop: &tokio::sync::watch::Receiver<bool>,
) -> Vec<tokio::task::JoinHandle<()>> {
    let mut m = Manager {
        sc: SchedulerContext {
            frontend: client,
            metrics,
        },
        identity: identity.to_owned(),
        dynamic: dynamic.clone(),
        active: BTreeMap::new(),
        domains_store,
        domain_cache: Vec::new(),
        membership,
    };
    let mut stop = stop.clone();
    vec![tokio::spawn(async move {
        eprintln!("scheduler worker manager starting");
        let interval = |d: &WorkerDynamicConfig| {
            d.duration("worker.schedulerRefreshInterval", DEFAULT_REFRESH_INTERVAL)
        };
        // Go Subscribe(service.Worker, ...); failure falls back to ticks only.
        let mut changes = match &m.membership {
            Some(ms) => ms.subscribe().await,
            None => None,
        };
        m.refresh().await;
        loop {
            let wait = interval(&m.dynamic);
            let change = async {
                match changes.as_mut() {
                    Some(rx) => !matches!(
                        rx.recv().await,
                        Err(tokio::sync::broadcast::error::RecvError::Closed)
                    ),
                    None => std::future::pending().await,
                }
            };
            let mut changed = None;
            tokio::select! {
                _ = tokio::time::sleep(wait) => m.refresh().await,
                open = change => changed = Some(open),
                r = stop.changed() => {
                    if r.is_err() || *stop.borrow() { break; }
                }
            }
            if let Some(open) = changed {
                if open {
                    // Go drainMembershipCh.
                    if let Some(rx) = changes.as_mut() {
                        while rx.try_recv().is_ok() {}
                    }
                } else {
                    changes = None;
                }
                m.refresh().await;
            }
        }
        m.stop_all().await;
        eprintln!("scheduler worker manager stopped");
    })]
}
