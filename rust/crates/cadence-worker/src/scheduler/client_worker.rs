//! Go `scheduler/client_worker.go` (`WorkerManager`): one SDK worker per
//! enabled domain on task list `cadence-scheduler`.
//!
//! Gap (memory/worker-archiver-20261204.md): the Rust worker has no
//! membership `LookupN`, so this host owns every domain (lookup never fails)
//! and the redundancy factor is unused; `worker.enableScheduler` is read
//! without the Go domain filter. `spawn_worker` cannot fail, so the Go
//! `scheduler_worker_start_errors_count_per_domain` and lookup-failure
//! counters are never emitted.

use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;
use std::time::{Duration, Instant};

use cadence_proto::api as pb;
use cadence_service_core::matching_metrics::HistogramSpec;

use super::activity::{self, SchedulerContext};
use super::workflow::{scheduler_workflow, CounterFn, ProcessFireFn};
use super::{TASK_LIST, WATCH_WORKFLOW_ACTIVITY, WORKFLOW_TYPE};
use crate::dynconfig::WorkerDynamicConfig;
use crate::metrics::{self, Sink};
use crate::sdk::features::LocalFailure;

const DEFAULT_REFRESH_INTERVAL: Duration = Duration::from_secs(60);
const SCOPE: &str = "SchedulerWorker";

const ACTIVE_GAUGE: &str = "scheduler_worker_active_gauge";
const STARTED_COUNT: &str = "scheduler_worker_started_count";
const STOPPED_COUNT: &str = "scheduler_worker_stopped_count";
const REFRESH_LATENCY: &str = "scheduler_worker_refresh_latency_ns";
const DOMAIN_COVERAGE: &str = "scheduler_worker_domain_coverage_count";

const DOMAIN_STATUS_DEPRECATED: i32 = 2;
const DOMAIN_STATUS_DELETED: i32 = 3;

struct WorkerHandle {
    stop: tokio::sync::watch::Sender<bool>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl WorkerHandle {
    fn stop(self) {
        let _ = self.stop.send(true);
        drop(self.tasks);
    }
}

/// Go `defaultCreateWorker`.
fn create_worker(
    sc: &SchedulerContext,
    domain: &str,
    identity: &str,
) -> WorkerHandle {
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
            tokio::task::block_in_place(|| handle.block_on(activity::process_schedule_fire_activity(&fsc, req)))
                .map_err(|reason| LocalFailure { reason, details: Vec::new() })
        });
        scheduler_workflow(ctx, input, counter, fire)
    });
    let mut acts = crate::sdk::activity::ActivityRegistry::default();
    let asc = sc.clone();
    acts.register(WATCH_WORKFLOW_ACTIVITY, move |ctx, input| activity::watch_workflow_activity(asc.clone(), ctx, input));
    let (stop, rx) = tokio::sync::watch::channel(false);
    let tasks = crate::service::spawn_worker(sc.frontend.clone(), domain, TASK_LIST, workflows, acts, identity, &rx);
    WorkerHandle { stop, tasks }
}

async fn list_domains(client: &crate::client::CadenceClient) -> Result<Vec<pb::Domain>, String> {
    let mut out = Vec::new();
    let mut token = Vec::new();
    loop {
        let resp = client
            .domain_api()
            .list_domains(tonic::Request::new(pb::ListDomainsRequest { page_size: 1000, next_page_token: token }))
            .await
            .map_err(|e| e.to_string())?
            .into_inner();
        out.extend(resp.domains);
        if resp.next_page_token.is_empty() {
            return Ok(out);
        }
        token = resp.next_page_token;
    }
}

struct Manager {
    sc: SchedulerContext,
    identity: String,
    dynamic: WorkerDynamicConfig,
    active: BTreeMap<String, WorkerHandle>,
}

impl Manager {
    /// Go `refreshWorkers`.
    async fn refresh(&mut self) {
        let start = Instant::now();
        let sink = self.sc.metrics.clone();
        // Go reads the domain cache; an unavailable list keeps current workers.
        let domains = match list_domains(&self.sc.frontend).await {
            Ok(d) => d,
            Err(e) => {
                eprintln!("scheduler worker manager: list domains failed: {e}");
                self.emit_tail(start);
                return;
            }
        };
        let mut owned = BTreeSet::new();
        for d in domains {
            if d.status == DOMAIN_STATUS_DEPRECATED || d.status == DOMAIN_STATUS_DELETED {
                continue;
            }
            // Owners = LookupN(...): this host owns all domains (see module doc).
            if !self.dynamic.bool("worker.enableScheduler", false) {
                continue;
            }
            owned.insert(d.name.clone());
            if self.active.contains_key(&d.name) {
                continue;
            }
            let w = create_worker(&self.sc, &d.name, &self.identity);
            self.active.insert(d.name.clone(), w);
            metrics::inc_counter(sink.as_ref(), SCOPE, STARTED_COUNT, &[]);
            eprintln!("started scheduler worker for domain {}", d.name);
        }
        let names: Vec<String> = self.active.keys().cloned().collect();
        for name in names {
            if owned.contains(&name) {
                metrics::inc_counter(sink.as_ref(), SCOPE, DOMAIN_COVERAGE, &[("domain", name.as_str())]);
                continue;
            }
            eprintln!("stopping scheduler worker for domain no longer owned {name}");
            if let Some(w) = self.active.remove(&name) {
                w.stop();
            }
            metrics::inc_counter(sink.as_ref(), SCOPE, STOPPED_COUNT, &[]);
        }
        self.emit_tail(start);
    }

    fn emit_tail(&self, start: Instant) {
        let sink = self.sc.metrics.as_ref();
        metrics::record_histogram_tagged(sink, SCOPE, REFRESH_LATENCY, start.elapsed(), HistogramSpec::GoDefault1ms100s, &[]);
        metrics::update_gauge(sink, SCOPE, ACTIVE_GAUGE, self.active.len() as f64);
    }

    fn stop_all(&mut self) {
        for (name, w) in std::mem::take(&mut self.active) {
            w.stop();
            eprintln!("stopped scheduler worker for domain {name}");
        }
    }
}

/// Go `NewWorkerManager(...).Start()`; stops (Go `Stop`) when `stop` fires.
pub fn start(
    client: crate::client::CadenceClient,
    identity: &str,
    dynamic: &WorkerDynamicConfig,
    metrics: Sink,
    stop: &tokio::sync::watch::Receiver<bool>,
) -> Vec<tokio::task::JoinHandle<()>> {
    let mut m = Manager {
        sc: SchedulerContext { frontend: client, metrics },
        identity: identity.to_owned(),
        dynamic: dynamic.clone(),
        active: BTreeMap::new(),
    };
    let mut stop = stop.clone();
    vec![tokio::spawn(async move {
        eprintln!("scheduler worker manager starting");
        let interval = |d: &WorkerDynamicConfig| d.duration("worker.schedulerRefreshInterval", DEFAULT_REFRESH_INTERVAL);
        m.refresh().await;
        loop {
            let wait = interval(&m.dynamic);
            tokio::select! {
                _ = tokio::time::sleep(wait) => m.refresh().await,
                r = stop.changed() => {
                    if r.is_err() || *stop.borrow() { break; }
                }
            }
        }
        m.stop_all();
        eprintln!("scheduler worker manager stopped");
    })]
}
