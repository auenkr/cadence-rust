//! Go `scanner/tasklist/{scavenger,handler,db}.go` and `scanner/executor`:
//! the task-list scavenger run by `TaskListScavengerActivity`.
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use cadence_common::backoff::{ExponentialRetryPolicy, Retrier};
use cadence_persistence::matching_domain_metadata::DomainReadError;
use cadence_persistence::matching_task_store::{
    BackendErrorKind, MatchingTaskStore, MatchingTaskStoreError, TaskListKey, TaskListListItem,
};
use tokio::task::JoinSet;

use super::persistence_metrics::Request;
use super::tasklist::{decide_batch, BatchDecision, TaskInfo, TaskListInfo};
use crate::metrics::{self, Sink};
use crate::sdk::activity::{ActivityContext, ActivityFailure, ActivityOutput};

pub const EXECUTOR_MAX_DEFERRED_TASKS: usize = 10_000;
/// Go uses the same size for the persistence page, executor pool and ready queue.
/// The SDK's activity and decision execution limits are configured separately.
pub const TASK_LIST_BATCH_SIZE: usize = 32;
pub const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(10);
pub const SCOPE: &str = "tasklistscavenger";

/// Go `tasklist.Options` resolved from dynamic config on each use.
#[derive(Clone)]
pub struct Options {
    pub get_orphan_tasks_page_size: Arc<dyn Fn() -> usize + Send + Sync>,
    pub task_batch_size: Arc<dyn Fn() -> usize + Send + Sync>,
    pub enable_cleaning: Arc<dyn Fn() -> bool + Send + Sync>,
    pub max_tasks_per_job: Arc<dyn Fn() -> usize + Send + Sync>,
    pub executor_poll_interval: Duration,
    pub manual_latency_histogram: bool,
    /// Go `cache.DomainCache.GetDomainName`, looked up before each
    /// persistence call (db.go); a lookup error fails that call.
    pub domain_name: DomainNameFn,
}

pub type DomainNameFn = Arc<dyn Fn(&str) -> Result<String, DomainReadError> + Send + Sync>;

/// Caching `DomainNameFn` over domain metadata persistence (Go domain cache).
pub fn domain_name_lookup(
    md: Arc<dyn cadence_persistence::matching_domain_metadata::DomainMetadataPersistence>,
) -> DomainNameFn {
    let cache: Arc<Mutex<std::collections::HashMap<String, String>>> = Arc::default();
    Arc::new(move |id: &str| {
        if let Some(n) = cache.lock().unwrap().get(id) {
            return Ok(n.clone());
        }
        let d = md.get_domain_typed(None, Some(id))?;
        cache
            .lock()
            .unwrap()
            .insert(id.to_string(), d.info.name.clone());
        Ok(d.info.name)
    })
}

fn lookup(
    f: &DomainNameFn,
    domain_id: &impl std::fmt::Display,
) -> Result<String, MatchingTaskStoreError> {
    f(&domain_id.to_string()).map_err(|error| {
        let message = match error {
            DomainReadError::NotFound(message) | DomainReadError::Other(message) => message,
        };
        MatchingTaskStoreError::Backend {
            kind: BackendErrorKind::Internal,
            message,
        }
    })
}

impl Default for Options {
    fn default() -> Self {
        Self {
            get_orphan_tasks_page_size: Arc::new(|| 1000),
            task_batch_size: Arc::new(|| 16),
            enable_cleaning: Arc::new(|| false),
            max_tasks_per_job: Arc::new(|| 256),
            executor_poll_interval: Duration::from_secs(60),
            manual_latency_histogram: false,
            domain_name: Arc::new(|_| Ok(String::new())),
        }
    }
}

impl Options {
    /// Go `service.go` TaskListScannerOptions from dynamic config.
    pub fn from_dynconfig(dc: crate::dynconfig::WorkerDynamicConfig) -> Self {
        let d1 = dc.clone();
        let d2 = dc.clone();
        let d3 = dc.clone();
        Self {
            get_orphan_tasks_page_size: Arc::new(move || {
                d1.int("worker.scannerGetOrphanTasksPageSize", 1000).max(0) as usize
            }),
            task_batch_size: Arc::new(move || {
                d2.int("worker.scannerBatchSizeForTasklistHandler", 1000)
                    .max(0) as usize
            }),
            enable_cleaning: Arc::new(move || {
                d3.bool("worker.enableCleaningOrphanTaskInTasklistScavenger", false)
            }),
            max_tasks_per_job: Arc::new(move || {
                dc.int("worker.scannerMaxTasksProcessedPerTasklistJob", 256)
                    .max(0) as usize
            }),
            executor_poll_interval: Duration::from_secs(60),
            manual_latency_histogram: false,
            domain_name: Arc::new(|_| Ok(String::new())),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    Done,
    Err,
    Defer,
}

enum Job {
    TaskList(TaskListListItem),
    Orphans,
}

#[derive(Default)]
struct Stats {
    tl_processed: AtomicI64,
    tl_deleted: AtomicI64,
    task_processed: AtomicI64,
    task_deleted: AtomicI64,
}

/// Go `Scavenger`.
pub struct Scavenger {
    db: Arc<dyn MatchingTaskStore>,
    metrics: Sink,
    opts: Options,
    alive: AtomicBool,
    stats: Stats,
    /// Go runQueue: bounded `tasks` channel (size TASK_LIST_BATCH_SIZE) and
    /// the deferred list; `remove` serves `tasks` first.
    queue: Mutex<(VecDeque<Job>, VecDeque<Job>)>,
    notify: tokio::sync::Notify,
    space: tokio::sync::Notify,
    stopped: tokio::sync::Notify,
    outstanding: AtomicI64,
}

fn throttled(e: &MatchingTaskStoreError) -> bool {
    matches!(
        e,
        MatchingTaskStoreError::Backend {
            kind: BackendErrorKind::Throttled,
            ..
        }
    )
}

fn persistence_limit_exceeded(error: &MatchingTaskStoreError) -> bool {
    matches!(
        error,
        MatchingTaskStoreError::Backend {
            kind: BackendErrorKind::Throttled,
            message,
        } if message == "Persistence Max QPS Reached."
    )
}

fn nanos_to_time(n: i64) -> Option<SystemTime> {
    if n <= 0 {
        None
    } else {
        Some(UNIX_EPOCH + Duration::from_nanos(n as u64))
    }
}

impl Scavenger {
    pub fn new(db: Arc<dyn MatchingTaskStore>, metrics: Sink, opts: Options) -> Arc<Self> {
        Arc::new(Self {
            db,
            metrics,
            opts,
            alive: AtomicBool::new(false),
            stats: Stats::default(),
            queue: Mutex::new((VecDeque::new(), VecDeque::new())),
            notify: tokio::sync::Notify::new(),
            space: tokio::sync::Notify::new(),
            stopped: tokio::sync::Notify::new(),
            outstanding: AtomicI64::new(0),
        })
    }

    pub fn alive(&self) -> bool {
        self.alive.load(Ordering::SeqCst)
    }

    /// Go `Start`: executor workers plus the `run` loop.
    fn start(self: &Arc<Self>) -> JoinSet<()> {
        let mut tasks = JoinSet::new();
        if self.alive.swap(true, Ordering::SeqCst) {
            return tasks;
        }
        for _ in 0..TASK_LIST_BATCH_SIZE {
            let s = self.clone();
            tasks.spawn(async move { s.worker().await });
        }
        let s = self.clone();
        tasks.spawn(async move { s.run().await });
        metrics::inc_counter(&*self.metrics, SCOPE, "started", &[]);
        tasks
    }

    fn request_stop(&self) {
        if !self.alive.swap(false, Ordering::SeqCst) {
            return;
        }
        metrics::inc_counter(&*self.metrics, SCOPE, "stopped", &[]);
        self.stopped.notify_waiters();
        self.notify.notify_waiters();
        self.space.notify_waiters();
    }

    async fn stop(&self, mut tasks: JoinSet<()>) {
        self.request_stop();
        while let Some(result) = tasks.join_next().await {
            if let Err(error) = result {
                eprintln!("task list scavenger task failed: {error}");
            }
        }
    }

    /// Go `Executor.Submit`: blocks while the run queue is full, returns
    /// false once the executor is stopped.
    async fn submit(&self, job: Job) -> bool {
        loop {
            let space = self.space.notified();
            {
                let mut q = self.queue.lock().unwrap_or_else(|e| e.into_inner());
                if !self.alive() {
                    return false;
                }
                if q.0.len() < TASK_LIST_BATCH_SIZE {
                    q.0.push_back(job);
                    self.outstanding.fetch_add(1, Ordering::SeqCst);
                    drop(q);
                    self.notify.notify_one();
                    return true;
                }
            }
            space.await;
        }
    }

    async fn worker(self: Arc<Self>) {
        loop {
            let ready = self.notify.notified();
            tokio::pin!(ready);
            ready.as_mut().enable();
            let job = {
                let mut q = self.queue.lock().unwrap_or_else(|e| e.into_inner());
                if !self.alive() {
                    return;
                }
                q.0.pop_front().or_else(|| q.1.pop_front())
            };
            if job.is_some() {
                self.space.notify_one();
            }
            let Some(job) = job else {
                ready.await;
                continue;
            };
            let status = match &job {
                Job::TaskList(item) => self.delete_handler(item).await,
                Job::Orphans => self.complete_orphan_tasks_handler().await,
            };
            if status == Status::Defer {
                let mut q = self.queue.lock().unwrap_or_else(|e| e.into_inner());
                if q.1.len() < EXECUTOR_MAX_DEFERRED_TASKS {
                    q.1.push_back(job);
                    drop(q);
                    metrics::inc_counter(&*self.metrics, SCOPE, "executor_deferred", &[]);
                    continue;
                }
                drop(q);
                metrics::inc_counter(&*self.metrics, SCOPE, "executor_dropped", &[]);
            }
            self.outstanding.fetch_sub(1, Ordering::SeqCst);
        }
    }

    async fn run(self: Arc<Self>) {
        if (self.opts.enable_cleaning)() {
            self.submit(Job::Orphans).await;
        }
        let mut token = None;
        let ok = loop {
            let db = self.db.clone();
            let t = token.clone();
            let resp = self
                .retry_forever("ListTaskList", None, move || {
                    db.list_task_list(TASK_LIST_BATCH_SIZE, t.as_ref())
                })
                .await;
            let page = match resp {
                Ok(p) => p,
                Err(e) => {
                    eprintln!("listTaskList error: {e}");
                    break false;
                }
            };
            let mut stopped = false;
            for item in page.items {
                self.stats.tl_processed.fetch_add(1, Ordering::SeqCst);
                if !self.submit(Job::TaskList(item)).await {
                    stopped = true;
                    break;
                }
            }
            if stopped {
                break false;
            }
            token = page.next;
            if token.is_none() {
                break true;
            }
        };
        if ok {
            self.await_executor().await;
        }
        self.emit_stats();
        self.request_stop();
    }

    async fn await_executor(&self) {
        let mut outstanding = self.outstanding.load(Ordering::SeqCst);
        let period = self.opts.executor_poll_interval;
        let mut ticker = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        while outstanding > 0 {
            // Go: select { case <-ticker.Chan(): ... case <-s.stopC: return }
            let stopped = self.stopped.notified();
            if !self.alive() {
                return;
            }
            tokio::select! {
                _ = ticker.tick() => {
                    outstanding = self.outstanding.load(Ordering::SeqCst);
                    metrics::update_gauge(&*self.metrics, SCOPE, "tasklist_outstanding", outstanding as f64);
                }
                _ = stopped => return,
            }
        }
    }

    fn emit_stats(&self) {
        let g = |n: &'static str, v: &AtomicI64| {
            metrics::update_gauge(&*self.metrics, SCOPE, n, v.load(Ordering::SeqCst) as f64)
        };
        g("task_processed", &self.stats.task_processed);
        g("task_deleted", &self.stats.task_deleted);
        g("tasklist_processed", &self.stats.tl_processed);
        g("tasklist_deleted", &self.stats.tl_deleted);
    }

    /// Go `retryForever`: 250ms exponential backoff capped at 30s, no
    /// expiry, retrying only while the scavenger is alive.
    async fn retry_forever<T, F>(
        &self,
        operation: &'static str,
        domain: Option<&str>,
        op: F,
    ) -> Result<T, MatchingTaskStoreError>
    where
        T: Send + 'static,
        F: Fn() -> Result<T, MatchingTaskStoreError> + Send + Sync + Clone + 'static,
    {
        self.retry(operation, domain, op, |_| true).await
    }

    async fn retry<T, F>(
        &self,
        operation: &'static str,
        domain: Option<&str>,
        op: F,
        retryable: impl Fn(&MatchingTaskStoreError) -> bool,
    ) -> Result<T, MatchingTaskStoreError>
    where
        T: Send + 'static,
        F: Fn() -> Result<T, MatchingTaskStoreError> + Send + Sync + Clone + 'static,
    {
        let mut retry = Retrier::new(
            ExponentialRetryPolicy::new(Duration::from_millis(250))
                .with_maximum_interval(Duration::from_secs(30))
                .with_expiration_interval(Duration::ZERO),
        );
        let mut throttle = Retrier::new(
            ExponentialRetryPolicy::new(Duration::from_secs(1))
                .with_expiration_interval(Duration::ZERO),
        );
        let mut previous = None;
        loop {
            let stopped = self.stopped.notified();
            if !self.alive() {
                return Err(previous.unwrap_or_else(|| MatchingTaskStoreError::Backend {
                    kind: BackendErrorKind::Internal,
                    message: "task list scavenger stopped".into(),
                }));
            }
            let request = Request {
                operation,
                domain,
                is_retry: previous.is_some(),
            };
            request.started(&self.metrics);
            let started = Instant::now();
            let f = op.clone();
            let result = tokio::task::spawn_blocking(f).await.unwrap_or_else(|e| {
                Err(MatchingTaskStoreError::Backend {
                    kind: BackendErrorKind::Internal,
                    message: e.to_string(),
                })
            });
            request.finished(
                &self.metrics,
                started.elapsed(),
                result.as_ref().err().map(Into::into),
                self.opts.manual_latency_histogram,
            );
            let error = match result {
                Ok(value) => return Ok(value),
                Err(error) => error,
            };
            if !retryable(&error) || !self.alive() {
                return Err(previous.unwrap_or(error));
            }

            let delay = {
                let mut rng = rand::thread_rng();
                let Some(delay) = retry.next_backoff(&mut rng) else {
                    return Err(previous.unwrap_or(error));
                };
                if throttled(&error) {
                    delay.max(throttle.next_backoff(&mut rng).unwrap_or_default())
                } else {
                    delay
                }
            };
            tokio::select! {
                biased;
                _ = stopped => return Err(previous.unwrap_or(error)),
                _ = tokio::time::sleep(delay) => {}
            }
            previous = Some(error);
        }
    }

    /// Go `deleteHandler`.
    async fn delete_handler(&self, item: &TaskListListItem) -> Status {
        let info = TaskListInfo {
            name: item.key.name.clone(),
            last_updated: nanos_to_time(item.data.last_updated_nanos).unwrap_or(UNIX_EPOCH),
        };
        let batch = (self.opts.task_batch_size)();
        let max = (self.opts.max_tasks_per_job)();
        let mut processed = 0usize;
        let mut deleted = 0usize;
        let status = loop {
            if processed >= max {
                break Status::Defer;
            }
            let db = self.db.clone();
            let key = item.key.clone();
            // Go getTasks: the domain-name lookup is outside retryForever, so a
            // lookup error fails the handler immediately.
            let tasks = match lookup(&self.opts.domain_name, &key.domain_id) {
                Ok(domain) => {
                    self.retry_forever("GetTasks", Some(&domain), move || {
                        db.get_tasks(&key, -1, i64::MAX, batch as i64)
                    })
                    .await
                }
                Err(e) => Err(e),
            };
            let tasks = match tasks {
                Ok(t) => t,
                Err(e) => {
                    eprintln!("scavenger.deleteHandler {}: {e}", item.key.name);
                    break Status::Err;
                }
            };
            super::persistence_metrics::record_list_response(
                &self.metrics,
                "GetTasks",
                tasks.len(),
                cadence_persistence::matching_task_store::get_tasks_byte_size(&tasks),
            );
            let infos: Vec<TaskInfo> = tasks
                .iter()
                .map(|t| TaskInfo {
                    task_id: t.task_id,
                    expiry: nanos_to_time(t.data.expiry_nanos),
                })
                .collect();
            match decide_batch(&info, &infos, batch, processed, max, SystemTime::now()) {
                BatchDecision::DeleteIdleTaskList => {
                    self.try_delete_task_list(item).await;
                    break Status::Done;
                }
                BatchDecision::Done { processed: p } => {
                    processed += p;
                    break Status::Done;
                }
                BatchDecision::Defer { processed: p } => {
                    processed = p;
                    break Status::Defer;
                }
                BatchDecision::CompleteExpired {
                    through_task_id,
                    limit,
                    processed: p,
                    try_delete_task_list,
                } => {
                    processed = p;
                    let db = self.db.clone();
                    let key = item.key.clone();
                    let r = match lookup(&self.opts.domain_name, &key.domain_id) {
                        Ok(domain) => {
                            self.retry_forever("CompleteTasksLessThan", Some(&domain), move || {
                                db.complete_tasks_less_than(&key, through_task_id, limit as i64)
                            })
                            .await
                        }
                        Err(e) => Err(e),
                    };
                    if let Err(e) = r {
                        eprintln!("scavenger.deleteHandler {}: {e}", item.key.name);
                        break Status::Err;
                    }
                    deleted += limit;
                    if try_delete_task_list {
                        if super::tasklist::task_list_is_idle_and_deletable(
                            &info,
                            SystemTime::now(),
                        ) {
                            self.try_delete_task_list(item).await;
                        }
                        break Status::Done;
                    }
                }
            }
        };
        self.stats
            .task_deleted
            .fetch_add(deleted as i64, Ordering::SeqCst);
        self.stats
            .task_processed
            .fetch_add(processed as i64, Ordering::SeqCst);
        status
    }

    /// Go `tryDeleteTaskList` after its prefix and grace checks: conditional
    /// delete by range ID, retried only on service-busy.
    async fn try_delete_task_list(&self, item: &TaskListListItem) {
        let db = self.db.clone();
        let key: TaskListKey = item.key.clone();
        let range = item.range_id;
        let r = match lookup(&self.opts.domain_name, &key.domain_id) {
            Ok(domain) => {
                self.retry(
                    "DeleteTaskList",
                    Some(&domain),
                    move || db.delete_task_list(&key, range),
                    throttled,
                )
                .await
            }
            Err(e) => Err(e),
        };
        match r {
            Ok(()) => {
                self.stats.tl_deleted.fetch_add(1, Ordering::SeqCst);
                eprintln!(
                    "tasklist deleted: {} {} {}",
                    item.key.domain_id, item.key.name, item.key.task_type
                );
            }
            Err(e) => eprintln!("deleteTaskList error: {e}"),
        }
    }

    /// Go `completeOrphanTasksHandler`.
    async fn complete_orphan_tasks_handler(&self) -> Status {
        let batch = (self.opts.get_orphan_tasks_page_size)();
        let db = self.db.clone();
        let tasks = match self
            .retry_forever("GetOrphanTasks", None, move || {
                db.get_orphan_tasks(batch as i64)
            })
            .await
        {
            Ok(t) => t,
            Err(e) if persistence_limit_exceeded(&e) => return Status::Defer,
            Err(_) => {
                eprintln!("scavenger.completeOrphanTasksHandler error getting orphan tasks");
                return Status::Err;
            }
        };
        let n = tasks.len();
        for t in tasks {
            let db = self.db.clone();
            let r = match lookup(&self.opts.domain_name, &t.key.domain_id) {
                Ok(domain) => {
                    self.retry_forever("CompleteTask", Some(&domain), move || {
                        db.complete_task(&t.key, t.task_id)
                    })
                    .await
                }
                Err(e) => Err(e),
            };
            match r {
                Ok(()) => {}
                Err(e) if persistence_limit_exceeded(&e) => return Status::Defer,
                Err(_) => return Status::Err,
            }
            self.stats.task_deleted.fetch_add(1, Ordering::SeqCst);
            self.stats.task_processed.fetch_add(1, Ordering::SeqCst);
        }
        if n < batch {
            Status::Done
        } else {
            Status::Defer
        }
    }
}

/// Go `TaskListScavengerActivity`: start the scavenger and heartbeat every
/// 10s while it is alive. Stop and join its executor on cancellation.
pub async fn activity(
    ctx: ActivityContext,
    db: Arc<dyn MatchingTaskStore>,
    metrics: Sink,
    opts: Options,
    stop: tokio::sync::watch::Receiver<bool>,
) -> ActivityOutput {
    let scavenger = Scavenger::new(db, metrics, opts);
    eprintln!("Starting task list scavenger");
    let heartbeat = async {
        while scavenger.alive() {
            let _ = ctx.record_heartbeat(None).await;
            if let Some(error) = activity_context_error(ctx.is_cancelled(), ctx.remaining_time()) {
                return Err(error);
            }
            tokio::time::sleep(HEARTBEAT_INTERVAL).await;
        }
        Ok(None)
    };
    run_scavenger(&scavenger, stop, heartbeat).await
}

fn activity_context_error(cancelled: bool, remaining: Option<Duration>) -> Option<ActivityFailure> {
    if cancelled {
        Some(ActivityFailure::Canceled)
    } else if remaining.is_some_and(|remaining| remaining.is_zero()) {
        Some(ActivityFailure::generic("context deadline exceeded"))
    } else {
        None
    }
}

async fn run_scavenger(
    scavenger: &Arc<Scavenger>,
    mut stop: tokio::sync::watch::Receiver<bool>,
    heartbeat: impl std::future::Future<Output = ActivityOutput>,
) -> ActivityOutput {
    if *stop.borrow() {
        return Ok(None);
    }
    let tasks = scavenger.start();
    let result = tokio::select! {
        biased;
        _ = stop.wait_for(|stopped| *stopped) => Ok(None),
        result = heartbeat => result,
    };
    scavenger.stop(tasks).await;
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use cadence_persistence::matching_blob::TaskListData;
    use cadence_persistence::matching_task_store::{
        AllocatedTask, ListTaskListPage, TaskListPageToken, TaskListRecord,
    };
    use std::sync::mpsc;
    use tokio::sync::oneshot;
    use uuid::Uuid;

    struct HeldDelete {
        entered: oneshot::Sender<()>,
        release: mpsc::Receiver<()>,
    }

    #[derive(Default)]
    struct CountingStore {
        get_tasks_calls: AtomicI64,
        delete_calls: AtomicI64,
        held_delete: Mutex<Option<HeldDelete>>,
    }

    type R<T> = cadence_persistence::matching_task_store::Result<T>;

    impl MatchingTaskStore for CountingStore {
        fn get_task_list(&self, _: &TaskListKey) -> R<TaskListRecord> {
            unimplemented!()
        }
        fn lease(&self, _: &TaskListKey, _: i16, _: i64, _: i64) -> R<TaskListRecord> {
            unimplemented!()
        }
        fn update_task_list(&self, _: &TaskListKey, _: i64, _: TaskListData, _: i64) -> R<()> {
            unimplemented!()
        }
        fn create_tasks_with_domains(
            &self,
            _: &TaskListKey,
            _: i64,
            _: i64,
            _: &[(Uuid, &AllocatedTask)],
        ) -> R<()> {
            unimplemented!()
        }
        fn get_tasks(&self, _: &TaskListKey, _: i64, _: i64, _: i64) -> R<Vec<AllocatedTask>> {
            self.get_tasks_calls.fetch_add(1, Ordering::SeqCst);
            Ok(Vec::new())
        }
        fn task_list_size(&self, _: &TaskListKey, _: i64) -> R<i64> {
            unimplemented!()
        }
        fn complete_task(&self, _: &TaskListKey, _: i64) -> R<()> {
            unimplemented!()
        }
        fn complete_tasks_less_than(&self, _: &TaskListKey, _: i64, _: i64) -> R<usize> {
            unimplemented!()
        }
        fn delete_task_list(&self, _: &TaskListKey, _: i64) -> R<()> {
            self.delete_calls.fetch_add(1, Ordering::SeqCst);
            let held = self.held_delete.lock().unwrap().take();
            if let Some(held) = held {
                held.entered.send(()).unwrap();
                held.release.recv_timeout(Duration::from_secs(10)).unwrap();
            }
            Err(MatchingTaskStoreError::Backend {
                kind: BackendErrorKind::Throttled,
                message: "test store busy".into(),
            })
        }
        fn list_task_list(&self, _: usize, _: Option<&TaskListPageToken>) -> R<ListTaskListPage> {
            Ok(ListTaskListPage {
                items: vec![item()],
                next: None,
            })
        }
    }

    fn item() -> TaskListListItem {
        TaskListListItem {
            key: TaskListKey {
                domain_id: Uuid::nil(),
                name: "tl".into(),
                task_type: 0,
            },
            range_id: 1,
            data: TaskListData::default(),
        }
    }

    #[tokio::test]
    async fn domain_lookup_error_fails_handler_without_retry_like_go() {
        let store = Arc::new(CountingStore::default());
        let opts = Options {
            domain_name: Arc::new(|_| Err(DomainReadError::Other("boom".to_string()))),
            ..Default::default()
        };
        let s = Scavenger::new(store.clone(), metrics::noop(), opts);
        s.alive.store(true, Ordering::SeqCst);
        assert_eq!(s.delete_handler(&item()).await, Status::Err);
        assert_eq!(store.get_tasks_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn retry_returns_the_previous_error_when_stop_interrupts_an_attempt() {
        let sink = Arc::new(cadence_service_core::matching_metrics::RecordingMetricSink::default());
        let s = Scavenger::new(
            Arc::new(CountingStore::default()),
            sink.clone(),
            Options::default(),
        );
        s.alive.store(true, Ordering::SeqCst);
        let scavenger = s.clone();
        let calls = Arc::new(AtomicI64::new(0));
        let result: R<()> = s
            .retry_forever("GetTasks", Some("fixture-domain"), move || {
                if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    Err(MatchingTaskStoreError::ConditionFailed(
                        "original error".into(),
                    ))
                } else {
                    scavenger.request_stop();
                    Err(MatchingTaskStoreError::Backend {
                        kind: BackendErrorKind::Timeout,
                        message: "last attempt timed out".into(),
                    })
                }
            })
            .await;
        assert!(
            matches!(result, Err(MatchingTaskStoreError::ConditionFailed(message)) if message == "original error")
        );
        let events = sink.events();
        let requests: Vec<_> = events
            .iter()
            .filter(|event| event.name == "persistence_requests_per_domain")
            .map(|event| {
                (
                    event.tags["domain"].as_str(),
                    event.tags["is_retry"].as_str(),
                )
            })
            .collect();
        assert_eq!(
            requests,
            [("fixture-domain", "false"), ("fixture-domain", "true")]
        );
        assert!(events
            .iter()
            .any(|event| event.name == "persistence_errors_condition_failed_per_domain"));
        assert!(events
            .iter()
            .any(|event| event.name == "persistence_errors_timeout_per_domain"));
    }

    #[test]
    fn task_list_activity_distinguishes_cancelled_and_expired_contexts() {
        assert_eq!(
            activity_context_error(true, None),
            Some(ActivityFailure::Canceled)
        );
        assert_eq!(
            activity_context_error(false, Some(Duration::ZERO)),
            Some(ActivityFailure::generic("context deadline exceeded"))
        );
        assert_eq!(activity_context_error(false, None), None);
    }

    #[tokio::test]
    async fn delete_does_not_retry_an_initial_nonbusy_error() {
        let s = Scavenger::new(
            Arc::new(CountingStore::default()),
            metrics::noop(),
            Options::default(),
        );
        s.alive.store(true, Ordering::SeqCst);
        let result: R<()> = s
            .retry(
                "DeleteTaskList",
                Some(""),
                || Err(MatchingTaskStoreError::NotFound),
                throttled,
            )
            .await;
        assert!(matches!(result, Err(MatchingTaskStoreError::NotFound)));
    }

    #[tokio::test]
    async fn await_executor_returns_promptly_on_stop_like_go_stopc() {
        let opts = Options {
            executor_poll_interval: Duration::from_secs(3600),
            ..Default::default()
        };
        let s = Scavenger::new(Arc::new(CountingStore::default()), metrics::noop(), opts);
        s.alive.store(true, Ordering::SeqCst);
        s.outstanding.store(1, Ordering::SeqCst);
        let s2 = s.clone();
        let h = tokio::spawn(async move { s2.await_executor().await });
        tokio::task::yield_now().await;
        s.request_stop();
        tokio::time::timeout(Duration::from_secs(2), h)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn worker_shutdown_joins_active_delete_without_retrying() {
        let (entered, deleting) = oneshot::channel();
        let (release, wait_for_release) = mpsc::channel();
        let store = Arc::new(CountingStore {
            held_delete: Mutex::new(Some(HeldDelete {
                entered,
                release: wait_for_release,
            })),
            ..Default::default()
        });
        let s = Scavenger::new(store.clone(), metrics::noop(), Options::default());
        let (shutdown, stop) = tokio::sync::watch::channel(false);
        let task_scavenger = s.clone();
        let task = tokio::spawn(async move {
            run_scavenger(&task_scavenger, stop, std::future::pending()).await
        });
        tokio::time::timeout(Duration::from_secs(5), deleting)
            .await
            .expect("scavenger must start a delete")
            .unwrap();

        let stopped = s.stopped.notified();
        tokio::pin!(stopped);
        stopped.as_mut().enable();
        shutdown.send_replace(true);
        tokio::time::timeout(Duration::from_secs(5), stopped)
            .await
            .expect("shutdown must tell the scavenger to stop accepting jobs");
        assert!(!task.is_finished(), "shutdown returned during the delete");
        release.send(()).unwrap();
        let result = tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("stop must finish after the delete returns")
            .unwrap();
        assert_eq!(
            result,
            Ok(None),
            "daemon shutdown is not server activity cancellation"
        );
        assert_eq!(store.delete_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn pinned_go_starts_32_executor_workers_and_one_list_loop() {
        let s = Scavenger::new(
            Arc::new(CountingStore::default()),
            metrics::noop(),
            Options::default(),
        );
        let tasks = s.start();
        assert_eq!(tasks.len(), 33);
        assert_eq!(EXECUTOR_MAX_DEFERRED_TASKS, 10_000);
        s.stop(tasks).await;
    }

    #[tokio::test]
    async fn submit_blocks_when_run_queue_is_full_like_go_channel() {
        let s = Scavenger::new(
            Arc::new(CountingStore::default()),
            metrics::noop(),
            Options::default(),
        );
        s.alive.store(true, Ordering::SeqCst);
        for _ in 0..TASK_LIST_BATCH_SIZE {
            assert!(s.submit(Job::Orphans).await);
        }
        let blocked =
            tokio::time::timeout(Duration::from_millis(100), s.submit(Job::Orphans)).await;
        assert!(
            blocked.is_err(),
            "33rd submit must block on the 32-slot run queue"
        );
        s.queue.lock().unwrap().0.pop_front();
        s.space.notify_one();
        assert!(
            tokio::time::timeout(Duration::from_secs(2), s.submit(Job::Orphans))
                .await
                .unwrap()
        );
        let blocked = s.submit(Job::Orphans);
        tokio::pin!(blocked);
        tokio::select! {
            biased;
            _ = &mut blocked => panic!("submit must wait for space or stop"),
            _ = tokio::task::yield_now() => {}
        }
        s.request_stop();
        assert!(!tokio::time::timeout(Duration::from_secs(2), blocked)
            .await
            .unwrap());
    }
}
