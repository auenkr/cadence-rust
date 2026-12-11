//! History event cache, blob index, and notification pub/sub ported from Go.
use cadence_api::{
    service_types::HistoryEvent,
    types::{DataBlob, VersionHistories},
};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        atomic::{AtomicI32, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};
use tokio::sync::mpsc;
use uuid::Uuid;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PersistedBlob {
    pub data_blob: DataBlob,
    pub branch_token: Vec<u8>,
    pub first_event_id: i64,
}
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PersistedBlobs(pub Vec<PersistedBlob>);
impl PersistedBlobs {
    /// Linear lookup is intentional: transactions hold one or two persisted blobs.
    pub fn find(&self, branch_token: &[u8], first_event_id: i64) -> Option<&DataBlob> {
        self.0
            .iter()
            .find(|b| b.branch_token == branch_token && b.first_event_id == first_event_id)
            .map(|b| &b.data_blob)
    }
}
#[derive(Debug, Clone, Hash, PartialEq, Eq)]
pub struct EventKey {
    pub domain_id: String,
    pub workflow_id: String,
    pub run_id: String,
    pub event_id: i64,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventCacheError(pub String);
impl std::fmt::Display for EventCacheError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for EventCacheError {}
pub const ERR_EVENT_NOT_FOUND_IN_BATCH: &str = "History event not found within expected batch";
pub trait HistoryEventReader: Send + Sync {
    fn read_event(
        &self,
        shard_id: i32,
        domain_id: &str,
        first_event_id: i64,
        event_id: i64,
        branch_token: &[u8],
    ) -> Result<HistoryEvent, EventCacheError>;
}
struct CachedEvent {
    event: Arc<HistoryEvent>,
    inserted: Instant,
    weight: u64,
    seq: u64,
}
/// LRU ordered by access sequence (oldest first); O(log n) per operation like Go's list-based lru.
struct EventCacheState {
    events: HashMap<Arc<EventKey>, CachedEvent>,
    lru: BTreeMap<u64, Arc<EventKey>>,
    next_seq: u64,
    total_weight: u64,
}
impl EventCacheState {
    fn touch(&mut self, key: &EventKey) {
        let seq = self.next_seq;
        if let Some((k, e)) = self
            .events
            .get_key_value(key)
            .map(|(k, _)| k.clone())
            .and_then(|k| self.events.get_mut(&k).map(|e| (k, e)))
        {
            self.lru.remove(&e.seq);
            e.seq = seq;
            self.lru.insert(seq, k);
            self.next_seq += 1;
        }
    }
    fn remove(&mut self, key: &EventKey) {
        if let Some(e) = self.events.remove(key) {
            self.lru.remove(&e.seq);
            self.total_weight -= e.weight;
        }
    }
}
pub trait EventCachePolicy: Send + Sync {
    fn size_based(&self) -> bool;
    fn max_size(&self) -> u64;
    fn event_byte_size(&self, event: &HistoryEvent) -> u64;
}
pub trait EventCacheObserver: Send + Sync {
    fn request(&self, _operation: &str) {}
    fn miss(&self) {}
    fn failure(&self, _error: &EventCacheError) {}
    fn latency(&self, _operation: &str, _elapsed: Duration) {}
}
struct NoopEventCacheObserver;
impl EventCacheObserver for NoopEventCacheObserver {}
pub struct EventCache<R> {
    policy: Option<Arc<dyn EventCachePolicy>>,
    observer: Arc<dyn EventCacheObserver>,
    reader: Arc<R>,
    state: Mutex<EventCacheState>,
    max_count: usize,
    ttl: Duration,
    disabled: bool,
}
impl<R: HistoryEventReader> EventCache<R> {
    pub fn new(reader: Arc<R>, max_count: usize) -> Self {
        Self::new_with_ttl(reader, max_count, Duration::from_secs(300))
    }
    pub fn new_with_ttl(reader: Arc<R>, max_count: usize, ttl: Duration) -> Self {
        Self {
            policy: None,
            observer: Arc::new(NoopEventCacheObserver),
            reader,
            state: Mutex::new(EventCacheState {
                events: HashMap::new(),
                lru: BTreeMap::new(),
                next_seq: 0,
                total_weight: 0,
            }),
            max_count,
            ttl,
            disabled: false,
        }
    }
    pub fn with_policy(mut self, policy: Arc<dyn EventCachePolicy>) -> Self {
        self.policy = Some(policy);
        self
    }
    pub fn with_observer(mut self, observer: Arc<dyn EventCacheObserver>) -> Self {
        self.observer = observer;
        self
    }
    pub fn disabled(mut self, disabled: bool) -> Self {
        self.disabled = disabled;
        self
    }
    #[allow(clippy::too_many_arguments)]
    pub fn get_event(
        &self,
        shard_id: i32,
        domain_id: &str,
        workflow_id: &str,
        run_id: &str,
        first_event_id: i64,
        event_id: i64,
        branch_token: &[u8],
    ) -> Result<Arc<HistoryEvent>, EventCacheError> {
        let started = Instant::now();
        self.observer.request("GetEvent");
        let result = (|| {
            let key = EventKey {
                domain_id: domain_id.into(),
                workflow_id: workflow_id.into(),
                run_id: run_id.into(),
                event_id,
            };
            if !self.disabled {
                if let Some(e) = self.cached(&key) {
                    return Ok(e);
                }
            }
            self.observer.miss();
            let event = match self.reader.read_event(
                shard_id,
                domain_id,
                first_event_id,
                event_id,
                branch_token,
            ) {
                Ok(event) => Arc::new(event),
                Err(error) => {
                    self.observer.failure(&error);
                    return Err(error);
                }
            };
            self.put(key, event.clone());
            Ok(event)
        })();
        self.observer.latency("GetEvent", started.elapsed());
        result
    }
    /// Cache-only lookup (no store read); `None` when disabled, missing or expired.
    pub fn get_cached(
        &self,
        domain_id: &str,
        workflow_id: &str,
        run_id: &str,
        event_id: i64,
    ) -> Option<Arc<HistoryEvent>> {
        if self.disabled {
            return None;
        }
        self.cached(&EventKey {
            domain_id: domain_id.into(),
            workflow_id: workflow_id.into(),
            run_id: run_id.into(),
            event_id,
        })
    }
    pub fn put_event(
        &self,
        domain_id: &str,
        workflow_id: &str,
        run_id: &str,
        event_id: i64,
        event: HistoryEvent,
    ) {
        let started = Instant::now();
        self.observer.request("PutEvent");
        self.put(
            EventKey {
                domain_id: domain_id.into(),
                workflow_id: workflow_id.into(),
                run_id: run_id.into(),
                event_id,
            },
            Arc::new(event),
        );
        self.observer.latency("PutEvent", started.elapsed());
    }
    fn cached(&self, key: &EventKey) -> Option<Arc<HistoryEvent>> {
        let mut c = self.state.lock().unwrap();
        if let Some(entry) = c.events.get(key) {
            if self.ttl.is_zero() || entry.inserted.elapsed() <= self.ttl {
                let event = entry.event.clone();
                c.touch(key);
                return Some(event);
            }
        }
        c.remove(key);
        None
    }
    fn put(&self, key: EventKey, event: Arc<HistoryEvent>) {
        let mut c = self.state.lock().unwrap();
        let size_based = self.policy.as_ref().is_some_and(|p| p.size_based());
        let weight = self
            .policy
            .as_ref()
            .map_or(1, |p| p.event_byte_size(&event));
        let configured_max = self.policy.as_ref().map_or(0, |p| p.max_size());
        if size_based && weight > configured_max {
            return;
        }
        c.remove(&key);
        let seq = c.next_seq;
        c.next_seq += 1;
        c.total_weight += weight;
        let key = Arc::new(key);
        c.events.insert(
            key.clone(),
            CachedEvent {
                event,
                inserted: Instant::now(),
                weight,
                seq,
            },
        );
        c.lru.insert(seq, key);
        let max_size = if configured_max == 0 {
            1 << 30
        } else {
            configured_max
        };
        loop {
            let full = if size_based {
                c.total_weight > max_size
            } else {
                c.events.len() > self.max_count
            };
            if !full && c.events.len() <= 1 << 25 {
                break;
            }
            if let Some((_, oldest)) = c.lru.pop_first() {
                if let Some(e) = c.events.remove(&*oldest) {
                    c.total_weight -= e.weight;
                }
            } else {
                break;
            }
        }
    }
}
/// Reader for a cache that is only filled by explicit puts (Go shard events cache used by
/// mutable state; misses are read by the caller through the history node store).
pub struct NoStoreEventReader;
impl HistoryEventReader for NoStoreEventReader {
    fn read_event(
        &self,
        _: i32,
        _: &str,
        _: i64,
        _: i64,
        _: &[u8],
    ) -> Result<HistoryEvent, EventCacheError> {
        Err(EventCacheError("events cache has no store reader".into()))
    }
}
/// Go `events.Cache` owned by the shard (`shard.GetEventsCache()`).
pub type ShardEventsCache = EventCache<NoStoreEventReader>;
pub fn new_shard_events_cache(max_count: usize, ttl: Duration) -> Arc<ShardEventsCache> {
    Arc::new(EventCache::new_with_ttl(
        Arc::new(NoStoreEventReader),
        max_count,
        ttl,
    ))
}
#[derive(Debug, Clone, Default, Hash, PartialEq, Eq)]
pub struct WorkflowIdentifier {
    pub domain_id: String,
    pub workflow_id: String,
    pub run_id: String,
}
#[derive(Debug, Clone, Default)]
pub struct Notification {
    pub id: WorkflowIdentifier,
    pub last_first_event_id: i64,
    pub next_event_id: i64,
    pub previous_started_event_id: i64,
    pub timestamp_unix_millis: i64,
    pub workflow_state: i32,
    pub workflow_close_state: i32,
    pub version_histories: Option<VersionHistories>,
}

#[allow(clippy::too_many_arguments)]
pub fn new_notification(
    domain_id: impl Into<String>,
    workflow_id: impl Into<String>,
    run_id: impl Into<String>,
    last_first_event_id: i64,
    next_event_id: i64,
    previous_started_event_id: i64,
    workflow_state: i32,
    workflow_close_state: i32,
    version_histories: Option<VersionHistories>,
) -> Notification {
    Notification {
        id: WorkflowIdentifier {
            domain_id: domain_id.into(),
            workflow_id: workflow_id.into(),
            run_id: run_id.into(),
        },
        last_first_event_id,
        next_event_id,
        previous_started_event_id,
        timestamp_unix_millis: 0,
        workflow_state,
        workflow_close_state,
        version_histories,
    }
}
pub trait NotificationObserver: Send + Sync {
    fn now_unix_millis(&self) -> i64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis()
            .min(i64::MAX as u128) as i64
    }
    fn fail_delivery(&self) {}
    fn in_flight(&self, _count: usize) {}
    fn queueing_latency(&self, _elapsed: Duration) {}
    fn fanout_latency(&self, _elapsed: Duration) {}
}
struct NoopNotificationObserver;
impl NotificationObserver for NoopNotificationObserver {}
type Subscribers = HashMap<WorkflowIdentifier, HashMap<String, mpsc::Sender<Arc<Notification>>>>;
pub struct Notifier {
    observer: Arc<dyn NotificationObserver>,
    status: AtomicI32,
    stop_signal: tokio::sync::Notify,
    subscribers: Mutex<Subscribers>,
    events_tx: mpsc::Sender<Arc<Notification>>,
    events_rx: tokio::sync::Mutex<mpsc::Receiver<Arc<Notification>>>,
}
impl Notifier {
    pub const EVENTS_CHAN_SIZE: usize = 1000;
    pub fn new() -> Arc<Self> {
        Self::new_with_observer(Arc::new(NoopNotificationObserver))
    }
    pub fn new_with_observer(observer: Arc<dyn NotificationObserver>) -> Arc<Self> {
        let (tx, rx) = mpsc::channel(Self::EVENTS_CHAN_SIZE);
        Arc::new(Self {
            observer,
            status: AtomicI32::new(0),
            stop_signal: tokio::sync::Notify::new(),
            subscribers: Mutex::new(HashMap::new()),
            events_tx: tx,
            events_rx: tokio::sync::Mutex::new(rx),
        })
    }
    pub fn watch_history_event(
        &self,
        id: WorkflowIdentifier,
    ) -> Result<(String, mpsc::Receiver<Arc<Notification>>), EventCacheError> {
        let subscriber_id = Uuid::new_v4().to_string();
        let (tx, rx) = mpsc::channel(1);
        let mut all = self.subscribers.lock().unwrap();
        let subscribers = all.entry(id).or_default();
        if subscribers.contains_key(&subscriber_id) {
            return Err(EventCacheError(
                "Unable to watch on workflow execution.".into(),
            ));
        }
        subscribers.insert(subscriber_id.clone(), tx);
        Ok((subscriber_id, rx))
    }
    pub fn unwatch_history_event(
        &self,
        id: &WorkflowIdentifier,
        subscriber_id: &str,
    ) -> Result<(), EventCacheError> {
        let mut all = self.subscribers.lock().unwrap();
        let Some(subs) = all.get_mut(id) else {
            return Ok(());
        };
        if subs.remove(subscriber_id).is_none() {
            return Err(EventCacheError(
                "Unable to unwatch on workflow execution.".into(),
            ));
        }
        if subs.is_empty() {
            all.remove(id);
        }
        Ok(())
    }
    pub fn dispatch_history_event_notification(&self, event: Arc<Notification>) {
        let started = Instant::now();
        let mut subscribers = 0;
        let mut sent = 0;
        if let Some(subs) = self.subscribers.lock().unwrap().get(&event.id) {
            subscribers = subs.len();
            for tx in subs.values() {
                sent += usize::from(tx.try_send(event.clone()).is_ok());
            }
        }
        self.observer.fanout_latency(started.elapsed());
        crate::decision_trace!(
            "notifier_dispatch",
            event.id.workflow_id,
            event.id.run_id,
            "subscribers={} sent={}",
            subscribers,
            sent
        );
    }
    pub fn enqueue_history_event_notification(&self, mut event: Notification) {
        event.timestamp_unix_millis = self.observer.now_unix_millis();
        crate::decision_trace!("notifier_enqueue", event.id.workflow_id, event.id.run_id);
        if self.events_tx.try_send(Arc::new(event)).is_err() {
            self.observer.fail_delivery();
        }
    }
    pub fn notify_new_history_event(&self, event: Notification) {
        self.enqueue_history_event_notification(event);
    }
    fn process(&self, event: Arc<Notification>) {
        let elapsed = self
            .observer
            .now_unix_millis()
            .saturating_sub(event.timestamp_unix_millis)
            .max(0) as u64;
        self.observer
            .queueing_latency(Duration::from_millis(elapsed));
        self.dispatch_history_event_notification(event);
    }
    pub async fn dispatch_one(&self) -> bool {
        let mut receiver = self.events_rx.lock().await;
        self.observer.in_flight(receiver.len());
        let event = receiver.recv().await;
        drop(receiver);
        let Some(event) = event else { return false };
        self.process(event);
        true
    }
    pub fn start(self: &Arc<Self>) {
        if self
            .status
            .compare_exchange(0, 1, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return;
        }
        let this = self.clone();
        tokio::spawn(async move {
            this.run().await;
        });
    }
    async fn run(self: Arc<Self>) {
        loop {
            let mut receiver = self.events_rx.lock().await;
            self.observer.in_flight(receiver.len());
            let next =
                tokio::select! {event=receiver.recv()=>event,_=self.stop_signal.notified()=>None};
            drop(receiver);
            let Some(event) = next else { break };
            self.process(event);
        }
        self.status.store(2, Ordering::SeqCst);
    }
    pub fn stop(&self) {
        if self
            .status
            .compare_exchange(1, 2, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            self.stop_signal.notify_one();
        }
    }
    pub fn is_running(&self) -> bool {
        self.status.load(Ordering::SeqCst) == 1
    }
}

/// TODO(link): HistoryManager adapter; request limits and batch selection remain here.
pub trait HistoryBranchStore: Send + Sync {
    fn store_request(&self) {}
    fn store_read_failure(&self, _error: &EventCacheError) {}
    fn store_latency(&self, _elapsed: Duration) {}
    fn domain_name(&self, domain_id: &str) -> Result<String, EventCacheError>;
    fn read_history_branch(
        &self,
        shard_id: i32,
        domain_name: &str,
        branch_token: &[u8],
        min_event_id: i64,
        max_event_id: i64,
        page_size: usize,
    ) -> Result<Vec<HistoryEvent>, EventCacheError>;
}
pub struct StoreEventReader<S>(pub S);
impl<S: HistoryBranchStore> HistoryEventReader for StoreEventReader<S> {
    fn read_event(
        &self,
        shard_id: i32,
        domain_id: &str,
        first_event_id: i64,
        event_id: i64,
        branch_token: &[u8],
    ) -> Result<HistoryEvent, EventCacheError> {
        self.0.store_request();
        let started = Instant::now();
        let result = (|| {
            let domain_name = self.0.domain_name(domain_id)?;
            let events = self
                .0
                .read_history_branch(
                    shard_id,
                    &domain_name,
                    branch_token,
                    first_event_id,
                    event_id + 1,
                    1,
                )
                .inspect_err(|error| self.0.store_read_failure(error))?;
            events
                .into_iter()
                .find(|event| event.event_id == event_id)
                .ok_or_else(|| EventCacheError(ERR_EVENT_NOT_FOUND_IN_BATCH.into()))
        })();
        self.0.store_latency(started.elapsed());
        result
    }
}

#[cfg(test)]
mod lru_order_tests {
    use super::*;
    #[test]
    fn evicts_least_recently_accessed_and_expires_on_read() {
        let c = new_shard_events_cache(2, Duration::from_secs(3600));
        c.put_event("d", "w", "r", 1, HistoryEvent::default());
        c.put_event("d", "w", "r", 2, HistoryEvent::default());
        assert!(c.get_cached("d", "w", "r", 1).is_some()); // 1 becomes most recent
        c.put_event("d", "w", "r", 3, HistoryEvent::default());
        assert!(c.get_cached("d", "w", "r", 2).is_none());
        assert!(c.get_cached("d", "w", "r", 1).is_some());
        assert!(c.get_cached("d", "w", "r", 3).is_some());
        c.put_event("d", "w", "r", 3, HistoryEvent::default()); // re-put keeps count
        assert_eq!(c.state.lock().unwrap().events.len(), 2);
        assert_eq!(c.state.lock().unwrap().lru.len(), 2);
        let z = new_shard_events_cache(4, Duration::from_nanos(1));
        z.put_event("d", "w", "r", 1, HistoryEvent::default());
        std::thread::sleep(Duration::from_millis(2));
        assert!(z.get_cached("d", "w", "r", 1).is_none());
        assert!(z.state.lock().unwrap().lru.is_empty());
    }
}
