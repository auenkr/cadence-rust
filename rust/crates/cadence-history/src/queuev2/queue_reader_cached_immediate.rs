//! Port of queuev2/queue_reader_cached_immediate.go

use std::sync::atomic::Ordering;
use std::sync::Arc;

use async_trait::async_trait;

use super::deps::*;
use super::predicate::Predicate;
use super::queue_mem::InMemQueue;
use super::queue_reader::{
    CachedTransferPage, GetTaskProgress, GetTaskRequest, GetTaskResponse, LookAHeadRequest,
    LookAHeadResponse, QueueReader,
};
use super::queue_reader_cached_base::*;
use super::virtual_queue::{
    DAEMON_STATUS_INITIALIZED, DAEMON_STATUS_STARTED, DAEMON_STATUS_STOPPED,
};

pub struct CachedImmediateQueueReader {
    b: CachedQueueReaderBase,
    combine_transfer_pages: bool,
}

pub fn new_cached_immediate_queue_reader(
    base: Arc<dyn QueueReader>,
    queue: Box<dyn InMemQueue>,
    shard: Arc<dyn ShardContext>,
    metrics_scope: Arc<dyn MetricsScope>,
) -> Arc<CachedImmediateQueueReader> {
    let config = shard.get_config();
    let clock = shard.get_time_source();
    let logger = shard
        .get_logger()
        .with_tags(&[("component", "cached-immediate-queue-reader".to_string())]);
    new_cached_immediate_queue_reader_with_options(
        base,
        queue,
        shard,
        clock,
        logger,
        metrics_scope,
        CachedQueueReaderOptions {
            mode: config.transfer_processor_cached_queue_reader_mode.clone(),
            max_size: config.transfer_processor_cache_max_size.clone(),
            shadow_sample_interval: config
                .transfer_processor_cached_queue_reader_shadow_sample_interval
                .clone(),
        },
    )
}

pub fn new_cached_immediate_queue_reader_with_options(
    base: Arc<dyn QueueReader>,
    queue: Box<dyn InMemQueue>,
    shard: Arc<dyn ShardContext>,
    clock_source: Arc<dyn TimeSource>,
    logger: Arc<dyn Logger>,
    metrics_scope: Arc<dyn MetricsScope>,
    options: CachedQueueReaderOptions,
) -> Arc<CachedImmediateQueueReader> {
    Arc::new(CachedImmediateQueueReader {
        b: new_cached_queue_reader_base(
            base,
            queue,
            shard,
            clock_source,
            logger,
            metrics_scope,
            options,
        ),
        combine_transfer_pages: std::env::var("CADENCE_EXPERIMENT_TRANSFER_CACHE_PAGES")
            .as_deref()
            == Ok("1"),
    })
}

impl CachedImmediateQueueReader {
    /// Go `putTasks` (caller holds the lock).
    fn put_tasks(&self, g: &mut CachedInner, tasks: &[PTask]) {
        if tasks.is_empty() {
            return;
        }
        g.queue.put_tasks(tasks);

        if g.exclusive_upper_bound.equal(&HistoryTaskKey::minimum()) {
            let first = g
                .queue
                .look_ahead(HistoryTaskKey::minimum())
                .expect("queue non-empty after put")
                .get_task_key();
            self.b.update_inclusive_lower_bound(g, first);
            self.b
                .update_exclusive_upper_bound(g, HistoryTaskKey::maximum());
        }

        let (new_lower, trimmed) = g.queue.l_trim_by_size((self.b.options.max_size)());
        if !trimmed {
            return;
        }
        if new_lower.equal(&HistoryTaskKey::minimum()) {
            self.b
                .update_exclusive_upper_bound(g, HistoryTaskKey::minimum());
        }
        self.b.update_inclusive_lower_bound(g, new_lower);
    }
}

#[async_trait]
impl QueueReader for CachedImmediateQueueReader {
    fn try_read_transfer_page(
        &self,
        progress: &[GetTaskProgress],
        predicate: &Predicate,
        page_size: usize,
    ) -> Option<CachedTransferPage> {
        const MAX_RANGES: usize = 16;
        const MAX_TASKS: usize = 128;
        if !self.combine_transfer_pages || !matches!(predicate, Predicate::Universal) {
            return None;
        }
        let start = progress.first()?.range.inclusive_min_task_key;
        let mut end = start;
        let mut consumed_ranges = 0;
        for entry in progress.iter().take(MAX_RANGES) {
            if entry.next_page_token.is_some()
                || entry.range.inclusive_min_task_key != end
                || entry.next_task_key != end
                || !end.less(&entry.range.exclusive_max_task_key)
            {
                break;
            }
            end = entry.range.exclusive_max_task_key;
            consumed_ranges += 1;
        }
        if consumed_ranges < 2 || !self.b.is_enabled() || self.b.periodic_shadow_sample_due() {
            return None;
        }
        let g = self.b.mu.try_lock().ok()?;
        let range_id = self.b.shard.get_range_id();
        if range_id <= 0
            || range_id != g.last_range_id
            || !CachedQueueReaderBase::is_range_covered(&g, start, end)
        {
            return None;
        }
        let read_limit = page_size.min(MAX_TASKS);
        let (tasks, _) = g.queue.get_tasks(start, end, predicate, read_limit as i64);
        // A full result can leave later ranges unread in the original reader.
        // Only replace a strict underfill, which consumes the whole prefix.
        if tasks.len() >= read_limit || self.b.shard.get_range_id() != range_id {
            return None;
        }
        drop(g);
        self.b
            .metrics
            .add_counter(metric::CACHED_QUEUE_HITS_COUNTER, consumed_ranges as i64);
        crate::pump_trace!("transfer_cached_page_batch", "ranges={consumed_ranges}");
        Some(CachedTransferPage {
            tasks,
            consumed_ranges,
        })
    }

    async fn get_task(&self, req: &GetTaskRequest) -> Result<GetTaskResponse, DepError> {
        self.b.get_task(req).await
    }

    async fn look_ahead(&self, req: &LookAHeadRequest) -> Result<LookAHeadResponse, DepError> {
        self.b.look_ahead(req).await
    }
}

impl CachedQueueReader for CachedImmediateQueueReader {
    fn start(&self) {
        if self
            .b
            .status
            .compare_exchange(
                DAEMON_STATUS_INITIALIZED,
                DAEMON_STATUS_STARTED,
                Ordering::SeqCst,
                Ordering::SeqCst,
            )
            .is_err()
        {
            return;
        }
        self.b
            .logger
            .info("Immediate Cached Queue Reader state changed LifeCycleStarted");
    }

    fn stop(&self) {
        if self
            .b
            .status
            .compare_exchange(
                DAEMON_STATUS_STARTED,
                DAEMON_STATUS_STOPPED,
                Ordering::SeqCst,
                Ordering::SeqCst,
            )
            .is_err()
        {
            return;
        }
        self.b
            .logger
            .info("Immediate Cached Queue Reader state changed LifeCycleStopped");
    }

    fn clear(&self) {
        self.b.clear();
    }

    fn update_read_level(&self, read_level: HistoryTaskKey) {
        self.b.update_read_level(read_level);
    }

    fn inject(&self, tasks: &[PTask]) {
        if self.b.is_disabled() {
            self.b.clear_if_not_empty();
            return;
        }

        let mut g = self.b.lock();
        let (mut injected, mut dropped_below) = (0i64, 0i64);
        let mut to_put: Vec<PTask> = Vec::new();
        for t in tasks {
            if t.get_task_id() == 0 {
                continue;
            }
            let key = t.get_task_key();
            if key.less(&g.inclusive_lower_bound) {
                dropped_below += 1;
                self.b.logger.warn(&format!(
                    "task key is below the lower bound, dropping task taskKey={:?} cacheState={:?}",
                    key,
                    CachedQueueReaderBase::get_state(&g)
                ));
                continue;
            }
            injected += 1;
            if self.b.logger.debug_on() {
                self.b.logger.debug(&format!(
                    "injecting task taskKey={:?} cacheState={:?}",
                    key,
                    CachedQueueReaderBase::get_state(&g)
                ));
            }
            to_put.push(t.clone());
        }

        self.b
            .emit_inject_status_count(INJECT_STATUS_INJECTED, injected);
        self.b
            .emit_inject_status_count(INJECT_STATUS_DROPPED_BELOW, dropped_below);

        self.put_tasks(&mut g, &to_put);
    }
}
