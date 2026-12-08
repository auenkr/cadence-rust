//! Port of queuev2/visibility_queue_factory.go
//!
//! The visibility queue (task category 4) is an immediate queue that reuses the queue v2 base,
//! reader and virtual queue machinery. It has no cached reader and no v1 fallback, and it is
//! off unless `history.enableVisibilityQueue` is set for the shard.

use std::sync::Arc;
use std::time::Duration;

use super::deps::*;
use super::interface::Queue;
use super::queue_base::Options;
use super::queue_immediate::new_immediate_queue;
use super::queue_reader::new_queue_reader;

/// Go `visibilityQueueFactory`.
pub struct VisibilityQueueFactory {
    task_processor: Arc<dyn Processor>,
    env: Arc<dyn QueueEnv>,
}

/// Go `NewVisibilityQueueFactory`. `task_processor` should be dedicated to the visibility queue,
/// so a visibility backlog doesn't slow down transfer and timer tasks.
pub fn new_visibility_queue_factory(
    task_processor: Arc<dyn Processor>,
    env: Arc<dyn QueueEnv>,
) -> VisibilityQueueFactory {
    VisibilityQueueFactory {
        task_processor,
        env,
    }
}

impl VisibilityQueueFactory {
    pub fn category(&self) -> HistoryTaskCategory {
        HistoryTaskCategory::VISIBILITY
    }

    /// Go `CreateQueue`: returns `None` if the visibility queue is disabled for the shard.
    /// `executor` is the visibility task executor of this shard.
    pub fn create_queue(
        &self,
        shard: Arc<dyn ShardContext>,
        executor: Arc<dyn TaskExecutor>,
    ) -> Option<Arc<dyn Queue>> {
        if !(shard.get_config().enable_visibility_queue)(shard.get_shard_id()) {
            return None;
        }
        let logger = shard
            .get_logger()
            .with_tags(&[("component", "visibility-queue-processor".to_string())]);
        let config = shard.get_config();
        let metrics_scope = shard
            .get_metrics_client()
            .scope(metric::VISIBILITY_QUEUE_PROCESSOR_V2_SCOPE);
        let shard_metrics_scope =
            metrics_scope.tagged(&[("shard_id", shard.get_shard_id().to_string())]);
        let options = Options {
            page_size: config.visibility_task_batch_size.clone(),
            delete_batch_size: config.visibility_task_delete_batch_size.clone(),
            max_poll_rps: config.visibility_processor_max_poll_rps.clone(),
            max_poll_interval: config.visibility_processor_max_poll_interval.clone(),
            max_poll_interval_jitter_coefficient: config
                .visibility_processor_max_poll_interval_jitter_coefficient
                .clone(),
            update_ack_interval: config.visibility_processor_update_ack_interval.clone(),
            update_ack_interval_jitter_coefficient: config
                .visibility_processor_update_ack_interval_jitter_coefficient
                .clone(),
            max_pending_tasks_count: config.queue_max_pending_task_count.clone(),
            poll_backoff_interval: config.queue_processor_poll_backoff_interval.clone(),
            poll_backoff_interval_jitter_coefficient: config
                .queue_processor_poll_backoff_interval_jitter_coefficient
                .clone(),
            virtual_slice_force_append_interval: config.virtual_slice_force_append_interval.clone(),
            // Go leaves the validator unset for the visibility queue.
            enable_validator: Arc::new(|| false),
            validation_interval: Arc::new(|| Duration::ZERO),
            max_start_jitter_interval: Arc::new(|| Duration::ZERO),
            redispatch_interval: config.active_task_redispatch_interval.clone(),
            critical_pending_task_count: config.queue_critical_pending_task_count.clone(),
            enable_pending_task_count_alert: Arc::new(|| false),
            max_virtual_queue_count: config.queue_max_virtual_queue_count.clone(),
        };

        let reader = new_queue_reader(
            shard.clone(),
            HistoryTaskCategory::VISIBILITY,
            config.visibility_processor_max_poll_interval.clone(),
            config
                .visibility_processor_max_poll_interval_jitter_coefficient
                .clone(),
        );

        let queue: Arc<dyn Queue> = new_immediate_queue(
            &self.env,
            shard.clone(),
            HistoryTaskCategory::VISIBILITY,
            self.task_processor.clone(),
            executor,
            logger,
            shard.get_metrics_client(),
            shard_metrics_scope,
            reader,
            options,
        );
        Some(queue)
    }
}
